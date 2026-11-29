from __future__ import annotations

import json
from datetime import date, timedelta

import pytest
import responses

from tap_simplifi import client as client_mod
from tap_simplifi.client import SimplifiAuthError, SimplifiClient, SimplifiError, safe_path
from tap_simplifi.reports import (
    ReportDefinition,
    ReportError,
    column_names,
    date_filter,
    ensure_model,
    layout,
    run_snapshots,
    windows,
)
from tap_simplifi.tap import TapSimplifi
from tap_simplifi.values import coerce, shape, to_date

API = "https://app.simpli.fi/api"
CONFIG = {"app_key": "app-secret", "user_key": "user-secret", "start_date": "2026-11-01", "end_date": "2026-11-02"}


def make_client(**kw):
    return SimplifiClient("app-secret", "user-secret", sleep=lambda s: None, requests_per_minute=100000, **kw)


@responses.activate
def test_keys_sent_as_headers_and_pages_followed():
    responses.get(f"{API}/organizations", json={"organizations": [{"id": 1}], "paging": {"page": 1, "size": 1, "total": 2, "next": f"{API}/organizations?page=2"}})
    responses.get(f"{API}/organizations?page=2", json={"organizations": [{"id": 2}], "paging": {"page": 2, "size": 1, "total": 2}})
    got = list(make_client().pages("organizations", "organizations"))
    assert [o["id"] for o in got] == [1, 2]
    sent = responses.calls[0].request.headers
    assert sent["X-App-Key"] == "app-secret" and sent["X-User-Key"] == "user-secret"


@responses.activate
def test_pages_by_number_when_no_next_link():
    responses.get(f"{API}/x", json={"x": [{"id": 1}, {"id": 2}], "paging": {"page": 1, "size": 2, "total": 3}})
    responses.get(f"{API}/x", json={"x": [{"id": 3}], "paging": {"page": 2, "size": 2, "total": 3}})
    assert [r["id"] for r in make_client().pages("x", "x", {"size": 2})] == [1, 2, 3]
    assert "page=2" in responses.calls[1].request.url


@responses.activate
def test_rate_limit_waits_and_retries(monkeypatch):
    waits = []
    responses.get(f"{API}/organizations", status=429)
    responses.get(f"{API}/organizations", json={"organizations": []})
    c = SimplifiClient("a", "u", sleep=waits.append, requests_per_minute=100000)
    assert c.get_json("organizations") == {"organizations": []}
    assert client_mod.RATE_LIMIT_WAIT in waits


@responses.activate
def test_refused_keys_fail_without_leaking(caplog):
    responses.get(f"{API}/organizations/5/campaigns", status=401, json={"error": "user-secret is invalid"})
    with pytest.raises(SimplifiAuthError):
        make_client().get_json("organizations/5/campaigns", {"size": 500}, stream="campaigns", organization_id=5)
    text = caplog.text
    assert "REQUEST FAILED" in text and "user-secret" not in text and "app-secret" not in text and "size=" not in text
    line = json.loads(text.split("REQUEST FAILED ", 1)[1].splitlines()[0])
    assert line == {"tap": "tap-simplifi", "method": "GET", "path": "/api/organizations/{id}/campaigns", "status": 401, "stream": "campaigns", "organization_id": "5"}


@responses.activate
def test_server_errors_retried_then_fail():
    for _ in range(len(client_mod.SERVER_ERROR_WAITS) + 1):
        responses.get(f"{API}/organizations", status=502)
    with pytest.raises(SimplifiError):
        make_client().get_json("organizations")


def test_values_as_the_function_wrote_them():
    props = {
        "resources": {"type": ["string", "null"]},
        "stat_date": {"type": ["string", "null"], "format": "date"},
        "clicks": {"type": ["integer", "null"]},
        "total_spend": {"type": ["number", "null"]},
        "auto_optimize": {"type": ["boolean", "null"]},
    }
    out = shape({"resources": [{"ads": "https://x/1"}], "stat_date": "2026-11-01", "clicks": "3", "total_spend": "1.5", "auto_optimize": False, "extra": 1}, props)
    assert out == {"resources": '[{"ads":"https://x/1"}]', "stat_date": "2026-11-01", "clicks": 3, "total_spend": 1.5, "auto_optimize": False}
    assert to_date("11/02/2026") == "2026-11-02"
    assert coerce("n/a", {"type": ["number"]}) is None
    assert safe_path(f"{API}/organizations/12/campaigns/34?x=1") == "/api/organizations/{id}/campaigns/{id}"


def _tap(config=None):
    return TapSimplifi(config={**CONFIG, **(config or {})}, validate_config=True)


@responses.activate
def test_core_streams_records():
    responses.get(f"{API}/organizations", json={"organizations": [{"id": 7, "name": "Org", "resources": [{"a": "b"}]}, {"id": 8, "name": "Other"}]})
    responses.get(f"{API}/organizations/7/campaigns", json={"campaigns": [{"id": 70, "name": "C", "bid_type": {"id": 1, "name": "CPM"}, "start_date": "2026-01-02"}]})
    responses.get(f"{API}/organizations/7/ads", json={"ads": [{"id": 700, "name": "A", "resource": f"{API}/organizations/7/campaigns/70/ads/700"}]})
    responses.get(
        f"{API}/organizations/7/campaign_stats",
        json={"campaign_stats": [{"campaign_id": 70, "ad_id": 700, "stat_date": "2026-11-01", "impressions": 10, "clicks": 1, "total_spend": 2.5}]},
    )
    tap = _tap({"organization_ids": [7]})
    streams = tap.streams
    assert [o["id"] for o in streams["organizations"].get_records(None)] == [7]
    camp = next(iter(streams["campaigns"].get_records(None)))
    assert camp["organization_id"] == 7 and camp["bid_type"] == '{"id":1,"name":"CPM"}' and camp["start_date"] == "2026-01-02"
    ad = next(iter(streams["ads"].get_records(None)))
    assert ad["campaign_id"] == 70 and ad["organization_id"] == 7
    assert "include_deleted=true" in responses.calls[-1].request.url
    stat = next(iter(streams["campaign_stats"].get_records(None)))
    assert stat["organization_id"] == 7 and stat["total_spend"] == 2.5
    url = responses.calls[-1].request.url
    assert "by_ad=true" in url and "by_day=true" in url and "start_date=2026-11-01" in url and "end_date=2026-11-02" in url


@responses.activate
def test_ads_per_campaign_endpoint():
    responses.get(f"{API}/organizations", json={"organizations": [{"id": 7}]})
    responses.get(f"{API}/organizations/7/campaigns", json={"campaigns": [{"id": 70}]})
    responses.get(f"{API}/organizations/7/campaigns/70/ads", json={"ads": [{"id": 700}]})
    ads = list(_tap({"ads_endpoint": "campaign"}).streams["ads"].get_records(None))
    assert ads[0]["campaign_id"] == 70 and "allow_deleted=true" in responses.calls[-1].request.url


def test_stats_window_capped_at_two_years():
    tap = _tap({"start_date": "2015-01-01", "end_date": None})
    start, _ = tap.streams["campaign_stats"].window(None, max_days=730)
    assert start >= date.today() - timedelta(days=731)


# ---------------------------------------------------------------------------------- reports

TEMPLATE = {
    "template_id": 11,
    "current_fields": [
        {"category": "dimension", "name": "summary_delivery_events.event_date", "type": "date_date"},
        {"category": "dimension", "name": "dim_campaign.campaign_name", "type": "string"},
        {"category": "measure", "name": "summary_delivery_events.impressions", "type": "number"},
    ],
    "available_fields": [
        {"category": "dimension", "name": "summary_delivery_events.campaign_id", "type": "number"},
        {"category": "dimension", "name": "dim_ad.campaign_name", "type": "string"},
    ],
}


def test_report_layout_from_template_and_fields():
    d = ReportDefinition.parse({"name": "by_day", "template_id": 11, "fields": [
        "summary_delivery_events.event_date", "summary_delivery_events.campaign_id", "summary_delivery_events.impressions"]})
    lay = layout(d, TEMPLATE)
    assert lay.properties["campaign_id"] == {"type": ["integer", "null"]}
    assert lay.properties["impressions"] == {"type": ["number", "null"]}
    assert lay.key_properties == ["organization_id", "date", "event_date", "campaign_id"]
    with pytest.raises(ReportError):
        layout(ReportDefinition.parse({"name": "x", "template_id": 11, "fields": ["nope.field"]}), TEMPLATE)
    with pytest.raises(ReportError):
        layout(ReportDefinition.parse({"name": "x", "template_id": 11, "fields": ["dim_campaign.campaign_name"]}), TEMPLATE)
    with pytest.raises(ReportError):
        ReportDefinition.parse({"name": "Bad Name", "template_id": 11})


def test_column_collisions_keep_the_view():
    cols = column_names(["dim_campaign.campaign_name", "dim_ad.campaign_name", "x.impressions"])
    assert cols == {"dim_campaign.campaign_name": "dim_campaign__campaign_name", "dim_ad.campaign_name": "dim_ad__campaign_name", "x.impressions": "impressions"}


def test_windows_and_filter():
    assert windows(date(2026, 1, 1), date(2026, 1, 5), 2) == [
        (date(2026, 1, 1), date(2026, 1, 2)), (date(2026, 1, 3), date(2026, 1, 4)), (date(2026, 1, 5), date(2026, 1, 5))]
    assert date_filter(date(2026, 1, 1), date(2026, 1, 31)) == "2026-01-01 to 2026-02-01"


@responses.activate
def test_model_made_once_then_found_by_title():
    base = f"{API}/organizations/7/report_center/reports"
    d = ReportDefinition.parse({"name": "by_day", "template_id": 11, "filters": {"dim_campaign.campaign_status": "Active"}})
    responses.get(base, json={"reports": [{"id": 5, "title": "Someone else's"}]})
    responses.post(base, json={"reports": [{"id": 99}]})
    responses.put(f"{base}/99", json={"reports": [{"id": 99}]})
    model = ensure_model(make_client(), 7, d, None)
    assert model["id"] == 99
    assert json.loads(responses.calls[1].request.body) == {"template_id": 11}
    assert json.loads(responses.calls[2].request.body) == {"title": "Aria: by_day", "filters": {"dim_campaign.campaign_status": "Active"}}
    # The next run: the saved model is checked and, unchanged, left alone.
    responses.reset()
    responses.get(f"{base}/99", json={"reports": [{"id": 99}]})
    assert ensure_model(make_client(), 7, d, model)["id"] == 99
    assert len(responses.calls) == 1


@responses.activate
def test_snapshots_run_polled_and_downloaded():
    d = ReportDefinition.parse({"name": "by_day", "template_id": 11})
    lay = layout(d, TEMPLATE)
    snaps = f"{API}/organizations/7/report_center/reports/99/schedules"
    responses.post(f"{snaps}/create_snapshot", json={"snapshots": [{"id": 1, "status": "in_progress"}]})
    responses.get(f"{snaps}/snapshots/1", json={"snapshots": [{"id": 1, "status": "in_progress"}]})
    responses.get(f"{snaps}/snapshots/1", json={"snapshots": [{"id": 1, "status": "success", "download_link": "https://app.simpli.fi/report_center/reports/99/schedules/download_snapshot?code=abc"}]})
    responses.get("https://app.simpli.fi/report_center/reports/99/schedules/download_snapshot", json=[
        {"summary_delivery_events.event_date": "2026-11-01", "dim_campaign.campaign_name": "C", "summary_delivery_events.impressions": 5},
        {"summary_delivery_events.event_date": None, "dim_campaign.campaign_name": None, "summary_delivery_events.impressions": 5},
    ])
    rows = list(run_snapshots(make_client(), lay, 99, [7], [(date(2026, 11, 1), date(2026, 11, 2))], sleep=lambda s: None))
    assert rows == [{"event_date": "2026-11-01", "campaign_name": "C", "impressions": 5.0, "organization_id": 7, "date": "2026-11-01"}]
    body = json.loads(responses.calls[0].request.body)
    assert body["destination_format"] == "json"
    assert body["filters"] == {"summary_delivery_events.event_date": "2026-11-01 to 2026-11-03"}


@responses.activate
def test_failed_snapshot_fails_the_report():
    lay = layout(ReportDefinition.parse({"name": "by_day", "template_id": 11}), TEMPLATE)
    snaps = f"{API}/organizations/7/report_center/reports/99/schedules"
    responses.post(f"{snaps}/create_snapshot", json={"snapshots": [{"id": 1}]})
    responses.get(f"{snaps}/snapshots/1", json={"snapshots": [{"id": 1, "status": "failure"}]})
    with pytest.raises(ReportError):
        list(run_snapshots(make_client(), lay, 99, [7], [(date(2026, 11, 1), date(2026, 11, 1))], sleep=lambda s: None))


@responses.activate
def test_report_stream_discovered_from_template():
    responses.get(f"{API}/organizations", json={"organizations": [{"id": 7}]})
    responses.get(f"{API}/organizations/7/report_center/templates/11", json={"templates": [TEMPLATE]})
    tap = _tap({"reports": [{"name": "by_day", "template_id": 11}]})
    stream = tap.streams["report_by_day"]
    assert set(stream.schema["properties"]) == {"event_date", "campaign_name", "impressions", "organization_id", "date"}
    assert stream.primary_keys == ["organization_id", "date", "event_date", "campaign_name"]
