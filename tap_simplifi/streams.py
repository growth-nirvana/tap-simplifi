"""Streams: organizations, campaigns, ads, campaign_stats, and one report_<name> per report.

The four core streams have the columns of the tables Growth Nirvana's Simpli.fi function wrote
(and All Paid Pro reads): organization_id is added to campaigns, ads and campaign_stats, and
campaign_id to ads; nested values are compact JSON text.
"""

from __future__ import annotations

import re
from collections.abc import Iterable
from datetime import date, datetime, timedelta, timezone
from typing import TYPE_CHECKING, Any

from singer_sdk import Stream
from singer_sdk import typing as th

from tap_simplifi.reports import ReportLayout, ensure_model, run_snapshots, windows
from tap_simplifi.values import shape, to_date

if TYPE_CHECKING:
    from singer_sdk.helpers.types import Context

    from tap_simplifi.tap import TapSimplifi

S, I, F, B = th.StringType, th.IntegerType, th.NumberType, th.BooleanType
D, T = th.DateType, th.DateTimeType
# Simpli.fi keeps two years of campaign stats.
STATS_MAX_DAYS = 730
_AD_CAMPAIGN = re.compile(r"/campaigns/(\d+)/ads/")


def _props(*columns: tuple[str, Any]) -> th.PropertiesList:
    return th.PropertiesList(*(th.Property(name, kind) for name, kind in columns))


ORGANIZATIONS = _props(
    ("id", I), ("name", S), ("ancestry", S), ("created_at", T), ("updated_at", T), ("public_key", S),
    ("website", S), ("allow_user_matching", B), ("resource", S), ("resources", S),
)
CAMPAIGNS = _props(
    ("id", I), ("organization_id", I), ("name", S), ("status", S), ("campaign_type", S), ("campaign_goal", S),
    ("custom_id", S), ("start_date", D), ("end_date", D), ("created_at", T), ("updated_at", T),
    ("campaign_group_id", I), ("media_type_id", I), ("bid", F), ("bid_type", S), ("daily_budget", F),
    ("monthly_budget", F), ("total_budget", F), ("impression_cap", I), ("daily_impression_cap", I),
    ("monthly_impression_cap", I), ("auto_adjust_daily_budget", B), ("auto_adjust_daily_impression_cap", B),
    ("automated_pacing_enabled", B), ("auto_optimize", B), ("pacing", F), ("current_win_rate", F),
    ("click_attribution_window", I), ("view_attribution_window", I), ("frequency_capping", S), ("recency", S),
    ("viewability", S), ("week_dayparting", S), ("oba_provider", S), ("org_blocklist_opt_out", B),
    ("retargeting_segments", S), ("segment_match_type", S), ("site_retargeting_segments_match_type", S),
    ("third_party_segments_match_type", S), ("factor_multiplier", S), ("supply_tier", S), ("actions", S),
    ("resource", S), ("resources", S),
)
ADS = _props(
    ("id", I), ("organization_id", I), ("campaign_id", I), ("name", S), ("status", S), ("title", S), ("body", S),
    ("call_to_action", S), ("target_url", S), ("primary_creative", S), ("primary_creative_url", S),
    ("preview_tag", S), ("creative_group_id", I), ("creative_id", I), ("pacing", F), ("click_tag_verified", B),
    ("click_tracking", S), ("impression_tracking", S), ("extra_html", S), ("html", S), ("assets", S),
    ("ad_branding", S), ("icon", S), ("icon_url", S), ("original_width", S), ("original_height", S),
    ("duration", S), ("audio_bitrate", S), ("video_bitrate", S), ("video_status", S), ("transcoder_job_status", S),
    ("warning_message", S), ("created_at", T), ("updated_at", T), ("actions", S), ("resource", S), ("resources", S),
)
CAMPAIGN_STATS = _props(
    ("organization_id", I), ("campaign_id", I), ("ad_id", I), ("stat_date", D), ("name", S), ("impressions", I),
    ("clicks", I), ("ctr", F), ("cpm", F), ("cpc", F), ("cpa", F), ("vcr", F), ("weighted_actions", F),
    ("total_spend", F), ("unshaded_spend", F), ("bid_shading_savings", F), ("resource", S), ("resources", S),
)


def _day(value: Any) -> date | None:
    text = to_date(value)
    return date.fromisoformat(text) if text else None


class SimplifiStream(Stream):
    """A stream reading through the tap's one client."""

    _schema: th.PropertiesList

    def __init__(self, tap: TapSimplifi) -> None:
        super().__init__(tap, schema=self._schema.to_dict(), name=self.name)
        self.simplifi: TapSimplifi = tap

    def shaped(self, record: dict[str, Any]) -> dict[str, Any]:
        return shape(record, self.schema["properties"])

    def window(self, context: Context | None, *, max_days: int | None = None) -> tuple[date, date]:
        """Days to read: from the bookmark less lookback_days (or start_date) to end_date (today)."""
        cfg = self.config
        today = datetime.now(timezone.utc).date()
        end = _day(cfg.get("end_date")) or today
        start = _day(cfg.get("start_date")) or end - timedelta(days=int(cfg.get("lookback_days") or 60))
        bookmark = _day(self.get_starting_replication_key_value(context)) if self.replication_key else None
        if bookmark:
            start = max(start, bookmark - timedelta(days=int(cfg.get("lookback_days") or 0)))
        if max_days:
            start = max(start, today - timedelta(days=max_days))
        return start, end


class OrganizationsStream(SimplifiStream):
    name = "organizations"
    primary_keys = ("id",)
    _schema = ORGANIZATIONS

    def get_records(self, context: Context | None) -> Iterable[dict[str, Any]]:
        for org in self.simplifi.organizations():
            yield self.shaped(org)


class CampaignsStream(SimplifiStream):
    name = "campaigns"
    primary_keys = ("id",)
    _schema = CAMPAIGNS

    def get_records(self, context: Context | None) -> Iterable[dict[str, Any]]:
        client = self.simplifi.client
        for org_id in self.simplifi.organization_ids():
            for c in client.pages(f"organizations/{org_id}/campaigns", "campaigns", {"size": 500}, stream=self.name, organization_id=org_id):
                yield self.shaped({**c, "organization_id": org_id})


class AdsStream(SimplifiStream):
    """Ads of each organization's campaigns, deleted ones too (their stats keep a name).

    ads_endpoint "organization" (default): GET /organizations/{id}/ads, 2,500 a page, the campaign
    read from each ad's resource link. "campaign": GET .../campaigns/{id}/ads for every campaign.
    """

    name = "ads"
    primary_keys = ("id",)
    _schema = ADS

    def get_records(self, context: Context | None) -> Iterable[dict[str, Any]]:
        client = self.simplifi.client
        per_campaign = self.config.get("ads_endpoint") == "campaign"
        for org_id in self.simplifi.organization_ids():
            if per_campaign:
                ids = [
                    int(c["id"])
                    for c in client.pages(f"organizations/{org_id}/campaigns", "campaigns", {"size": 500, "attributes_only": "true"}, stream=self.name, organization_id=org_id)
                    if c.get("id")
                ]
                for cid in ids:
                    path = f"organizations/{org_id}/campaigns/{cid}/ads"
                    for ad in client.pages(path, "ads", {"size": 500, "allow_deleted": "true"}, stream=self.name, organization_id=org_id):
                        yield self.shaped({**ad, "organization_id": org_id, "campaign_id": cid})
                continue
            path = f"organizations/{org_id}/ads"
            for ad in client.pages(path, "ads", {"size": 2500, "include_deleted": "true"}, stream=self.name, organization_id=org_id):
                match = _AD_CAMPAIGN.search(str(ad.get("resource") or ""))
                campaign = ad.get("campaign_id") or (int(match.group(1)) if match else None)
                yield self.shaped({**ad, "organization_id": org_id, "campaign_id": campaign})


class CampaignStatsStream(SimplifiStream):
    """Daily stats per campaign and ad (by_campaign, by_ad, by_day), each organization."""

    name = "campaign_stats"
    primary_keys = ("campaign_id", "ad_id", "stat_date")
    replication_key = "stat_date"
    is_sorted = False
    _schema = CAMPAIGN_STATS

    def get_records(self, context: Context | None) -> Iterable[dict[str, Any]]:
        client = self.simplifi.client
        start, end = self.window(context, max_days=STATS_MAX_DAYS)
        if start > end:
            return
        self.logger.info("campaign_stats %s to %s", start, end)
        params = {
            "by_campaign": "true", "by_ad": "true", "by_day": "true",
            "start_date": start.isoformat(), "end_date": end.isoformat(), "size": 1000,
        }
        for org_id in self.simplifi.organization_ids():
            path = f"organizations/{org_id}/campaign_stats"
            for row in client.pages(path, "campaign_stats", params, stream=self.name, organization_id=org_id):
                yield self.shaped({**row, "organization_id": org_id})


class ReportStream(Stream):
    """report_<name>: a Report Center report the connection defined, synced by snapshots."""

    replication_key = "date"
    is_sorted = False

    def __init__(self, tap: TapSimplifi, report: ReportLayout) -> None:
        self.report = report
        self.simplifi = tap
        super().__init__(
            tap,
            schema={"type": "object", "properties": report.properties},
            name=report.definition.stream,
        )
        self.primary_keys = report.key_properties

    def get_records(self, context: Context | None) -> Iterable[dict[str, Any]]:
        cfg = self.config
        definition = self.report.definition
        orgs = definition.organization_ids or self.simplifi.organization_ids()[:1]
        if not orgs:
            return
        # Bookmark, lookback, start_date and end_date as campaign_stats (same helper).
        start, end = SimplifiStream.window(self, context)  # type: ignore[arg-type]
        if start > end:
            return
        state = self.get_context_state(context)
        model = ensure_model(self.simplifi.client, orgs[0], definition, state.get("report_model"))
        state["report_model"] = model
        self.logger.info("report %s (model %s): %s organizations, %s to %s", definition.name, model["id"], len(orgs), start, end)
        yield from run_snapshots(
            self.simplifi.client,
            self.report,
            model["id"],
            orgs,
            windows(start, end, int(cfg.get("report_chunk_days") or 31)),
            in_flight=int(cfg.get("report_snapshots_in_flight") or 8),
            timeout=float(cfg.get("report_snapshot_timeout_seconds") or 3600),
        )
