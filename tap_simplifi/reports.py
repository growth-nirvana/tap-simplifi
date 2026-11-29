"""Report Center reports a connection defines, created on Simpli.fi and synced.

A report definition (config ``reports``)::

    {"name": "geo_by_day",              # the stream is report_<name>
     "template_id": 26942,              # a Report Center template (GET .../report_center/templates)
     "fields": ["summary_delivery_events.event_date", "dim_campaign.campaign_name", ...],
     "filters": {"dim_campaign.campaign_status": "Active"},
     "date_field": "summary_delivery_events.event_date",
     "organization_ids": [75300]}

Simpli.fi's flow (Report API walkthrough): a template is the skeleton (its current and available
fields); a report model is made from it (POST .../report_center/reports {template_id}) and given
our title, fields and filters (PUT); then a snapshot of the model runs for one organization and
date range (POST .../schedules/create_snapshot, JSON), is polled until done
(GET .../schedules/snapshots/{id}) and its download_link read (a JSON list of rows keyed by field
name).

The model is made once and found again by its title ("Aria: <name>") on later runs, and updated
in place when the definition changes (a new template makes a new model). Reports made through
the API must not be deleted while they are used.

Columns: each field's name after its view ("summary_delivery_events.impressions" ->
impressions), or view__field when two fields would share a name; plus organization_id (the
snapshot's organization) and date (the date field's value), the columns rows are replaced by.
Dimensions and organization_id are the key.
"""

from __future__ import annotations

import hashlib
import json
import re
import time
from collections.abc import Callable, Iterator
from dataclasses import dataclass, field
from datetime import date, timedelta
from typing import Any

from tap_simplifi.client import SimplifiClient, SimplifiError
from tap_simplifi.values import coerce

TITLE_PREFIX = "Aria: "
NAME_PATTERN = re.compile(r"^[a-z][a-z0-9_]{0,59}$")
DEFAULT_CHUNK_DAYS = 31
DEFAULT_POLL_SECONDS = 10.0
MAX_POLL_SECONDS = 60.0
DEFAULT_SNAPSHOT_TIMEOUT = 3600.0
DEFAULT_IN_FLIGHT = 8
DONE = "success"
FAILED = ("failure", "failed", "error", "cancelled", "canceled")


class ReportError(SimplifiError):
    """A report definition Simpli.fi can't run, or a snapshot that failed."""


def column_name(text: str) -> str:
    out = re.sub(r"[^a-z0-9_]+", "_", text.lower()).strip("_")
    return out if out and not out[0].isdigit() else f"_{out}"


def column_names(field_names: list[str]) -> dict[str, str]:
    """Field name -> column: the part after the view, or view__field where two would collide."""
    short = {f: column_name(f.split(".", 1)[-1]) for f in field_names}
    counts: dict[str, int] = {}
    for c in short.values():
        counts[c] = counts.get(c, 0) + 1
    return {f: (c if counts[c] == 1 else column_name(f.replace(".", "__"))) for f, c in short.items()}


def json_type(field_meta: dict[str, Any], column: str) -> dict[str, Any]:
    kind = str(field_meta.get("type") or "")
    if kind.startswith("date") and kind not in ("date_time", "date_raw", "date_millisecond"):
        if kind in ("date_date", "date", "date_week", "date_month", "date_quarter", "date_year"):
            return {"type": ["string", "null"], "format": "date"}
        return {"type": ["string", "null"]}
    if kind == "number":
        if column == "id" or column.endswith("_id"):
            return {"type": ["integer", "null"]}
        return {"type": ["number", "null"]}
    if kind == "yesno":
        return {"type": ["boolean", "null"]}
    return {"type": ["string", "null"]}


@dataclass
class ReportDefinition:
    name: str
    template_id: int
    fields: list[str] = field(default_factory=list)
    filters: dict[str, str] = field(default_factory=dict)
    date_field: str | None = None
    organization_ids: list[int] = field(default_factory=list)

    @classmethod
    def parse(cls, raw: dict[str, Any]) -> ReportDefinition:
        name = str(raw.get("name") or "")
        if not NAME_PATTERN.match(name):
            raise ReportError(f"report name {name!r}: lowercase letters, digits and _ (starting with a letter)")
        try:
            template_id = int(raw["template_id"])
        except (KeyError, TypeError, ValueError):
            raise ReportError(f"report {name}: template_id must be a Report Center template id") from None
        filters = raw.get("filters") or {}
        if not isinstance(filters, dict):
            raise ReportError(f"report {name}: filters must be an object of field name -> filter expression")
        return cls(
            name=name,
            template_id=template_id,
            fields=[str(f) for f in raw.get("fields") or []],
            filters={str(k): str(v) for k, v in filters.items()},
            date_field=str(raw["date_field"]) if raw.get("date_field") else None,
            organization_ids=[int(o) for o in raw.get("organization_ids") or []],
        )

    @property
    def stream(self) -> str:
        return f"report_{self.name}"

    @property
    def title(self) -> str:
        return f"{TITLE_PREFIX}{self.name}"

    def signature(self) -> str:
        body = json.dumps([self.template_id, self.fields, self.filters], sort_keys=True)
        return hashlib.sha256(body.encode()).hexdigest()[:16]


@dataclass
class ReportLayout:
    """The report's columns, from its template."""

    definition: ReportDefinition
    fields: list[dict[str, Any]]  # the chosen fields' metadata, in order
    columns: dict[str, str]  # field name -> column
    date_field: str

    @property
    def properties(self) -> dict[str, dict[str, Any]]:
        props = {self.columns[f["name"]]: json_type(f, self.columns[f["name"]]) for f in self.fields}
        props["organization_id"] = {"type": ["integer", "null"]}
        props["date"] = {"type": ["string", "null"], "format": "date"}
        return props

    @property
    def key_properties(self) -> list[str]:
        dims = [self.columns[f["name"]] for f in self.fields if f.get("category") == "dimension"]
        keys = ["organization_id", "date", *[d for d in dims if d != "date"]]
        return list(dict.fromkeys(keys))

    def record(self, row: dict[str, Any], organization_id: int) -> dict[str, Any] | None:
        props = self.properties
        out = {self.columns[f]: coerce(row.get(f), props[self.columns[f]]) for f in self.columns}
        out["organization_id"] = int(organization_id)
        out["date"] = coerce(row.get(self.date_field), {"type": ["string", "null"], "format": "date"})
        if out["date"] is None:
            # A totals row or a row outside any day: not data.
            return None
        return out


def template(client: SimplifiClient, organization_id: int, template_id: int) -> dict[str, Any]:
    body = client.get_json(f"organizations/{organization_id}/report_center/templates/{template_id}", stream="reports")
    found = (body or {}).get("templates") or []
    if not found:
        raise ReportError(f"Report Center template {template_id} was not found")
    return found[0]


def layout(definition: ReportDefinition, tmpl: dict[str, Any]) -> ReportLayout:
    known: dict[str, dict[str, Any]] = {}
    for f in [*(tmpl.get("available_fields") or []), *(tmpl.get("current_fields") or [])]:
        if isinstance(f, dict) and f.get("name"):
            known[str(f["name"])] = f
    chosen = definition.fields or [str(f["name"]) for f in tmpl.get("current_fields") or [] if f.get("name")]
    unknown = [f for f in chosen if f not in known]
    if unknown:
        raise ReportError(f"report {definition.name}: template {definition.template_id} has no field " + ", ".join(unknown))
    metas = [known[f] for f in chosen]
    date_field = definition.date_field or next(
        (str(m["name"]) for m in metas if str(m.get("type") or "") in ("date_date", "date")), None
    )
    if not date_field or date_field not in chosen:
        raise ReportError(f"report {definition.name}: choose a day date field (date_field) among its fields")
    return ReportLayout(definition=definition, fields=metas, columns=column_names(chosen), date_field=date_field)


def ensure_model(
    client: SimplifiClient, organization_id: int, definition: ReportDefinition, saved: dict[str, Any] | None
) -> dict[str, Any]:
    """The report model for this definition: the saved one or the one titled for it, updated when
    the definition changed; else a new one. Returns {"id", "template_id", "signature"}."""
    base = f"organizations/{organization_id}/report_center/reports"
    model_id: int | None = None
    if saved and saved.get("id") and int(saved.get("template_id") or 0) == definition.template_id:
        try:
            client.get_json(f"{base}/{int(saved['id'])}", stream=definition.stream)
            model_id = int(saved["id"])
        except SimplifiError as exc:
            if exc.status != 404:
                raise
    if model_id is None:
        for report in client.pages(base, "reports", {"size": 500}, stream=definition.stream):
            if report.get("title") == definition.title and int(report.get("template_id") or definition.template_id) == definition.template_id:
                model_id = int(report["id"])
                saved = None  # its fields may be anything: update it
                break
    if model_id is None:
        created = client.post_json(base, {"template_id": definition.template_id}, stream=definition.stream)
        reports = (created or {}).get("reports") or []
        if not reports or not reports[0].get("id"):
            raise ReportError(f"report {definition.name}: Simpli.fi made no report model from template {definition.template_id}")
        model_id = int(reports[0]["id"])
        saved = None
    signature = definition.signature()
    if not saved or saved.get("signature") != signature:
        update: dict[str, Any] = {"title": definition.title}
        if definition.fields:
            update["fields"] = definition.fields
        if definition.filters:
            update["filters"] = definition.filters
        client.put_json(f"{base}/{model_id}", update, stream=definition.stream)
    return {"id": model_id, "template_id": definition.template_id, "signature": signature}


def windows(start: date, end: date, chunk_days: int) -> list[tuple[date, date]]:
    out = []
    day = start
    while day <= end:
        last = min(end, day + timedelta(days=max(1, chunk_days) - 1))
        out.append((day, last))
        day = last + timedelta(days=1)
    return out


def date_filter(first: date, last: date) -> str:
    # Looker's "A to B" excludes B.
    return f"{first.isoformat()} to {(last + timedelta(days=1)).isoformat()}"


@dataclass
class Snapshot:
    organization_id: int
    window: tuple[date, date]
    id: int
    started: float


def run_snapshots(
    client: SimplifiClient,
    report: ReportLayout,
    model_id: int,
    organizations: list[int],
    window_list: list[tuple[date, date]],
    *,
    in_flight: int = DEFAULT_IN_FLIGHT,
    poll_seconds: float = DEFAULT_POLL_SECONDS,
    timeout: float = DEFAULT_SNAPSHOT_TIMEOUT,
    sleep: Callable[[float], None] = time.sleep,
    clock: Callable[[], float] = time.monotonic,
) -> Iterator[dict[str, Any]]:
    """Every record of the report for these organizations and windows, a few snapshots at a time."""
    definition = report.definition
    todo = [(o, w) for o in organizations for w in window_list]
    running: list[Snapshot] = []
    wait = poll_seconds
    while todo or running:
        while todo and len(running) < max(1, in_flight):
            org, window = todo.pop(0)
            body = {
                "scheduled_plan": {},
                "destination_format": "json",
                "recipients": [],
                "filters": {**definition.filters, report.date_field: date_filter(*window)},
            }
            made = client.post_json(
                f"organizations/{org}/report_center/reports/{model_id}/schedules/create_snapshot",
                body, stream=definition.stream, organization_id=org,
            )
            snaps = (made or {}).get("snapshots") or []
            if not snaps or not snaps[0].get("id"):
                raise ReportError(f"report {definition.name}: Simpli.fi started no snapshot for organization {org}")
            running.append(Snapshot(org, window, int(snaps[0]["id"]), clock()))
        sleep(wait)
        still: list[Snapshot] = []
        finished_any = False
        for snap in running:
            body = client.get_json(
                f"organizations/{snap.organization_id}/report_center/reports/{model_id}/schedules/snapshots/{snap.id}",
                stream=definition.stream, organization_id=snap.organization_id,
            )
            found = ((body or {}).get("snapshots") or [{}])[0]
            status = str(found.get("status") or "").lower()
            if status == DONE and found.get("download_link"):
                finished_any = True
                rows = client.get_json(str(found["download_link"]), stream=definition.stream, organization_id=snap.organization_id)
                if isinstance(rows, dict):  # {"<anything>": [...]} just in case
                    rows = next((v for v in rows.values() if isinstance(v, list)), [])
                for row in rows or []:
                    if isinstance(row, dict):
                        rec = report.record(row, snap.organization_id)
                        if rec is not None:
                            yield rec
            elif status in FAILED:
                raise ReportError(
                    f"report {definition.name}: snapshot {snap.id} for organization {snap.organization_id} "
                    f"({snap.window[0]} to {snap.window[1]}) failed on Simpli.fi"
                )
            elif clock() - snap.started > timeout:
                raise ReportError(
                    f"report {definition.name}: snapshot {snap.id} for organization {snap.organization_id} "
                    f"not done after {int(timeout)}s"
                )
            else:
                still.append(snap)
        running = still
        wait = poll_seconds if finished_any else min(MAX_POLL_SECONDS, wait * 1.5)
