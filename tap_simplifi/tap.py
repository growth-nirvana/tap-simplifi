"""Simpli.fi tap class."""

from __future__ import annotations

import sys
from typing import Any

from singer_sdk import Stream, Tap
from singer_sdk import typing as th

from tap_simplifi import streams
from tap_simplifi.client import DEFAULT_API_URL, DEFAULT_REQUESTS_PER_MINUTE, SimplifiClient
from tap_simplifi.reports import ReportDefinition, ReportError, layout, template

if sys.version_info >= (3, 12):
    from typing import override
else:
    from typing_extensions import override

REPORT = th.ObjectType(
    th.Property("name", th.StringType, required=True, description="The stream is report_<name>."),
    th.Property("template_id", th.IntegerType, required=True, description="A Report Center template id."),
    th.Property("fields", th.ArrayType(th.StringType), description="Field names (default: the template's own)."),
    th.Property("filters", th.ObjectType(additional_properties=th.StringType()), description="Field name -> filter expression."),
    th.Property("date_field", th.StringType, description="The day field rows are dated by (default: the first day field)."),
    th.Property("organization_ids", th.ArrayType(th.IntegerType), description="Organizations to run it for (default: the first synced one)."),
)


class TapSimplifi(Tap):
    """Singer tap for the Simpli.fi API."""

    name = "tap-simplifi"

    config_jsonschema = th.PropertiesList(
        th.Property("app_key", th.StringType, required=True, secret=True, description="The application's API key (X-App-Key)."),
        th.Property("user_key", th.StringType, required=True, secret=True, description="The user's API key (X-User-Key)."),
        th.Property("start_date", th.DateType, description="First day of stats and reports (default: lookback_days ago)."),
        th.Property("end_date", th.DateType, description="Last day (default: today)."),
        th.Property("lookback_days", th.IntegerType, default=60, description="Days before the bookmark read again (stats restate)."),
        th.Property(
            "organization_ids",
            th.ArrayType(th.IntegerType),
            description="Organizations to sync (default: every organization the user key reaches).",
        ),
        th.Property("ads_endpoint", th.StringType, default="organization", allowed_values=["organization", "campaign"]),
        th.Property("reports", th.ArrayType(REPORT), description="Report Center reports to create on Simpli.fi and sync."),
        th.Property("report_chunk_days", th.IntegerType, default=31, description="Days per report snapshot."),
        th.Property("report_snapshots_in_flight", th.IntegerType, default=8),
        th.Property("report_snapshot_timeout_seconds", th.IntegerType, default=3600),
        th.Property("requests_per_minute", th.IntegerType, default=DEFAULT_REQUESTS_PER_MINUTE),
        th.Property("api_url", th.StringType, default=DEFAULT_API_URL),
        th.Property("user_agent", th.StringType),
    ).to_dict()

    _client: SimplifiClient | None = None
    _orgs: list[dict[str, Any]] | None = None

    @property
    def client(self) -> SimplifiClient:
        if self._client is None:
            c = self.config
            self._client = SimplifiClient(
                c["app_key"],
                c["user_key"],
                api_url=c.get("api_url") or DEFAULT_API_URL,
                user_agent=c.get("user_agent"),
                requests_per_minute=int(c.get("requests_per_minute") or DEFAULT_REQUESTS_PER_MINUTE),
                logger=self.logger,
            )
        return self._client

    def organizations(self) -> list[dict[str, Any]]:
        """The organizations synced: every one the user key reaches, or those configured."""
        if self._orgs is None:
            reached = list(self.client.pages("organizations", "organizations", {"size": 1000}, stream="organizations"))
            wanted = {int(o) for o in self.config.get("organization_ids") or []}
            if wanted:
                missing = wanted - {int(o["id"]) for o in reached if o.get("id")}
                if missing:
                    self.logger.warning("organizations the user key doesn't reach: %s", sorted(missing))
                reached = [o for o in reached if o.get("id") and int(o["id"]) in wanted]
            self._orgs = reached
        return self._orgs

    def organization_ids(self) -> list[int]:
        return [int(o["id"]) for o in self.organizations() if o.get("id")]

    def report_streams(self) -> list[Stream]:
        defs = [ReportDefinition.parse(r) for r in self.config.get("reports") or []]
        if not defs:
            return []
        names = [d.name for d in defs]
        if len(names) != len(set(names)):
            raise ReportError("two reports share a name")
        out: list[Stream] = []
        for d in defs:
            org = (d.organization_ids or self.organization_ids() or [None])[0]
            if org is None:
                raise ReportError("the user key reaches no organization to read report templates in")
            out.append(streams.ReportStream(self, layout(d, template(self.client, org, d.template_id))))
        return out

    @override
    def discover_streams(self) -> list[Stream]:
        return [
            streams.OrganizationsStream(self),
            streams.CampaignsStream(self),
            streams.AdsStream(self),
            streams.CampaignStatsStream(self),
            *self.report_streams(),
        ]


if __name__ == "__main__":
    TapSimplifi.cli()
