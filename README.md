# tap-simplifi

Singer tap for the [Simpli.fi](https://simpli.fi) API, built with the Meltano Singer SDK.

## Streams

| Stream | Endpoint | Key | Notes |
|---|---|---|---|
| `organizations` | `GET /organizations` | `id` | Every organization the user key reaches (or `organization_ids`). |
| `campaigns` | `GET /organizations/{id}/campaigns` | `id` | Adds `organization_id`. |
| `ads` | `GET /organizations/{id}/ads?include_deleted=true` | `id` | Adds `organization_id`, `campaign_id` (from the ad's resource link). `ads_endpoint: campaign` reads `.../campaigns/{id}/ads?allow_deleted=true` instead. |
| `campaign_stats` | `GET /organizations/{id}/campaign_stats?by_campaign&by_ad&by_day` | `campaign_id, ad_id, stat_date` | Incremental on `stat_date`; each run reads `lookback_days` (60) again. Simpli.fi keeps two years. |
| `report_<name>` | Report Center | dimensions + `organization_id`, `date` | One per configured report (below). |

Nested values (`actions`, `resources`, `bid_type`, `frequency_capping`...) are compact JSON text.

## Reports

Each entry of `reports` is a Report Center report the tap creates on Simpli.fi and syncs:

```json
{"name": "campaign_by_day",
 "template_id": 26942,
 "fields": ["summary_delivery_events.event_date", "dim_campaign.campaign_name", "summary_delivery_events.impressions"],
 "filters": {"dim_campaign.campaign_status": "Active"},
 "date_field": "summary_delivery_events.event_date",
 "organization_ids": [75300]}
```

- `template_id`: a template from `GET /organizations/{id}/report_center/templates`. Templates titled
  "Organization ..." cover the organization and every organization below it; "Account ..." only the one.
- `fields`: any of the template's current or available fields (default: its current fields). A day field
  is required (`date_field`, default the first `date_date` field).
- `filters`: Report Center filter expressions by field name. The date filter is set by the tap.
- `organization_ids`: organizations to run it for (default: the first synced organization).

The tap makes one report model per report (title `Aria: <name>`; found again by title, updated in place
when fields or filters change), then for each organization and window of `report_chunk_days` runs a
snapshot (`create_snapshot`, JSON), polls it and reads its download link. Columns are field names after
their view (`summary_delivery_events.impressions` -> `impressions`, `view__field` when two collide),
plus `organization_id` and `date`.

## Settings

| Setting | Default | |
|---|---|---|
| `app_key`, `user_key` | | The application key (X-App-Key) and the user's key (X-User-Key). Secrets. |
| `start_date`, `end_date` | lookback, today | Days of stats and reports. |
| `lookback_days` | 60 | Days before the bookmark read again. |
| `organization_ids` | all reached | |
| `ads_endpoint` | `organization` | or `campaign`. |
| `reports` | none | See above. |
| `report_chunk_days`, `report_snapshots_in_flight`, `report_snapshot_timeout_seconds` | 31, 8, 3600 | |
| `requests_per_minute` | 240 | Simpli.fi allows 300 a minute per application key; 429s wait a minute. |

Failures log one `REQUEST FAILED {json}` line (stream, path with ids masked, status, organization):
never a key, query or response message.
