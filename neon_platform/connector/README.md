---
name: "Neon Platform"
description: "Sync a Neon organization's control-plane data from the Neon management API (projects, branches, compute endpoints, operations, and daily or hourly consumption history per project and per branch), keeping usage and operations history after Neon's own retention ends."
category: "SaaS & APIs"
---

# Neon Platform Connector Example

## Connector overview

This connector syncs the control-plane data of one [Neon](https://neon.com/) organization from the [Neon management API](https://neon.com/docs/reference/api-reference): its projects, branches, compute endpoints and operations, and the consumption history Neon bills from. It does not read the rows inside your Neon databases, which Fivetran's PostgreSQL connector syncs.

Questions the synced tables answer:

- What each project and each branch used per day, in the units Neon bills (compute, storage, instant restore, network transfer, extra branches). The API returns daily usage for the last 60 days and hourly usage for the last 168 hours, so a synced table keeps the days and hours the API no longer returns.
- When every compute started and suspended. Neon's API reference says operations older than 6 months may be deleted and recommends storing your own history.
- Which computes never scale to zero (`suspend_timeout_seconds` of `-1`), which branches have no expiry, and how much storage old child branches hold.
- What created each branch (`creation_source`, `created_by_name`, `init_source`) and what that branch then used, which is useful when agents or CI create branches.

Neon documents that the consumption history endpoints do not wake suspended computes. In testing, reading the project, branch, endpoint and operation lists started no compute either.

## Accreditation

This example was contributed by [Kelly Kohlleffel](https://github.com/kellykohlleffel).

## Requirements

- [Supported Python versions](https://github.com/fivetran/community_connectors/blob/main/README.md#requirements)
- Operating system:
  - Windows: 10 or later (64-bit only)
  - macOS: 13 (Ventura) or later (Apple Silicon [arm64] or Intel [x86_64])
  - Linux: Distributions such as Ubuntu 20.04 or later, Debian 10 or later, or Amazon Linux 2 or later (arm64 or x86_64)

The connector was tested with Python 3.12.

## Getting started

Refer to the [Connector SDK Setup Guide](https://fivetran.com/docs/connector-sdk/getting-started) to get started.

To initialize a new Connector SDK project using this connector as a starting point, run:

```bash
fivetran init --template neon_platform/connector
```

`fivetran init` initializes a new Connector SDK project by setting up the project structure, configuration files, and a connector you can run immediately with `fivetran debug`. For more information on `fivetran init`, refer to the [Connector SDK `init` documentation](https://fivetran.com/docs/connector-sdk/getting-started/connector-sdk-commands#fivetraninit).

> Note: Ensure you have updated the `configuration.json` file with the necessary parameters before running `fivetran debug`. See the [Configuration file](#configuration-file) section for details on the required configuration parameters.

## Features

- Syncs `projects`, `branches`, `endpoints`, `operations`, `project_consumption_daily` and `branch_consumption_daily`, with optional hourly consumption tables.
- Reads projects, branches and endpoints in full on every sync and writes a row only when it changed, by comparing a fingerprint of each row with the one saved in state.
- Marks a project, branch or endpoint row deleted when a complete list from the API no longer holds it.
- Reads operations newest first back to the newest one already synced, and reads an operation again while it has not finished.
- Reads consumption in time windows, with one column per metric, and reads the most recent days again on every sync that has caught up with the day in progress.
- Works on the Neon Free plan for projects, branches, endpoints and operations. The consumption tables need a plan that includes the consumption history API.
- Provides a setup form with one field per configuration key and a setup test that reads the organization's project list.

## Configuration file

```json
{
  "api_key": "<YOUR_NEON_API_KEY>",
  "org_id": "<YOUR_NEON_ORGANIZATION_ID>",
  "project_ids": "<OPTIONAL_COMMA_SEPARATED_PROJECT_IDS>",
  "sync_hourly_consumption": "<TRUE_OR_FALSE>",
  "consumption_lookback_days": "<CONSUMPTION_LOOKBACK_DAYS>",
  "max_windows_per_sync": "<MAX_WINDOWS_PER_SYNC>"
}
```

- `api_key` (required): a Neon API key. See [Authentication](#authentication). A key that holds a space or a character outside printable ASCII is rejected, which catches an invisible character picked up when the key was pasted.
- `org_id` (required): the ID of the organization to sync, such as `org-example-12345678`. One connection syncs one organization. Changing it marks the previous organization's projects, branches and endpoints deleted, and makes the next sync read the consumption history again from `consumption_lookback_days` back.
- `project_ids` (optional): comma-separated project IDs to limit every table to. Defaults to every project of the organization. The rows of a project left out of the list stay as they were last synced, and are marked deleted only when the organization no longer has the project. Changing it makes the next sync read the consumption history again from `consumption_lookback_days` back. Project usage is requested for every ID in the list, whether or not the organization still has the project, and the API ignores an ID it does not know. Branch usage is requested only for the listed projects the organization still has.
- `sync_hourly_consumption` (optional): `true` also writes `project_consumption_hourly` and `branch_consumption_hourly`. Defaults to `false`.
- `consumption_lookback_days` (optional): how many days before the current day the first sync starts reading daily consumption, from 1 to 59. The day in progress is read as well. Defaults to `59`, the most the API returns. Later syncs continue from their saved position and do not use this value.
- `max_windows_per_sync` (optional): the most time windows one sync reads for each consumption table, from 1 to 100. A daily window is 10 days and an hourly window is 48 hours. The next sync continues where this one stopped. Defaults to `20`. With a value of `1` and syncs a day apart, an hourly table's one window is used up by the 24 hours read again and does not reach the hour in progress.

An optional key left as its placeholder, or left empty, takes its default.

> Note: When submitting connector code as a community connector in the open-source [Community Connector repository](https://github.com/fivetran/community_connectors/tree/main), ensure the `configuration.json` file has placeholder values. When adding the connector to your production repository, ensure that the `configuration.json` file is not checked into version control to protect sensitive information.

## Authentication

The connector sends the API key as a Bearer token and only makes `GET` requests. Either of these Neon API keys works:

- An organization API key reads every project of its organization. Only an organization Admin can create one, and the key has admin-level access, so store it as a secret.
- A personal API key has the access of the member who created it, and any member can create one. A personal key of an organization Editor reads every endpoint this connector uses.

The connector has not been tested with a project-scoped key.

To set up the connection:

1. Create an API key by following Neon's [Manage API keys](https://neon.com/docs/manage/api-keys) guide. Neon shows the key once.
2. Find the organization ID in the Neon Console under **Settings** > **General information** for the organization.
3. Put both values in `configuration.json`, or in the setup form in the Fivetran dashboard.

The connector declares both values in its setup form and runs a setup test (refer to `def verify_api_access(configuration)`), so a rejected key or a wrong organization ID is reported at setup time instead of on the first sync.

## Pagination

Each list endpoint pages in its own way (refer to `neon_client.py`):

- Projects (`def fetch_projects_page(client, org_id, cursor)`) are requested 400 at a time. The API returns `pagination.cursor` on every page, including the last, so the list ends with a page shorter than 400. Projects the API could not read in time are named in `unavailable_project_ids` and left out of the page, so they are counted with the page's projects when its length is compared with 400.
- Branches (`def fetch_branches_page(client, project_id, cursor)`) are requested 1,000 at a time, oldest first. The API returns `pagination.next` after a full page, and the list ends with a page that has no `next`.
- Endpoints (`def fetch_endpoints(client, project_id)`) come back in one response.
- Operations (`def fetch_operations_page(client, project_id, cursor)`) are requested 1,000 at a time, newest first, and end with a short page. The API has no time filter, so each sync pages back until it meets an operation older than the newest one a completed read reached (refer to `def sync_operations(client, project_id, state, now, issues, counts)` in `operation_log.py`). The cursor of an unfinished read is saved after every page.
- Consumption history (`def fetch_consumption_page(client, scope, org_id, project_ids, granularity, start, end, metrics, cursor)`) pages over projects 100 at a time and over branches 1,000 at a time, and ends with a page that has no rows or no cursor. Branch usage must name its projects, at most 100 per request, so the connector sends the project IDs in batches.

A full page without a cursor, a cursor the API returns twice, a `pagination` value that is not an object, or a cursor that is not a string fails the sync. None of them is read as the end of a list, because the rows after it would then be marked deleted.

The project list, each branch list and each consumption window are checkpointed page by page with the position of the next page (refer to `def sync_projects(client, settings, state, issues, counts)` and `def sync_branches(client, project_id, state, issues, counts)` in `snapshots.py`, and `def sync_consumption_window(client, spec, settings, batches, start, end, issues, counts, resume_from, page_done)` in `consumption.py`). Consumption pages are checkpointed when they are full, because a page that is not full is followed only by the empty page that ends the list. A sync that stops inside one of them continues from that page. A consumption window is continued only when the next sync reads the same window for the same projects while the same day (or hour, for the hourly tables) is in progress, and is otherwise read from its first page. A read from the first page drops the saved position before it requests that page, so a later checkpoint cannot pair the old position with rows the new read has already written. The first sync's first checkpoint also saves the day (or hour) the read started from, so a first sync that stops inside its first window and is retried on a later day still reads from that start. If the API refuses a saved position with HTTP 400, 404, 410 or 422, including the saved operations cursor, the list or the batch is read again from its start. Any other failure keeps the saved position and fails the sync.

A project list or branch list that continued from a saved page writes rows and marks none deleted, because its pages come from two syncs. The next sync that reads the whole list marks deleted what the list no longer holds. After a continued project list, branch usage is written and its saved position does not move, so the next sync reads the same range again. When a refused position makes a list start again, the saved page position carries the rows the earlier read wrote, so a row that is gone is still marked deleted by the next sync that reads the whole list.

Consumption is read by time window (refer to `def sync_consumption(client, spec, settings, project_ids, state, now, issues, counts, project_list_is_complete)` in `consumption.py`). A request covers its start and stops before its end, so adjacent windows share no day. Consumption is read right after the project list, before each project's branches, endpoints and operations, because the API keeps it for the shortest time. A consumption table that fails is held until the other consumption tables and those lists are synced, and then the sync fails, so neither holds the other back. The first sync starts `consumption_lookback_days` before the current day. Once a table's read has reached the day in progress, each later sync starts three days before its saved position (24 hours for the hourly tables), because Neon does not document when a recent day stops changing. That holds however long ago the position was saved, back to the oldest day the API still returns. A read that `max_windows_per_sync` stopped continues where it stopped, and reads again only the days that were among the last three when it stopped. The day in progress is read on every sync and is never saved as done.

## Data handling

- Timestamps are normalized to UTC. IDs, names and states are written as the API returns them.
- Some API fields are renamed: a branch's `default` becomes `is_default` because `default` is a reserved SQL keyword, an endpoint's `type` becomes `endpoint_type`, and a project's `active_time` becomes `active_time_seconds`.
- The connector keeps the fields listed under [Tables created](#tables-created) and drops the rest. It does not sync endpoint hostnames, a branch creator's avatar URL, organization members, database names or role names.
- A project, branch or endpoint row is upserted only when its content changed since the last sync (refer to `def write_changed_rows(table, rows, saved, current, counts)` in `snapshots.py`). Counters such as a branch's `active_time_seconds` change while its compute runs, so a busy branch is written on every sync and an idle one is not.
- A row is marked deleted (`_fivetran_deleted`) when a complete list no longer holds it. When a project disappears, its branches and endpoints are marked deleted with it. Operations and consumption rows are never deleted, which is how they outlast Neon's retention.
- The connector asks for deleted branches that can still be recovered (`include_deleted=true`). Neon documents branch recovery as a preview feature that returns such a branch with its deletion time, recovery deadline and deletion method. The connector writes those to `deleted_at`, `recoverable_until` and `deletion_method`, and marks the row deleted once the API stops listing the branch.
- A consumption response leaves out a metric whose value is zero, so a metric missing from a returned day is written as `0`. A day with no usage at all is not returned and gets no row.
- A consumption row is keyed by its billing period as well as its day, so usage is never overwritten if Neon reports the same day under two billing periods. Sum over `period_id` when you group by day.
- `period_plan`, `period_start` and `period_end` are written with each consumption row. When a billing period closes, only the days read again (the last three, or the last 24 hours in the hourly tables) are rewritten with its `period_end`; earlier rows of that period keep null. To find when a period ended, take `max(period_end)` over its `period_id`.
- The project-level consumption endpoint also returns projects that have since been deleted, so `project_consumption_daily.project_id` can hold an ID the `projects` table never had.

### Estimating cost

The connector stores Neon's raw usage values and no prices, because rates differ by plan and change. Neon's [Usage and cost calculations](https://neon.com/docs/introduction/usage-calculations) page gives the conversions and the current rates. This query applies that page's conversions for compute and storage, with the rates as parameters:

```sql
with daily_usage as (
  select
    project_id,
    cast(timeframe_start as date) as usage_date,
    sum(compute_unit_seconds) / 3600.0 as compute_cu_hours,
    sum(root_branch_bytes_month + child_branch_bytes_month) / 1000000000.0 as storage_gb_months,
    sum(instant_restore_bytes_month) / 1000000000.0 as instant_restore_gb_months
  from project_consumption_daily
  group by project_id, cast(timeframe_start as date)
)

select
  project_id,
  usage_date,
  compute_cu_hours * :compute_rate_per_cu_hour
    + storage_gb_months * :storage_rate_per_gb_month
    + instant_restore_gb_months * :instant_restore_rate_per_gb_month as estimated_cost
from daily_usage
order by usage_date, project_id
```

Public network transfer and extra branches carry per-project allowances that the same page explains, so they are left out of this query.

## Error handling

Refer to `def get_json_with_retry(client, path, params, label, delay_seconds)` and `def classify_error(response, label, attempts)` in `neon_client.py`:

- HTTP 429, 500, 502, 503 and 504 responses, connection errors and timeouts are attempted up to four times with exponential backoff, honouring a `Retry-After` header in seconds up to 120 seconds. A connection dropped while a response body is being read is retried the same way. An HTTP 429 without the header waits at least 30 seconds before each retry, because Neon counts its limits per minute. Requests are paced at 0.1 seconds apart, and 1.25 seconds apart on the consumption endpoints, which Neon limits to about 50 requests per minute per account.
- Any other status, a body that is not a JSON object, or a list of the wrong shape fails the sync. No failed or malformed response is read as an empty list, because an empty list would mark rows deleted.
- A record without its ID fails the sync instead of being skipped (refer to `class RecordLayoutError` in `transforms.py`).
- On a plan without the consumption history API, Neon answers HTTP 403 with a message that starts "This endpoint is not available" for project usage and "This endpoint requires a v3 paid plan" for branch usage. The connector then skips that consumption table, leaves its saved position where it was, and reports it with `op.warning`. Any other 403 fails the sync.
- The API refuses a consumption range that starts before its retention (HTTP 406). A sync after a long pause starts at the oldest day the API still returns, and the API no longer returns the days before it. The connector counts that day from the time each consumption table's read starts, not from the start of the sync. A request sent in the seconds after midnight UTC can still ask for the day the API has just dropped; that sync fails and the next one reads the range.
- When Neon reports that a usage source could not be read (`degraded_sources`), the window's rows are still written, with null instead of `0` for the metrics of that source. The table's saved position stops moving for the rest of the sync, so the next sync reads the window again, and the window is named in an `op.warning`. On the first sync, which has no saved position yet, the start of the lookback is saved, so a later sync reads again from that day and not from the lookback before its own day.
- The project list can report projects it could not read in time (`unavailable_project_ids`). Those projects are not synced, no project is marked deleted on that sync, and the count is reported with `op.warning`. Branch usage is requested for the projects the list returned, so it is still written for the projects that were read and its saved position does not move, and the next sync reads the same range for the projects that were missing. Project usage does not depend on the list: it is requested for the whole organization, or for the configured `project_ids`.
- The API answers HTTP 200 with no usage when a request names a metric it does not know. A project that exists has storage usage, so when a consumption table's read reaches the day in progress and returned no usage at all for an organization that has projects, the connector reports the range with `op.warning` instead of leaving it unreported. The saved position still moves, because Neon also returns no usage for the time before an organization's plan included the endpoint. The warning repeats on each sync whose read returns no usage. If it was caused by a fault, a full re-sync reads the range the API still returns.
- A project whose branches, endpoints or operations cannot be read is held until the other projects are read, and then the sync fails (refer to `def update(configuration, state)` in `connector.py`). That covers a record without its ID and every API failure except three: the 404 described below, which skips the project, and HTTP 401, 403 and 429, which are about the key or the account and fail the sync at once. One project that keeps failing therefore does not stop the projects listed after it. After three failed projects in a row, the sync stops without reading the rest.
- When the API returns no projects at all for an organization that had projects at the last sync, their rows are marked deleted and the count is reported with `op.warning`. The saved position of branch usage does not move on that sync.
- A project deleted between the project list and its own requests answers HTTP 404. It is skipped for that sync with an `op.warning`, and the next sync marks its rows deleted, including any branch written before the 404. A 404 without the API's error object (a text `code` and `message`) is a failure like any other status.
- A value of an unexpected type, or a number too large for its column (infinity and NaN included), is written as null. The number of such values is reported with `op.warning` at each checkpoint (refer to `def report_issues(issues)` in `sync_state.py`).
- State is saved after the project list, after each consumption window, after each project (every few projects in an organization with 100 or more) and after each page of a long operations read, so a failed sync resumes from the last of these it finished.

## Tables created

Timestamps are UTC. Sizes are bytes unless the column says otherwise.

### projects

One row per project of the organization, from `GET /projects`. Primary key: `id`.

| Column | Type | Description | Primary key |
|---|---|---|---|
| `id` | STRING | Project ID | Yes |
| `name` | STRING | Project name | No |
| `org_id` | STRING | ID of the organization that owns the project | No |
| `platform_id` | STRING | Cloud platform, such as `aws` | No |
| `region_id` | STRING | Cloud region, such as `aws-us-east-2` | No |
| `pg_version` | LONG | Major Postgres version | No |
| `provisioner` | STRING | Compute provisioner | No |
| `creation_source` | STRING | What created the project, such as `console` | No |
| `store_passwords` | BOOLEAN | Whether role passwords are stored for the project | No |
| `history_retention_seconds` | LONG | Seconds of history kept for instant restore | No |
| `branch_logical_size_limit_bytes` | LONG | Logical size limit of a branch, in bytes | No |
| `active_time_seconds` | LONG | Wall-clock seconds the project's computes have been active, the API's `active_time`. Not intended for billing | No |
| `default_autoscaling_limit_min_cu` | DOUBLE | Default minimum compute size of a new endpoint, in compute units | No |
| `default_autoscaling_limit_max_cu` | DOUBLE | Default maximum compute size of a new endpoint, in compute units | No |
| `default_suspend_timeout_seconds` | LONG | Default scale-to-zero timeout of a new endpoint. `0` is the plan default and `-1` never suspends | No |
| `compute_last_active_at` | UTC_DATETIME | The most recent time any compute of the project was active | No |
| `maintenance_starts_at` | UTC_DATETIME | When project maintenance begins, when one is scheduled | No |
| `created_at` | UTC_DATETIME | When the project was created | No |
| `updated_at` | UTC_DATETIME | When the project was last updated | No |

### branches

One row per branch, from `GET /projects/{project_id}/branches` with `include_deleted=true`. Primary key: `id`.

| Column | Type | Description | Primary key |
|---|---|---|---|
| `id` | STRING | Branch ID | Yes |
| `project_id` | STRING | ID of the project the branch belongs to | No |
| `parent_id` | STRING | ID of the parent branch. Null for a root branch | No |
| `parent_lsn` | STRING | Log sequence number on the parent the branch was created from | No |
| `parent_timestamp` | UTC_DATETIME | Point in time on the parent the branch was created from | No |
| `name` | STRING | Branch name | No |
| `current_state` | STRING | `init`, `resetting`, `ready` or `archived` | No |
| `pending_state` | STRING | The state the branch is moving to, when it is changing | No |
| `state_changed_at` | UTC_DATETIME | When `current_state` began | No |
| `logical_size` | LONG | Logical size of the branch, in bytes | No |
| `creation_source` | STRING | What created the branch, such as `console` or `api` | No |
| `created_by_name` | STRING | Display name of the user, organization, integration or API key that created the branch | No |
| `init_source` | STRING | How the branch was initialized, such as `parent-data` | No |
| `is_default` | BOOLEAN | Whether the branch is the project's default branch, the API's `default` | No |
| `protected` | BOOLEAN | Whether the branch is protected | No |
| `compute_time_seconds` | LONG | Compute time used in the current billing period, in CU-seconds | No |
| `active_time_seconds` | LONG | Seconds the branch's computes were active in the current billing period | No |
| `written_data_bytes` | LONG | Bytes written in the current billing period. Not intended for billing | No |
| `data_transfer_bytes` | LONG | Bytes transferred out of the branch. Not intended for billing | No |
| `ttl_interval_seconds` | LONG | Time-to-live the branch was created with, in seconds | No |
| `expires_at` | UTC_DATETIME | When the branch is scheduled to be deleted automatically. Null when it has no expiry | No |
| `last_reset_at` | UTC_DATETIME | When the branch was last reset | No |
| `restore_status` | STRING | `restored`, `finalized` or `detaching`, for a branch involved in a restore | No |
| `restored_from` | STRING | ID of the snapshot the branch was restored from | No |
| `restored_as` | STRING | ID of the branch this one replaced in a restore | No |
| `deleted_at` | UTC_DATETIME | When the branch was deleted. Set only for a deleted branch still inside its recovery window | No |
| `recoverable_until` | UTC_DATETIME | When the recovery window of a deleted branch ends | No |
| `deletion_method` | STRING | `user` or `ttl`, for a deleted branch | No |
| `created_at` | UTC_DATETIME | When the branch was created | No |
| `updated_at` | UTC_DATETIME | When the branch was last updated | No |

### endpoints

One row per compute endpoint, from `GET /projects/{project_id}/endpoints`. Primary key: `id`.

| Column | Type | Description | Primary key |
|---|---|---|---|
| `id` | STRING | Endpoint ID | Yes |
| `project_id` | STRING | ID of the project the endpoint belongs to | No |
| `branch_id` | STRING | ID of the branch the endpoint serves | No |
| `name` | STRING | Endpoint name, when one is set | No |
| `endpoint_type` | STRING | `read_write` or `read_only`, the API's `type` | No |
| `current_state` | STRING | `init`, `active` or `idle`. `idle` means suspended | No |
| `pending_state` | STRING | The state the endpoint is moving to, when it is changing | No |
| `autoscaling_limit_min_cu` | DOUBLE | Minimum compute size, in compute units | No |
| `autoscaling_limit_max_cu` | DOUBLE | Maximum compute size, in compute units | No |
| `suspend_timeout_seconds` | LONG | Seconds of inactivity before the endpoint suspends. `0` is the plan default and `-1` never suspends | No |
| `region_id` | STRING | Cloud region | No |
| `provisioner` | STRING | Compute provisioner | No |
| `compute_release_version` | STRING | Release version of the attached compute | No |
| `disabled` | BOOLEAN | Whether connections to the endpoint are restricted | No |
| `passwordless_access` | BOOLEAN | Whether passwordless access is permitted | No |
| `creation_source` | STRING | What created the endpoint | No |
| `last_active` | UTC_DATETIME | When the endpoint was last active | No |
| `started_at` | UTC_DATETIME | When the endpoint was last started | No |
| `suspended_at` | UTC_DATETIME | When the endpoint was last suspended | No |
| `created_at` | UTC_DATETIME | When the endpoint was created | No |
| `updated_at` | UTC_DATETIME | When the endpoint was last updated | No |

### operations

One row per operation, from `GET /projects/{project_id}/operations`. Primary key: `id`.

| Column | Type | Description | Primary key |
|---|---|---|---|
| `id` | STRING | Operation ID | Yes |
| `project_id` | STRING | ID of the project the operation ran on | No |
| `branch_id` | STRING | ID of the branch the operation ran on | No |
| `endpoint_id` | STRING | ID of the endpoint the operation ran on | No |
| `action` | STRING | What the operation did, such as `start_compute`, `suspend_compute` or `create_branch` | No |
| `status` | STRING | `scheduling`, `running`, `finished`, `failed`, `error`, `cancelling`, `cancelled` or `skipped` | No |
| `error` | STRING | Why the operation failed, when it did | No |
| `failures_count` | LONG | Number of times the operation failed | No |
| `total_duration_ms` | LONG | Total duration, in milliseconds | No |
| `retry_at` | UTC_DATETIME | When the operation was last retried | No |
| `created_at` | UTC_DATETIME | When the operation was created | No |
| `updated_at` | UTC_DATETIME | When the operation's status last changed | No |

### project_consumption_daily

One row per project, billing period and day with recorded usage, from `GET /consumption_history/v2/projects`. Primary key: `project_id`, `period_id`, `timeframe_start`.

| Column | Type | Description | Primary key |
|---|---|---|---|
| `project_id` | STRING | Project ID. It can name a deleted project that the `projects` table never held | Yes |
| `period_id` | STRING | ID of the billing period the usage belongs to | Yes |
| `timeframe_start` | UTC_DATETIME | Start of the day the usage was recorded in, in UTC | Yes |
| `timeframe_end` | UTC_DATETIME | End of that day | No |
| `period_plan` | STRING | The plan that applied during the billing period, such as `launch` | No |
| `period_start` | UTC_DATETIME | Start of the billing period | No |
| `period_end` | UTC_DATETIME | End of the billing period as the API reported it when the row was last written. Null if the period was open then | No |
| `compute_unit_seconds` | LONG | CPU time weighted by compute size, in CU-seconds | No |
| `root_branch_bytes_month` | LONG | Storage on root branches, in byte-months | No |
| `child_branch_bytes_month` | LONG | Storage on child branches as the difference from the parent, in byte-months | No |
| `instant_restore_bytes_month` | LONG | Instant restore history, in byte-months | No |
| `public_network_transfer_bytes` | LONG | Outbound data over the public network, in bytes | No |
| `private_network_transfer_bytes` | LONG | Traffic over private networking, in bytes | No |
| `functions_active_capacity_microseconds` | LONG | Time Functions spent actively using CPU, in capacity-microseconds | No |
| `functions_waiting_capacity_microseconds` | LONG | Time Functions spent waiting on I/O, in capacity-microseconds | No |
| `functions_invocations` | LONG | Number of function calls | No |
| `functions_egress_bytes` | LONG | Data sent by Functions, in bytes | No |
| `ai_gateway_input_tokens` | LONG | AI gateway input tokens | No |
| `ai_gateway_output_tokens` | LONG | AI gateway output tokens | No |
| `ai_gateway_total_tokens` | LONG | AI gateway total tokens | No |
| `ai_gateway_cached_input_tokens` | LONG | AI gateway cached input tokens | No |
| `ai_gateway_cache_creation_tokens` | LONG | AI gateway cache creation tokens | No |
| `ai_gateway_reasoning_tokens` | LONG | AI gateway reasoning tokens | No |
| `object_storage_network_transfer_bytes` | LONG | Object storage network transfer, in bytes | No |
| `extra_branches_month` | LONG | Child branches counted per hour before the plan's allowance is subtracted, in branch-hours | No |
| `snapshot_storage_bytes_month` | LONG | Storage for branch snapshots, in byte-months | No |
| `object_storage_bytes_month` | LONG | Object storage, in byte-months | No |

### branch_consumption_daily

One row per branch, billing period and day with recorded usage, from `GET /consumption_history/v2/branches`. The API reports three metrics per project only, so this table has no `extra_branches_month`, `snapshot_storage_bytes_month` or `object_storage_bytes_month`. Primary key: `project_id`, `branch_id`, `period_id`, `timeframe_start`.

| Column | Type | Description | Primary key |
|---|---|---|---|
| `project_id` | STRING | Project ID | Yes |
| `branch_id` | STRING | Branch ID | Yes |
| `period_id` | STRING | ID of the billing period the usage belongs to | Yes |
| `timeframe_start` | UTC_DATETIME | Start of the day the usage was recorded in, in UTC | Yes |
| `timeframe_end` | UTC_DATETIME | End of that day | No |
| `period_plan` | STRING | The plan that applied during the billing period, such as `launch` | No |
| `period_start` | UTC_DATETIME | Start of the billing period | No |
| `period_end` | UTC_DATETIME | End of the billing period as the API reported it when the row was last written. Null if the period was open then | No |
| `compute_unit_seconds` | LONG | CPU time weighted by compute size, in CU-seconds | No |
| `root_branch_bytes_month` | LONG | Storage on root branches, in byte-months | No |
| `child_branch_bytes_month` | LONG | Storage on child branches as the difference from the parent, in byte-months | No |
| `instant_restore_bytes_month` | LONG | Instant restore history, in byte-months | No |
| `public_network_transfer_bytes` | LONG | Outbound data over the public network, in bytes | No |
| `private_network_transfer_bytes` | LONG | Traffic over private networking, in bytes | No |
| `functions_active_capacity_microseconds` | LONG | Time Functions spent actively using CPU, in capacity-microseconds | No |
| `functions_waiting_capacity_microseconds` | LONG | Time Functions spent waiting on I/O, in capacity-microseconds | No |
| `functions_invocations` | LONG | Number of function calls | No |
| `functions_egress_bytes` | LONG | Data sent by Functions, in bytes | No |
| `ai_gateway_input_tokens` | LONG | AI gateway input tokens | No |
| `ai_gateway_output_tokens` | LONG | AI gateway output tokens | No |
| `ai_gateway_total_tokens` | LONG | AI gateway total tokens | No |
| `ai_gateway_cached_input_tokens` | LONG | AI gateway cached input tokens | No |
| `ai_gateway_cache_creation_tokens` | LONG | AI gateway cache creation tokens | No |
| `ai_gateway_reasoning_tokens` | LONG | AI gateway reasoning tokens | No |
| `object_storage_network_transfer_bytes` | LONG | Object storage network transfer, in bytes | No |

### project_consumption_hourly

Written only when `sync_hourly_consumption` is `true`. It has the columns and primary key of `project_consumption_daily`, with one row per hour: `timeframe_start` is the start of the hour.

### branch_consumption_hourly

Written only when `sync_hourly_consumption` is `true`. It has the columns and primary key of `branch_consumption_daily`, with one row per hour: `timeframe_start` is the start of the hour.

## Additional files

- **`neon_client.py`** – The Neon management API client: request pacing, retries with backoff, error classification, and one function per list endpoint that returns a page and the cursor for the next.
- **`neon_tables.py`** – The destination tables and the metric names of the two consumption endpoints.
- **`transforms.py`** – Row building for every table, value coercion, timestamp normalization and row fingerprints. It makes no HTTP calls.
- **`snapshots.py`** – The projects, branches and endpoints sync: write the rows that changed and mark deleted the rows a complete list no longer holds.
- **`operation_log.py`** – The operations sync: newest first back to the saved high-water mark, plus another read of operations that had not finished.
- **`consumption.py`** – The consumption sync: the tables a connection writes and the windowed read of each.
- **`sync_state.py`** – The state keys, the dashboard warnings, and the single place a checkpoint is written.
- **`setup_form.py`** – The setup form Fivetran renders in the dashboard: one field per configuration key, the API key masked. The connector supplies the defaults and the setup test.

## Additional considerations

- The connector reads the Neon management API at `console.neon.tech`. It does not read Databricks Lakebase, which is managed through Databricks APIs.
- A Fivetran full re-sync clears the connector's state and keeps the destination rows. A project, branch or endpoint deleted at Neon before the re-sync is no longer known to the connector, so its row is not marked deleted afterwards.
- The state holds one short fingerprint per project, branch and endpoint. An organization with a very large number of branches has a correspondingly large state. Every checkpoint writes the whole state, so an organization with 100 or more projects is checkpointed after every second project, one with 200 or more after every third, and so on. While a project list or a branch list is being read, the state also holds the fingerprints of the pages read so far.
- The first sync of a project reads every operation the API still holds for it. On a busy project that is many pages, and the read continues on the next sync if this one stops.
- Consumption history starts when the organization moved to a plan that includes it, so earlier days return no usage.

The examples provided are intended to help you effectively use Fivetran's Connector SDK. While we've tested the code, Fivetran cannot be held responsible for any unexpected or negative consequences that may arise from using these examples. For inquiries, please reach out to our Support team.
