---
name: "Vercel Platform"
description: "Sync one Vercel team from the Vercel REST API (projects, cron jobs, domains, deployments, activity events and daily FOCUS billing charges), so cost per project per day sits next to the deployments and crons that caused it and outlives the API's own retention."
category: "SaaS & APIs"
---

# Vercel Platform Connector Example

## Connector overview

This connector syncs one [Vercel](https://vercel.com/) team from the [Vercel REST API](https://vercel.com/docs/rest-api): the team, its projects with their cron jobs and domains, the team's domains, its deployments and activity events, and its billing charges. The charges come from Vercel's billing endpoint in the [FOCUS](https://focus.finops.org/) format, the FinOps Foundation's billing schema, at one row per charge per day, tagged with the project that incurred it.

Questions the synced tables answer:

- What each project cost per day, by service. The billing endpoint answers at most one year per request; a synced table keeps every day it has read.
- What a project's cost looked like next to its deployment count, build failures and the cron jobs it runs, by joining `billing_charge.project_id` to `deployment.project_id` and `project.id`.
- How often each project deploys, how many deployments fail or are canceled, and how long builds take, from `deployment` without the dashboard.
- What happened in the team, from the activity log in `event`. The API returned no events older than about a year in testing, so a synced table keeps them past that.
- Which domains expire or do not renew, and which cron jobs each project defines. Vercel describes cron jobs as a legacy feature that will move to Schedules, so `project_cron_job` is an inventory of what has to move.

This connector sits beside the community `vercel` example, which syncs deployments only, and does not change it.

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
fivetran init --template vercel_platform/connector
```

`fivetran init` initializes a new Connector SDK project by setting up the project structure, configuration files, and a connector you can run immediately with `fivetran debug`. For more information on `fivetran init`, refer to the [Connector SDK `init` documentation](https://fivetran.com/docs/connector-sdk/getting-started/connector-sdk-commands#fivetraninit).

> Note: Ensure you have updated the `configuration.json` file with the necessary parameters before running `fivetran debug`. See the [Configuration file](#configuration-file) section for details on the required configuration parameters.

## Features

- Syncs `team`, `project`, `project_cron_job`, `project_domain`, `domain`, `deployment`, `event` and `billing_charge`.
- Reads projects, cron jobs and domains in full on every sync, and marks a row deleted when a complete list no longer holds it.
- Reads deployments and events newest first back to the newest one already synced. Deployments are read again for `deployment_lookback_hours`, because their state changes after they are created and the API sends no update time.
- Reads billing charges one day at a time, in Vercel's Los Angeles billing days, and reads the most recent days again on every sync.
- Keeps an explicit list of fields for every table. Emails, names, usernames, commit messages, environment variable values, invite codes, billing addresses and protection bypass secrets are never read into a row.
- Sends `GET` requests only.
- Provides a setup form with one field per configuration key and a setup test that reads the team, its domains, its billing charges and, without `project_ids`, its events.

## Configuration file

```json
{
  "api_token": "<YOUR_VERCEL_TEAM_ACCESS_TOKEN>",
  "team_id": "<OPTIONAL_VERCEL_TEAM_ID>",
  "project_ids": "<OPTIONAL_COMMA_SEPARATED_PROJECT_IDS>",
  "deployment_history_days": "<DEPLOYMENT_HISTORY_DAYS>",
  "deployment_lookback_hours": "<DEPLOYMENT_LOOKBACK_HOURS>",
  "billing_history_days": "<BILLING_HISTORY_DAYS>",
  "billing_lookback_days": "<BILLING_LOOKBACK_DAYS>",
  "include_event_text": "<TRUE_OR_FALSE>"
}
```

- `api_token` (required): a Vercel access token scoped to the team. See [Authentication](#authentication). A token that holds a space or a character outside printable ASCII is rejected, which catches an invisible character picked up when it was pasted.
- `team_id` (optional): the team to sync, such as `team_exampleTeamId0001`. A token that reads one team needs none: the connector reads that team and sends its ID as `teamId` with every later request, because with a token whose scope is the whole account, a request without `teamId` reads the token owner's personal account instead. With a token that reads several teams, the sync fails until it is set. When set, it is sent as `teamId` with every request.
- `project_ids` (optional): comma-separated project IDs, such as `prj_exampleProjectId01`, to limit `project`, `project_cron_job`, `project_domain`, `deployment` and `event` to. Defaults to every project of the team. `billing_charge` always covers the whole team, because the billing endpoint has no project filter. IDs are case-sensitive. Each listed project is read on its own with `GET /v9/projects/{id}`, so the team's project list is not read. An ID whose project answers HTTP 404 is reported with `op.warning`, and the project's rows, if it was synced before, are marked deleted. Deployments and events are requested for every listed ID whether or not the team still has the project. The deployments endpoint answers HTTP 404 for a project the team no longer has; that project's deployments are skipped with an `op.warning` and its events are still read. A project removed from `project_ids` keeps its rows and the connector's record of them, so when it is listed again, cron jobs and domains removed in the meantime are marked deleted.
- `deployment_history_days` (optional): how many days back a deployment window starts when no deployment has been saved for it yet: on the first sync, for a project newly added to `project_ids`, after a window that found none, or after a first window ended early. It ranges from 1 to 3650. Defaults to `90`.
- `deployment_lookback_hours` (optional): how many hours before the newest deployment already synced each later sync starts, from 1 to 720. Defaults to `24`.
- `billing_history_days` (optional): how many days back the first sync reads billing charges, from 1 to 365. Defaults to `90`. The first sync makes one request per day.
- `billing_lookback_days` (optional): how many recent days each later sync reads again, from 1 to 60, and never more than `billing_history_days`. Defaults to `7`.
- `include_event_text` (optional): `true` writes each event's `text`, a sentence that names people, projects and URLs. Defaults to `false`, which writes null. Treat the text as untrusted input.

An optional key left as its placeholder, or left empty, takes its default.

> Note: When submitting connector code as a community connector in the open-source [Community Connector repository](https://github.com/fivetran/community_connectors/tree/main), ensure the `configuration.json` file has placeholder values. When adding the connector to your production repository, ensure that the `configuration.json` file is not checked into version control to protect sensitive information.

## Requirements file

The connector declares one dependency in `pyproject.toml`, under `[project].dependencies`:

```toml
dependencies = [
  "tzdata==2026.6",
]
```

`tzdata` supplies the time zone database for the Los Angeles billing days (refer to `billing.py`) on systems that have none, such as Windows. Python's `zoneinfo` uses the system database first where there is one, as on Linux and macOS.

> Note: [Some packages](https://fivetran.com/docs/connector-sdk/technical-reference#preinstalledpackages) are pre-installed in the Connector SDK runtime environment. To avoid dependency conflicts, do not declare them in `requirements.txt` or `pyproject.toml`.

## Authentication

The connector sends the token as a Bearer token. Vercel offers no read-only token: every token can also write, so the connector sends `GET` requests only, and the token is best created with the shortest expiry that fits the sync schedule.

The token must be scoped to the team. A token scoped to a single project reads that project, its deployments and its own events, but the billing endpoint answers it with HTTP 404 and the team, team domains and unfiltered events endpoints answer HTTP 403. The setup test and the sync fail with a message about the scope instead of skipping those tables. Billing charges also need a team role that can view billing.

To set up the connection:

1. Open [Account Settings > Tokens](https://vercel.com/account/tokens) and create a token. Under **Scope**, choose the team. Copy the token; Vercel shows it once.
2. Optionally, find the team ID in the team's **Settings** > **General** page.
3. Put the values in `configuration.json`, or in the setup form in the Fivetran dashboard.

The connector declares its keys in a setup form and runs a setup test (refer to `def verify_api_access(configuration)`), so a token with the wrong scope is reported at setup time instead of on the first sync.

## Pagination

Each list endpoint pages in its own way (refer to `vercel_client.py`):

- Projects (`def fetch_projects_page(client, cursor)`) are requested 100 at a time. `pagination.next` is a number that goes into `from`, and each next page starts with the last project of the page before it, so a project the sync has already handled is skipped (refer to `def sync_projects(client, settings, state, issues, counts)` in `inventory.py`).
- Project domains (`def fetch_project_domains_page(client, project_id, cursor)`), team domains (`def fetch_domains_page(client, cursor)`) and deployments (`def fetch_deployments_page(client, since, until, project_id)`) are requested 100 at a time. `pagination.next` is a time in milliseconds. The next page is requested with `until` one millisecond past it (a cursor sent as digits is read as a number), so records created in the same millisecond on both sides of a page edge are all read, and the records the sync has already read are skipped by key (for deployments, the records of the page before, the only ones a deployment page can repeat). That skip lasts only for the sync that read them: a list or deployment window that resumes from a checkpoint writes the records its first page repeats again, so a record whose state changed in between gets its newer state. Deployments return at most 100 rows whatever limit is asked for.
- These four lists send `pagination.next` on every full page, including the last one, and end with a page that carries none. A page shorter than the limit that still carries `next` was not seen in testing; it is followed rather than read as the end, and logged. A short page whose `next` names the position it was read from is written and ends that read unconfirmed: nothing is marked deleted from it, and the count is reported with `op.warning`. The next sync reads that list again from its first page; a deployment window ends as it does after a 404 (described below). A cursor the same read already followed fails the sync instead of looping. A full page without `next`, a `pagination` value that is not an object, a `next` that is not a number, text or null, or the same cursor twice fails the sync. None of them is read as the end of a list, because the rows after it would then be marked deleted.
- Events (`def fetch_events_page(client, since, until, project_id, limit)`) send no pagination object. They are requested 100 at a time, newest first, with `since` and `until` as ISO 8601 text, which the endpoint requires. Each next page is requested with `until` one millisecond after the oldest event of the page before, so events that share that millisecond are read again and the ones already written are skipped by ID (refer to `def sync_events(client, settings, state, now_ms, issues, counts)` in `history.py`). A full page whose events all share one millisecond is read again with a limit of 1,000, and fails the sync if that page is full too. The list ends with a page shorter than the limit.
- Billing charges (`def fetch_billing_charges(client, start, end)`) come back as JSON Lines for a range of whole days, one request per day. Each row is written as it arrives; only each charge's key and a digest of its values are kept for the day, to report two different rows under one key (refer to `def sync_billing(client, settings, state, now, issues, counts)` in `billing.py`).

The project list and the team domain list are checkpointed after every page with the position of the next one, so a sync that stops midway continues from that page. A project's domains are checkpointed after every page that has a page after it; a sync that stops there reads that project again. With `project_ids`, the state is checkpointed after each configured project. A list that continued from a saved page writes rows and marks none deleted, because its pages come from two syncs; the next sync that reads the whole list does. If the API refuses a position saved by an earlier sync with HTTP 400, 404, 410 or 422, the list is read again from its first page; a refusal of a position the same sync received fails the sync. Without `project_ids`, a project missing from a complete list is marked deleted only after `GET /v9/projects/{id}` answers 404, because a project updated while the list is read can move onto a page already read. When that read returns the project, it is written with its cron jobs and domains; when it fails any other way, or returns a different project (the endpoint also resolves project names), the project is kept and counted in an `op.warning`.

Deployments and events are read in windows (refer to `def sync_deployments(client, settings, state, now_ms, issues, counts)` in `history.py`). The position of a window is checkpointed after every page, and the newest creation time a window reached is saved only after its last page, never later than the time the sync started, so a sync that stops midway continues from the next page of the same window. A deployment window (the team's, or one per configured project) that ends early, on HTTP 404 for a configured project or on a short page whose `next` names the position it was read from, saves no newest time. The next sync starts that window `deployment_lookback_hours` before the saved newest time, or `deployment_history_days` back when none was saved. In the second case, deployments the earlier window had not reached and that are older than the new window's start are not read. The first deployment window starts `deployment_history_days` back and each later one `deployment_lookback_hours` before the newest deployment already synced. The first event window reads every event the API returns; each later one starts at the newest event already synced. With `project_ids`, each listed project has its own window.

Billing days start at midnight in Los Angeles, 07:00 or 08:00 UTC depending on daylight saving time, and the connector counts them in that time zone. The first sync starts `billing_history_days` before today. Each later sync starts `billing_lookback_days` before today, or earlier when the last sync stopped before then. Every sync reads through two days after today, because the API already returns rows dated then. The day just read is saved after each request.

## Data handling

- Timestamps are normalized to UTC. Vercel sends most times as Unix milliseconds; billing times arrive as ISO 8601 text. A time of zero, which means a time that is not set, is written as null and is not counted, except a creation time: every deployment and event has one, so a missing or zero creation time is counted in the warning described under [Error handling](#error-handling).
- Field names become snake_case columns. A deployment's `readyState` becomes `ready_state`, a project's `link.type`, `link.repoId` and `link.productionBranch` become `git_provider`, `git_repo_id` and `git_production_branch`, and a deployment's commit SHA, ref and repository come from whichever Git provider's fields its `meta` holds.
- Every FOCUS cost and quantity is written as a DOUBLE. The API sends a whole number on some rows and a fraction on others in the same field.
- A billing charge has no ID in the API. `charge_id` is the SHA-256 of `SubAccountId`, `ChargePeriodStart` (parsed and written in UTC as `YYYY-MM-DDTHH:MM:SS.mmmZ`, the form the API sends today, so a change in how the API formats the time keeps every key; a value that is not a timestamp keeps its text), `SkuId`, `SkuPriceId`, `RegionId`, `Tags.ProjectId` and `ChargeCategory`, joined with the unit separator character (U+001F), with a null part written as an empty field. When `ChargeClass` is set, it is appended as an eighth part, which keeps a correction apart from the charge it corrects. `RegionId` and `Tags.ProjectId` can be null (subscription purchases carry no project), which a primary key column cannot hold. The parts are also written as their own columns.
- `BillingAccountName`, `SubAccountName` and `Tags.ProjectName` are not written: they repeat `team.name` and `project.name`.
- A row is marked deleted (`_fivetran_deleted`) when a complete list no longer holds it: a project, a cron job (a project's definition removed, or its path or schedule changed), a project domain or a team domain. When a project disappears, its cron jobs and domains are marked deleted with it. Deployments, events and billing charges are never deleted.
- A billing charge read again overwrites its row. Vercel does not document whether a past day's charges change; a row that disappears from a day read again is not deleted.
- A deployment deleted in Vercel stays in the `deployment` table as it was last read.

### Cost next to deployments

```sql
with daily_cost as (
  select
    project_id,
    charge_period_start,
    charge_period_end,
    sum(billed_cost) as billed_cost
  from billing_charge
  where project_id is not null
  group by project_id, charge_period_start, charge_period_end
),

daily_deployments as (
  select
    c.project_id,
    c.charge_period_start,
    count(d.id) as deployments,
    count(case when d.ready_state = 'ERROR' then 1 end) as failed_deployments
  from daily_cost as c
  left join deployment as d
    on d.project_id = c.project_id
    and d.created_at >= c.charge_period_start
    and d.created_at < c.charge_period_end
  group by c.project_id, c.charge_period_start
)

select
  p.name as project_name,
  c.charge_period_start,
  c.billed_cost,
  d.deployments,
  d.failed_deployments
from daily_cost as c
inner join project as p
  on p.id = c.project_id
inner join daily_deployments as d
  on d.project_id = c.project_id
  and d.charge_period_start = c.charge_period_start
order by c.charge_period_start, project_name
```

Deployments are matched to a billing day by time, between its `charge_period_start` and `charge_period_end`, because a billing day runs from midnight to midnight in Los Angeles, not in UTC.

## Error handling

Refer to `def get_with_retry(client, path, params, label, **options)` and `def classify_error(response, label, attempts)` in `vercel_client.py`:

- HTTP 429, 500, 502, 503 and 504 responses, connection errors and timeouts are attempted up to five times. The wait honours a `Retry-After` header in seconds; a 429 without one waits until `X-RateLimit-Reset`; otherwise the wait doubles from 2 seconds. No wait exceeds 120 seconds. Requests are paced at 0.2 seconds apart, and 1 second apart on the events and billing endpoints, which allowed 60 requests per minute in testing.
- A billing stream that drops while it is being read is requested again from the start of its day, up to five times. Rows already written are written again with the same key.
- Error messages carry the HTTP status and Vercel's `error.code`, never the response body, which can repeat request values.
- Any other status, a body that is not a JSON object, a list of the wrong shape, or a billing line that is not a JSON object fails the sync. No failed or malformed response is read as an empty list, because an empty list would mark rows deleted.
- A 403 from the team or team domains endpoint, and a 403 from the billing endpoint or a 404 carrying the API's error object, fail the sync with a message that the token must be scoped to the whole team. A 404 from anything else is a failure like any other status. A billing 404 is never read as a day without charges. Billing is read last, so the other tables are synced first.
- A project deleted between its own read and its domain list answers HTTP 404. Its domains are skipped for that sync and the count is reported with `op.warning`; the next sync whose read of the project answers 404 marks its rows deleted, including any domain written before the 404. A 404 without the API's error object fails the sync.
- A record without its ID fails the sync instead of being skipped (refer to `class RecordLayoutError` in `transforms.py`).
- A project whose `crons` is present and not an object, or whose `crons.definitions` is not a list, has its cron jobs skipped for that sync and counted in the `op.warning` below; none of its saved cron jobs is marked deleted. A project without `crons` has none.
- Two billing charges of one day with the same `charge_id` and different values are counted in an `op.warning`, because only the row read last stays in the destination. The same row sent twice is not counted.
- A cron definition without a path or schedule is skipped and counted in an `op.warning`. A saved cron job with the same path is not marked deleted on that sync, because the skipped definition may be it; when the skipped definition has no path, none of the project's saved cron jobs is.
- A deployment or event whose creation time is missing, zero, or not a whole number of milliseconds after 1970 and before 3000, is written with a null `created_at` and counted in the `op.warning` below. A deployment's creation time is read from `created`, or from `createdAt` when `created` is missing or unusable. A full page of events with no usable creation time fails the sync, because the next page cannot be requested, and so does a first deployment or event window (one with no saved position) whose records have none, because that means the API changed how it sends them.
- A value of an unexpected type is written as null, and the number of such values is reported with `op.warning` at each checkpoint (refer to `def report_issues(issues)` in `sync_state.py`).
- When a sync fails, the state is checkpointed before the error is raised. Every row key the sync wrote is in that state, so a row written and then deleted in Vercel before the next complete sync is still marked deleted.

## Tables created

Timestamps are UTC.

### team

One row for the team the connection syncs, from `GET /v2/teams`. Primary key: `id`.

| Column | Type | Description | Primary key |
|---|---|---|---|
| `id` | STRING | Team ID | Yes |
| `slug` | STRING | Team slug, used in URLs | No |
| `name` | STRING | Team name | No |
| `plan` | STRING | Billing plan, such as `pro` | No |
| `created_at` | UTC_DATETIME | When the team was created | No |
| `updated_at` | UTC_DATETIME | When the team was last updated | No |

### project

One row per project, from `GET /v10/projects`, or from `GET /v9/projects/{id}` for each ID in `project_ids`. Primary key: `id`.

| Column | Type | Description | Primary key |
|---|---|---|---|
| `id` | STRING | Project ID | Yes |
| `name` | STRING | Project name | No |
| `account_id` | STRING | ID of the team that owns the project | No |
| `framework` | STRING | Framework preset, such as `nextjs` | No |
| `node_version` | STRING | Node.js version of builds and functions | No |
| `root_directory` | STRING | Directory of the project inside its repository | No |
| `output_directory` | STRING | Build output directory override | No |
| `serverless_function_region` | STRING | Default region of the project's functions | No |
| `live` | BOOLEAN | Whether the project is live | No |
| `paused` | BOOLEAN | Whether the project is paused | No |
| `git_provider` | STRING | Git provider of the connected repository, such as `github` | No |
| `git_repo_id` | STRING | ID of the connected repository at the Git provider: a number for GitHub and GitLab, a UUID for Bitbucket | No |
| `git_production_branch` | STRING | Branch that deploys to production | No |
| `crons_deployment_id` | STRING | Deployment whose cron definitions are active | No |
| `crons_enabled_at` | UTC_DATETIME | When cron jobs were enabled | No |
| `crons_disabled_at` | UTC_DATETIME | When cron jobs were disabled | No |
| `crons_updated_at` | UTC_DATETIME | When the cron definitions last changed | No |
| `created_at` | UTC_DATETIME | When the project was created | No |
| `updated_at` | UTC_DATETIME | When the project was last updated | No |

### project_cron_job

One row per cron job definition of a project, from the `crons.definitions` of each project record the `project` table is read from. A definition has no ID, so its path and schedule are part of the key. Primary key: `project_id`, `path`, `schedule`.

| Column | Type | Description | Primary key |
|---|---|---|---|
| `project_id` | STRING | Project the cron job belongs to | Yes |
| `path` | STRING | Path the cron job requests | Yes |
| `schedule` | STRING | Cron expression, in UTC | Yes |
| `host` | STRING | Host the cron job requests | No |

### project_domain

One row per domain assigned to a project, from `GET /v9/projects/{id}/domains`. Primary key: `project_id`, `name`.

| Column | Type | Description | Primary key |
|---|---|---|---|
| `project_id` | STRING | Project the domain is assigned to | Yes |
| `name` | STRING | Domain name | Yes |
| `apex_name` | STRING | Apex domain | No |
| `verified` | BOOLEAN | Whether the domain is verified for the project | No |
| `redirect` | STRING | Domain this one redirects to | No |
| `redirect_status_code` | INT | HTTP status of the redirect | No |
| `git_branch` | STRING | Git branch the domain serves | No |
| `custom_environment_id` | STRING | Custom environment the domain serves | No |
| `created_at` | UTC_DATETIME | When the domain was added to the project | No |
| `updated_at` | UTC_DATETIME | When the assignment was last updated | No |

### domain

One row per domain registered to or added to the team, from `GET /v5/domains`. Primary key: `id`.

| Column | Type | Description | Primary key |
|---|---|---|---|
| `id` | STRING | Domain ID | Yes |
| `name` | STRING | Domain name | No |
| `service_type` | STRING | How Vercel serves the domain, such as `external` or `zeit.world` | No |
| `verified` | BOOLEAN | Whether the domain is verified | No |
| `renew` | BOOLEAN | Whether a domain bought through Vercel renews automatically | No |
| `expires_at` | UTC_DATETIME | When a domain bought through Vercel expires | No |
| `bought_at` | UTC_DATETIME | When the domain was bought through Vercel | No |
| `transferred_at` | UTC_DATETIME | When the domain was transferred to Vercel | No |
| `created_at` | UTC_DATETIME | When the domain was added | No |

### deployment

One row per deployment, from `GET /v7/deployments`. Primary key: `id`.

| Column | Type | Description | Primary key |
|---|---|---|---|
| `id` | STRING | Deployment ID, the API's `uid` | Yes |
| `project_id` | STRING | Project the deployment belongs to | No |
| `name` | STRING | Project name at the time of the deployment | No |
| `url` | STRING | Deployment URL, without the scheme | No |
| `ready_state` | STRING | `BLOCKED`, `BUILDING`, `CANCELED`, `DELETED`, `ERROR`, `INITIALIZING`, `QUEUED` or `READY` | No |
| `ready_substate` | STRING | `PROMOTED`, `ROLLING` or `STAGED` when the deployment is ready | No |
| `target` | STRING | `production`, `staging`, or null for a preview | No |
| `source` | STRING | What created the deployment, such as `git`, `cli` or `redeploy` | No |
| `type` | STRING | Deployment type, such as `LAMBDAS` | No |
| `error_code` | STRING | Error code of a failed deployment | No |
| `checks_state` | STRING | State of the deployment's checks | No |
| `checks_conclusion` | STRING | Conclusion of the deployment's checks | No |
| `is_rollback_candidate` | BOOLEAN | Whether production can be rolled back to this deployment | No |
| `creator_id` | STRING | ID of the user who created the deployment | No |
| `commit_sha` | STRING | Commit SHA | No |
| `commit_ref` | STRING | Branch or ref | No |
| `commit_repo` | STRING | Repository name | No |
| `created_at` | UTC_DATETIME | When the deployment was created | No |
| `building_at` | UTC_DATETIME | When the build started | No |
| `ready_at` | UTC_DATETIME | When the deployment became ready | No |

### event

One row per activity event, from `GET /v3/events`. Primary key: `id`.

| Column | Type | Description | Primary key |
|---|---|---|---|
| `id` | STRING | Event ID | Yes |
| `type` | STRING | Event type, such as `deployment` | No |
| `user_id` | STRING | ID of the user who generated the event, empty when the principal is not a user | No |
| `principal_id` | STRING | ID of the principal who generated the event: a user, an app or an integration | No |
| `text` | STRING | Event sentence; null unless `include_event_text` is `true` | No |
| `created_at` | UTC_DATETIME | When the event happened | No |

### billing_charge

One row per FOCUS charge per billing day, from `GET /v1/billing/charges`. Column names are the FOCUS names in snake_case; `x_` columns are Vercel's extensions. Primary key: `charge_id`.

| Column | Type | Description | Primary key |
|---|---|---|---|
| `charge_id` | STRING | SHA-256 of the charge's key parts; see [Data handling](#data-handling) | Yes |
| `project_id` | STRING | `Tags.ProjectId`: project that incurred the charge, null for team-level charges | No |
| `billing_account_id` | STRING | Billing account | No |
| `billing_currency` | STRING | Currency of the billed cost | No |
| `charge_category` | STRING | `Usage` or `Purchase` | No |
| `charge_class` | STRING | `Correction` for a correction, otherwise null | No |
| `charge_description` | STRING | What was charged | No |
| `consumed_unit` | STRING | Unit of `consumed_quantity` | No |
| `host_provider_name` | STRING | Host provider | No |
| `invoice_issuer_name` | STRING | Invoice issuer | No |
| `pricing_category` | STRING | Pricing category | No |
| `pricing_currency` | STRING | Currency of the list and contracted costs | No |
| `pricing_unit` | STRING | Unit of `pricing_quantity` | No |
| `provider_name` | STRING | Provider | No |
| `publisher_name` | STRING | Publisher | No |
| `region_id` | STRING | Region, null when the charge has none | No |
| `region_name` | STRING | Region name | No |
| `service_category` | STRING | FOCUS service category | No |
| `service_name` | STRING | Vercel service | No |
| `service_provider_name` | STRING | Service provider | No |
| `sku_id` | STRING | SKU | No |
| `sku_price_id` | STRING | SKU price | No |
| `sub_account_id` | STRING | Sub-account, the team | No |
| `sub_account_type` | STRING | Sub-account type | No |
| `x_service_category` | STRING | Vercel's own service category | No |
| `billing_period_start` | UTC_DATETIME | Start of the billing period | No |
| `billing_period_end` | UTC_DATETIME | End of the billing period | No |
| `charge_period_start` | UTC_DATETIME | Start of the billing day, midnight in Los Angeles | No |
| `charge_period_end` | UTC_DATETIME | End of the billing day | No |
| `billed_cost` | DOUBLE | Cost billed | No |
| `effective_cost` | DOUBLE | Cost after discounts | No |
| `list_cost` | DOUBLE | Cost at list price | No |
| `contracted_cost` | DOUBLE | Cost at contracted price | No |
| `pricing_quantity` | DOUBLE | Quantity priced | No |
| `consumed_quantity` | DOUBLE | Quantity used | No |

## Additional files

- **`vercel_client.py`** – The Vercel REST API client: request pacing, retries, error classification, the pagination checks, and one function per endpoint.
- **`vercel_tables.py`** – The destination tables and the billing fields each billing column is read from.
- **`transforms.py`** – Row building for every table from an explicit list of fields, value coercion, timestamp conversion and the billing charge key. It makes no HTTP calls.
- **`inventory.py`** – The team, the project list with each project's cron jobs and domains, and the team's domains, with deletes after a complete list.
- **`history.py`** – Deployments and events, read newest first in windows checkpointed after every page.
- **`billing.py`** – Billing charges, one Los Angeles billing day per request and per checkpoint.
- **`sync_state.py`** – The state keys, the saved keys of every row a deleting table has written, the dashboard warnings, and the single place a checkpoint is written.
- **`setup_form.py`** – The setup form Fivetran renders in the dashboard: one field per configuration key, the token masked. The connector supplies the defaults and the setup test.

## Additional considerations

- The state holds the key of every project, cron job, project domain and team domain the connector has written, so its size grows with the team.
- A Fivetran full re-sync clears the connector's state and keeps the destination rows. A project, cron job or domain deleted in Vercel before the re-sync is no longer known to the connector, so its row is not marked deleted afterwards.
- Vercel does not document how long its billing endpoint returns past charges; in testing it returned none from before the team's paid usage began.
- The billing endpoint returns charges for the whole team, so a connection limited with `project_ids` still writes every project's charges.

The examples provided are intended to help you effectively use Fivetran's Connector SDK. While we've tested the code, Fivetran cannot be held responsible for any unexpected or negative consequences that may arise from using these examples. For inquiries, please reach out to our Support team.
