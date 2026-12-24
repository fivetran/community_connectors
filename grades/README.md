---
name: "Grades.com"
description: "Sync businesses, reviews from Google and other review sites, and monthly review stats from the Grades.com Reviews API"
category: "SaaS & APIs"
---

# Grades.com Connector Example

## Connector overview

This connector syncs your [Grades.com](https://www.grades.com) review data into your Fivetran destination. Grades.com collects a business's reviews from Google and other review sites in one place: read them, see totals, draft replies and ask customers for reviews.

The connector reads every business (location) your Grades.com API key can reach and writes three tables: the businesses, their reviews, and monthly review stats per business. Use it to report on ratings and review volume across locations, track which reviews still need a reply, or join reviews with your CRM and sales data in the warehouse.

The connector only reads. It never posts replies or sends review requests.

## Accreditation

This example was contributed by [Grades.com](https://www.grades.com).

## Requirements

- [Supported Python versions](https://github.com/fivetran/community_connectors/blob/main/README.md#requirements)
- Operating system:
  - Windows: 10 or later (64-bit only)
  - macOS: 13 (Ventura) or later (Apple Silicon [arm64] or Intel [x86_64])
  - Linux: Distributions such as Ubuntu 20.04 or later, Debian 10 or later, or Amazon Linux 2 or later (arm64 or x86_64)

## Getting started

Refer to the [Connector SDK Setup Guide](https://fivetran.com/docs/connector-sdk/getting-started) to get started.

To initialize a new Connector SDK project using this connector as a starting point, run:

```bash
fivetran init --template grades
```

`fivetran init` initializes a new Connector SDK project by setting up the project structure, configuration files, and a connector you can run immediately with `fivetran debug`. For more information on `fivetran init`, refer to the [Connector SDK `init` documentation](https://fivetran.com/docs/connector-sdk/getting-started/connector-sdk-commands#fivetraninit).

> Note: Ensure you have updated the `configuration.json` file with the necessary parameters before running `fivetran debug`. See the [Configuration file](#configuration-file) section for details on the required configuration parameters.

## Features

- Syncs every business the API key can reach, including every location of a multi-location account.
- Syncs reviews from every review site connected in Grades.com, including the business's replies and reviews later removed from their site (`removed_at` set).
- Incremental review syncs per business on `published_at`, re-reading a lookback window so recent replies, edits and removals are picked up.
- Syncs monthly review stats per business: total reviews, average rating, replied and unanswered counts, and counts by rating and by review site.
- Retries rate limits and server errors with exponential backoff and honors `Retry-After`.
- Checkpoints after each page of reviews, so an interrupted sync resumes where it stopped.
- Holds one page (up to 100 records) in memory at a time.

## Configuration file

```json
{
  "api_key": "<YOUR_GRADES_API_KEY>",
  "start_date": "<OPTIONAL_FIRST_REVIEW_DATE_YYYY_MM_DD>",
  "lookback_days": "<OPTIONAL_LOOKBACK_DAYS_DEFAULT_30>"
}
```

- `api_key` (required) – Your Grades.com API key. See [Authentication](#authentication).
- `start_date` (optional) – The first sync reads reviews published on or after this date, in the format `YYYY-MM-DD`. Leave the placeholder to read every review.
- `lookback_days` (optional) – How many days before the newest synced review each later sync starts reading, from `0` to `365`. Defaults to `30`.

> Note: When submitting connector code as a community connector in the open-source [Community Connector repository](https://github.com/fivetran/community_connectors/tree/main), ensure the `configuration.json` file has placeholder values. When adding the connector to your production repository, ensure that the `configuration.json` file is not checked into version control to protect sensitive information.

## Requirements file

This connector uses `pyproject.toml` for its metadata. It has no dependencies beyond the packages pre-installed in the Connector SDK runtime (`requests`), so the `pyproject.toml` file has no `dependencies` entry.

> Note: [Some packages](https://fivetran.com/docs/connector-sdk/technical-reference#preinstalledpackages) are pre-installed in the Connector SDK runtime environment. To avoid dependency conflicts, do not declare them in `requirements.txt` or `pyproject.toml`.

## Authentication

The connector authenticates with a Grades.com API key sent as a bearer token (refer to `def create_session(api_key)`).

To create a key:

1. Sign in to [my.grades.com](https://my.grades.com/connect).
2. Open **Connect your AI**, then **API keys**.
3. Create a key with the scopes `companies:read` and `reviews:read`.
4. Copy the key into the `api_key` value of your `configuration.json` file.

The API reference is at [grades.com/developers](https://www.grades.com/developers).

## Pagination

The Grades.com API uses cursor pagination (refer to `def fetch_pages(session, path, params)`). The connector requests pages of 100 records and passes each response's `meta.next_cursor` back as `cursor` until it is empty. Each page is written before the next is requested.

## Data handling

- Businesses come from `GET /companies` and are upserted into `COMPANY` as returned (refer to `def sync_company(...)`).
- Reviews come from `GET /companies/{uuid}/reviews`, sorted oldest first with `include_removed=true` (refer to `def sync_reviews(...)`). Each review gets a `company_uuid` column. The state keeps the newest `published_at` per business in `reviews_published_through`; later syncs send `published_from` set `lookback_days` before it. Upserts make re-reading the lookback window safe.
- Review stats come from `GET /companies/{uuid}/stats/period`, one request per calendar month (refer to `def sync_review_stats(...)`). The first sync reads the last 12 months; later syncs re-read from the month before the last synced month up to today, so late reviews and replies update recent months.
- Nested values such as `address`, `tags`, `reply`, `by_rating` and `by_platform` are written as JSON columns. Other column types are inferred.

## Error handling

Refer to `def fetch_json(session, path, params)` and `def raise_for_error(response)`.

- Rate limit and server errors – The connector retries `429`, `500`, `502`, `503` and `504` responses, timeouts and connection errors up to 5 attempts, waiting for `Retry-After` when sent, else with exponential backoff.
- Invalid API key – A `401` response, or a `403` response naming missing scopes, stops the sync with a message explaining how to fix the key.
- Data not available for one business – A `402`, `403` or `409` response for one business (its plan, the key owner's role, or a location read through its head office) skips that business for that table only and logs a warning.
- The API key and review text are never logged.

## Tables created

- `COMPANY` – One row per business (location). Primary key `uuid`. Columns include `name`, `location_nickname`, `website`, `address` (JSON), `timezone` and `created_at`.
- `REVIEW` – One row per review. Primary key `uuid`. Columns include `company_uuid`, `source_name`, `rating`, `recommendation`, `author`, `text`, `published_at`, `external_url`, `response_text`, `response_date`, `needs_reply`, `removed_at` and `tags` (JSON). Some review sites do not allow their review text to be copied; for those, `text` is empty and `text_notice` explains why.
- `REVIEW_STATS` – One row per business and calendar month. Primary key `company_uuid`, `period_start`. Columns `period_end`, `timezone`, `total`, `average_rating`, `responded`, `unanswered`, `by_rating` (JSON) and `by_platform` (JSON).

## Additional files

- `tests/test_connector.py` – Unit tests that run `schema()`, `update()` and the helpers against mocked HTTP responses. Run them from the connector folder with `python -m pytest tests`.

## Additional considerations

The examples provided are intended to help you effectively use Fivetran's Connector SDK. While we've tested the code, Fivetran cannot be held responsible for any unexpected or negative consequences that may arise from using these examples. For inquiries, please reach out to our Support team.

For questions about the Grades.com API, contact support@grades.com.
