---
name: Apify Retail Catalog
description: Sync public retail catalog records from an existing Apify dataset via WebRouter.
category: "SaaS & APIs"
---

# Apify Retail Catalog Connector Example

## Connector overview

Use WebRouter's read-only Apify Data API to sync product IDs and names from an existing dataset. The example resumes from a saved offset and upserts by source ID, so a retried page uses the same destination keys.

## Requirements

- Python 3.13, the version used to test this example.
- Fivetran Connector SDK 3.x and the dependencies in `requirements.txt`.
- For a live sync, an existing append-only Apify dataset of public retail catalog records and a token with permission to read it.

## Getting started

Set up the [Connector SDK](https://fivetran.com/docs/connector-sdk/getting-started), then install this example's pinned WebRouter dependency.

```sh
pip install -r requirements.txt
```

To run the offline tests, install `pytest` and run `python -m pytest` from this directory. The tests use synthetic product rows and intercept HTTP requests before they leave the process.

To initialize a separate Connector SDK starter project, run this command in an empty directory.

```sh
fivetran init
```

For a live sync, put your own values in a private copy of `configuration.json` and run `fivetran debug --configuration /path/to/private-configuration.json`.

## Configuration file

| Field | Description |
| --- | --- |
| `apify_dataset_id` | Immutable ID of the existing dataset, as shown in the Apify Console. |
| `apify_api_token` | User-owned Apify API token with the minimum permissions needed to read that dataset. |

## Authentication

The token maps to WebRouter's `apify.api_token` Data API credential and is sent to Apify in the bearer authorization header. The connector supplies that credential explicitly and disables provider environment discovery.

## Pagination

The connector reads in append order and requests another page until it sees an empty one. It advances `next_offset` by the number of rows accepted in each checkpointed page. Use an append-only dataset with a permanent ID. To load a different dataset, configure a new connection or do a full re-sync.

## Data handling

Each dataset row must contain a stable string `product_id` and a string `name`. When a product changes, append a row with the same ID and the new name. The connector writes only the declared fields. It does not propagate product deletions.

## Error handling

The connector retries transient read errors up to twice. Invalid rows fail the page before any upserts. A failed page leaves the preceding checkpoint available for the next sync.

## Tables created

| Table | Primary key | Other columns |
| --- | --- | --- |
| `retail_products` | `dataset_id`, `product_id` | `name` |

## Additional considerations

Actor refresh is off by default and stays outside the scheduled connector. An operator who explicitly enables a separate refresh workflow would use WebRouter's `live_data(..., provider="apify")` with the operator's Apify run token supplied through `provider_config={"apify": {"api_key": ...}}`. Use an Actor and build approved by the dataset owner, limit its inputs to public retail pages the operator is permitted to collect, and set explicit result, time and spending limits appropriate to that Actor. The operator reviews applicable terms and charges before enabling any run. After a successful run, ingest only data that follows the schema and append-only contract above.
