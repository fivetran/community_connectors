---
name: "PlanetScale"
description: "Sync data from PlanetScale (Vitess) databases, including deletes, using the VStream change stream with Partner SDK parity."
category: "Databases"
---

# PlanetScale Connector Example

## Connector overview

This connector replicates data from PlanetScale (Vitess/MySQL) databases into your destination using the Fivetran Connector SDK. It discovers keyspaces, tables, primary keys, and column definitions over MySQL+TLS and streams historical copies and incremental change data capture (CDC) events over Vitess VStream gRPC.

Use this connector to replicate unsharded or sharded PlanetScale databases with Partner-SDK-compatible per-shard GTID and primary-key cursor checkpointing, automatic handling of binary log expirations, primary-key change handling, and full MySQL data type conversion (including ENUM, SET, DECIMAL, JSON, and WKB geometry types).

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
fivetran init --template planetscale
```

`fivetran init` initializes a new Connector SDK project by setting up the project structure, configuration files, and a connector you can run immediately with `fivetran debug`. For more information on `fivetran init`, refer to the [Connector SDK `init` documentation](https://fivetran.com/docs/connector-sdk/getting-started/connector-sdk-commands#fivetraninit).

## Features

- Dynamic discovery of PlanetScale Vitess keyspaces, tables, primary keys, and MySQL column types, automatically excluding Vitess garbage collection and VReplication internal tables.
- Streaming historical copy and incremental CDC replication via Vitess VStream gRPC (`vtgateservice.Vitess/VStream`) over TLS on port 443.
- Runtime compilation of the bundled Vitess and `psdbconnect` `.proto` definitions at startup using pre-installed `grpcio-tools`, so no generated `*_pb2.py` files are checked in.
- Per-keyspace, per-table, and per-shard cursor state encoded as base64 `psdbconnect.v1alpha1.TableCursor` protobufs for resumable initial copies (`last_known_pk`) and incremental GTID syncs.
- Support for sharded databases, optional shard filtering (`shards`), replica reads (`use_replica`), custom starting GTIDs (`starting_gtids`), and `tinyint(1)` boolean conversion (`treat_tiny_int_as_boolean`).
- Custom setup form (`configuration_form()`) with a connection test (`check_connection()`) that verifies PlanetScale edge reachability and MySQL authentication.
- Conversion of MySQL data types including `DECIMAL(M,D)`, `ENUM`, `SET`, `JSON`, `BIT`, temporal types, binary blobs, and WKB spatial geometries into GeoJSON.
- Safeguards for primary-key updates (delete old key + upsert new row), rejection of partial JSON patches and partial row images, automatic binary log expiration recovery, combined warnings for stale legacy shard entries, and actionable re-sync errors after resharding or incompatible DDL changes.

## Configuration file

The connector requires the following configuration parameters in `configuration.json`:

```json
{
  "host": "<YOUR_PLANETSCALE_HOST>",
  "database": "<YOUR_PLANETSCALE_DATABASE>",
  "username": "<YOUR_PLANETSCALE_USERNAME>",
  "password": "<YOUR_PLANETSCALE_PASSWORD>",
  "shards": "<OPTIONAL_COMMA_SEPARATED_SHARD_NAMES>",
  "use_replica": "<TRUE_OR_FALSE_DEFAULT_FALSE>",
  "treat_tiny_int_as_boolean": "<TRUE_OR_FALSE_DEFAULT_FALSE>",
  "starting_gtids": "<OPTIONAL_STARTING_GTIDS_JSON>"
}
```

Configuration parameters:

- `host` - Required. PlanetScale database hostname (for example, `aws.connect.psdb.cloud`).
- `database` - Required. PlanetScale database name.
- `username` - Required. PlanetScale database password username.
- `password` - Required. PlanetScale database password secret.
- `shards` - Optional. Comma-separated list of Vitess shard names to sync (for example, `-80,80-`). Leave as placeholder or omit to sync all discovered shards.
- `use_replica` - Optional. Set to `"true"` to read VStream events from a PlanetScale replica tablet instead of primary. Defaults to `"false"`. Only enable when your branch has a replica.
- `treat_tiny_int_as_boolean` - Optional. Set to `"true"` to map `tinyint(1)` columns to Fivetran `BOOLEAN` instead of `INT`. Defaults to `"false"`.
- `starting_gtids` - Optional. JSON string mapping keyspace and shard names to starting GTIDs (for example, `{"keyspace": {"-": "MySQL56/..."}}`).

Note: Ensure that the `configuration.json` file is not checked into version control to protect sensitive information.

## Requirements file

This connector uses `pyproject.toml` to declare its external Python dependency. It requires `PyMySQL` to perform TLS-encrypted MySQL metadata and shard discovery against PlanetScale:

```toml
[project]
dependencies = [
    "PyMySQL==1.1.2",
]
```

> Note: [Some packages](https://fivetran.com/docs/connector-sdk/technical-reference#preinstalledpackages) are pre-installed in the Connector SDK runtime environment. To avoid dependency conflicts, do not declare them in your `requirements.txt` or `pyproject.toml`.

The `grpcio` and `grpcio-tools` packages used for VStream gRPC streaming and startup `.proto` compilation are pre-installed in the Connector SDK runtime, so they are omitted from `pyproject.toml`. When running `fivetran debug` locally, ensure `grpcio` and `grpcio-tools` are installed in your local virtual environment alongside `PyMySQL`.

## Authentication

This connector uses PlanetScale username and password authentication over TLS. The credentials in `configuration.json` are validated by `validate_configuration()` in `connector.py` (using `source_from_configuration()` in `planetscale/config.py`) and used both for MySQL+TLS discovery on port 3306 (`MySQLClient` in `planetscale/mysql_client.py`) and HTTP Basic authorization metadata on Vitess VStream gRPC over TLS on port 443 (`VStreamClient` in `planetscale/vstream_client.py`).

To obtain your PlanetScale credentials:

1. Log in to the PlanetScale dashboard and select your database.
2. Select the branch you want to replicate.
3. Click **Connect** and create a new password with read permissions (or a role with access to the target keyspaces and shards).
4. Copy the generated host, database name, username, and password into `configuration.json`.

## Pagination

Instead of page-offset REST pagination, this connector streams rows in chunks over Vitess VStream gRPC (`VStreamClient.read()` in `planetscale/vstream_client.py`, called by `_sync_shard()` and `sync_database()` in `connector.py`):

- Historical copy pagination - When a shard has no completed GTID position, VStream performs a primary-key ordered copy and emits `LASTPK` events. The connector updates `last_known_pk` in the shard's `TableCursor` and checkpoints every 1,000 rows (`COPY_CHECKPOINT_INTERVAL`) so large table copies resume cleanly across interruptions.
- Incremental CDC streaming - Once a shard holds a GTID position, `VStreamClient.read()` peeks the target `stop_position` once per shard (`get_latest_cursor_position()`), streams `INSERT`, `UPDATE`, and `DELETE` events until the target transaction ends (`COMMIT`, `DDL`, `OTHER`) or VGTID advances past `stop_position`, and persists the updated cursor via `op.checkpoint()`.
- Metadata query batching - MySQL discovery queries in `MySQLClient` (`planetscale/mysql_client.py`) fetch rows in 1,000-row batches via `cursor.fetchmany()` rather than loading unbounded result sets into memory at once.

## Data handling

- Schema discovery (`schema()` in `connector.py` and `FiveTranSchemaBuilder` in `planetscale/schema_builder.py`) queries `SHOW VITESS_KEYSPACES`, `SHOW FULL TABLES` (excluding SQL views and internal Vitess tables), and `information_schema.columns` to build Fivetran table definitions with keyspace-scoped schemas, primary keys, and explicit Fivetran data types (including `{"type": "DECIMAL", "precision": M, "scale": D}`). Tables without a primary key are skipped with a combined `op.warning()`.
- Initial sync truncation (`_sync_table()` and `_all_shards_have_no_progress()` in `connector.py`) emits `op.truncate()` once per table only when no active shard for that table has durable cursor progress.
- Row conversion (`_build_row_callbacks()` in `connector.py` and `TableRowSerializer` in `planetscale/converters.py`) caches compiled field conversion plans per VStream field schema (preserving `query.Field.charset` and `FieldEvent.enum_set_string_values`), decodes text with the announced MySQL character set (`decode_field_text()`), and emits `op.upsert()`, differential `op.update()`, and `op.delete()` operations while converting MySQL numeric, temporal, binary, ENUM, SET, JSON, and WKB spatial geometry values into Fivetran-compatible Python types. If an `UPDATE` modifies any primary-key column value (`primary_key_changed()`), the connector deletes the previous key and upserts the new row.
- State compatibility (`initialize_sync_state()` in `planetscale/state.py`) stores per-keyspace, per-stream, and per-shard base64 protobuf `TableCursor` entries, respects configured `shards` filtering without discarding unselected cursors, and automatically removes legacy stale shard entries containing `/` with a single combined warning.

## Error handling

- Configuration validation (`validate_configuration()` in `connector.py` and `source_from_configuration()` in `planetscale/config.py`) validates required credentials, rejects placeholder values on required fields, and parses boolean and `starting_gtids` settings before connecting.
- Connectivity and discovery checks (`check_connection()`, `_verify_connectivity()`, and `sync_database()` in `connector.py`) verify PlanetScale edge reachability over HTTPS (`check_edge_reachable()` in `planetscale/vstream_client.py`), MySQL authentication (`MySQLClient.ping()`), and non-empty Vitess shard discovery before syncing.
- Partial update guards - `_validate_row_change()` in `planetscale/vstream_client.py` fails immediately with a clear `RuntimeError` if VStream emits a partial JSON patch expression (`json_partial_values`) or a partial row image (`data_columns` bitmap) instead of corrupting destination columns.
- Transient retries - `MySQLClient` retries transient MySQL connection errors (codes 1040, 2003, 2006, and 2013) with exponential backoff, and `VStreamClient` retries transient gRPC status codes (`UNAVAILABLE`, `RESOURCE_EXHAUSTED`) with bounded exponential backoff both during cursor peeks and row streaming while failing immediately on permanent errors.
- Binary log expiration recovery - When PlanetScale purges required binary logs before the connector reads them, `VStreamClient.read()` raises `BinlogExpirationError`, `_sync_table()` resets all active shard cursors for that table, emits `op.truncate()` so rows deleted during the expired interval are removed, and recopies every active shard, while `_flush_binlog_warnings()` emits one combined `op.warning()` at the end of the sync.
- Unrecoverable reshard or DDL errors - `_sync_shard()` in `connector.py` uses `resync_task_message()` (`planetscale/alerts.py`) to detect missing shards in VGTIDs or incompatible VStream schema changes, checkpoints progress from healthy shards, flushes warnings, and emits `op.error()` with instructions to run a full re-sync.

## Tables created

Tables are discovered dynamically from your PlanetScale keyspaces at runtime (refer to `schema()` in `connector.py` and `FiveTranSchemaBuilder` in `planetscale/schema_builder.py`). Each Vitess keyspace maps to a Fivetran schema, and each non-internal MySQL table in that keyspace is replicated with its discovered primary key and columns.

For example, a keyspace `shop` containing an `orders` table produces the following schema entry:

```json
{
  "schema": "shop",
  "table": "orders",
  "primary_key": ["id"],
  "columns": {
    "id": "LONG",
    "customer_email": "STRING",
    "status": "STRING",
    "total_amount": {
      "type": "DECIMAL",
      "precision": 10,
      "scale": 2
    },
    "is_active": "BOOLEAN",
    "metadata": "JSON",
    "created_at": "UTC_DATETIME"
  }
}
```

## Additional files

The connector uses the following additional Python modules and bundled `.proto` files (compiled at startup by `load_vitess_modules()` in `planetscale/proto/__init__.py` using pre-installed `grpcio-tools`):

- **planetscale/alerts.py** – Formats customer-facing warning and re-sync error messages and detects binlog expiration, reshard, and VStream DDL errors
- **planetscale/config.py** – Parses and validates `configuration.json` values, placeholder strings, shard filters, and optional starting GTIDs
- **planetscale/converters.py** – Converts Vitess VStream binary row payloads (including ENUM, SET, DECIMAL, JSON, temporal, and WKB geometry types) into Fivetran-typed records and detects primary-key changes
- **planetscale/mysql_client.py** – Connects to PlanetScale over MySQL+TLS with transient retries and batched `fetchmany()` queries to discover keyspaces, tables, columns, and shards
- **planetscale/replay_support.py** – Provides `@action` record-and-replay helpers for local regression testing
- **planetscale/schema_builder.py** – Filters internal Vitess tables and maps MySQL column declarations to Fivetran Connector SDK schema types
- **planetscale/state.py** – Manages wire-compatible sync state, base64 `TableCursor` protobuf serialization, and legacy stale shard pruning
- **planetscale/vstream_client.py** – Streams historical copy and incremental CDC events over Vitess VStream gRPC with TLS, Basic auth, transient retries, partial-image guards, and binlog expiration recovery
- **planetscale/proto/__init__.py** – Compiles the bundled `.proto` definitions into a temporary directory at startup and exposes the generated Vitess and `psdbconnect` modules
- **proto/binlogdata.proto** – Vitess v0.24.1 protobuf definitions for VStream binlog events, filters, and VGTID cursors
- **proto/psdbconnect_v1alpha1.proto** – Wire-compatible PlanetScale `TableCursor` protobuf definition used for sync state serialization
- **proto/query.proto** – Vitess v0.24.1 protobuf definitions for query fields, types, rows, and `QueryResult` messages
- **proto/querythrottler.proto** – Vitess v0.24.1 protobuf dependency imported by `topodata.proto`
- **proto/topodata.proto** – Vitess v0.24.1 protobuf definitions for tablet types (`PRIMARY`, `REPLICA`) and topology metadata
- **proto/vtgate.proto** – Vitess v0.24.1 protobuf definitions for `VStreamRequest` and `VStreamResponse` messages
- **proto/vtgateservice.proto** – Vitess v0.24.1 gRPC service definition for `vtgateservice.Vitess/VStream`
- **proto/vtorcdata.proto** – Vitess v0.24.1 protobuf dependency imported by `topodata.proto`
- **proto/vtrpc.proto** – Vitess v0.24.1 protobuf definitions for Vitess RPC error codes
- **proto/vttime.proto** – Vitess v0.24.1 protobuf definitions for timestamp and duration messages

## Additional considerations
The examples provided are intended to help you effectively use Fivetran's Connector SDK. While we've tested the code, Fivetran cannot be held responsible for any unexpected or negative consequences that may arise from using these examples. For inquiries, please reach out to our Support team.
