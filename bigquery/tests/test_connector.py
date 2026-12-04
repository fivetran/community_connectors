"""Offline tests for the BigQuery connector. They need no credentials and make no network calls.

They cover the places where a mistake loses or changes data silently:
  - strategy: a misspelled value must be refused, not taken for the default
  - cursor: an array column can never be the cursor
  - include/exclude: columns that are not read are still needed for filters and partitions
  - DATETIME filters: partition pruning must agree with the SQL restriction
  - JSON: JSON text is decoded inside arrays and records
  - memory: pages are converted and flushed in slices
  - primary keys: _PARTITIONTIME and _PARTITIONDATE of ingestion-time partitioned tables

Run:  python -m pytest tests/ -v
"""

import datetime as dt
import sys
from pathlib import Path

import pyarrow as pa
import pytest
from google.cloud import bigquery as bq

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from fivetran_connector_sdk import Logging  # noqa: E402

Logging.LOG_LEVEL = Logging.Level.INFO

import bigquery_client as c  # noqa: E402
from progress import TableProgress  # noqa: E402
from table_specs import PAGE_CHUNK_ROWS  # noqa: E402

UTC = dt.timezone.utc


def make_table(fields, partition=None, granularity="DAY"):
    """A bigquery.Table with the given schema. partition is None, "ingestion" or a column name."""
    table = bq.Table("p.d.t", schema=fields)
    if partition == "ingestion":
        table.time_partitioning = bq.TimePartitioning(type_=granularity)
    elif partition:
        table.time_partitioning = bq.TimePartitioning(type_=granularity, field=partition)
    return table


def make_plan(fields, spec, **kwargs):
    """Build a TablePlan the way the connector does."""
    ref = c.TableRef("p", "d", "t", spec, "d.t")
    return c._build_plan(ref, make_table(fields, **kwargs))


ID = bq.SchemaField("id", "INTEGER")
NAME = bq.SchemaField("name", "STRING")


# ---- 1. strategy ----------------------------------------------------------------------------


@pytest.mark.parametrize("value", ["FULLL", "incremental!", "partial", 5])
def test_misspelled_strategy_is_refused(value):
    spec = {"primary_keys": ["id"], "strategy": value}
    with pytest.raises(ValueError, match="strategy must be"):
        make_plan([ID, bq.SchemaField("updated_at", "TIMESTAMP")], spec)


def test_offline_check_also_refuses_a_misspelled_strategy():
    ref = c.TableRef("p", "d", "t", {"primary_keys": ["id"], "strategy": "FULLL"}, "d.t")
    with pytest.raises(ValueError, match="strategy must be"):
        c._validate_specs_offline([ref])


def test_strategy_is_case_insensitive_and_full_wins():
    fields = [ID, bq.SchemaField("updated_at", "TIMESTAMP")]
    assert make_plan(fields, {"primary_keys": ["id"], "strategy": "full"}).strategy == "FULL"
    assert make_plan(fields, {"primary_keys": ["id"]}).strategy == "INCREMENTAL"


# ---- 4. cursor columns that are arrays --------------------------------------------------------


def test_array_column_is_not_inferred_as_cursor():
    fields = [ID, bq.SchemaField("updated_at", "TIMESTAMP", mode="REPEATED")]
    plan = make_plan(fields, {"primary_keys": ["id"]})
    assert plan.cursor_column == "" and plan.strategy == "FULL"


def test_scalar_cursor_is_still_inferred():
    plan = make_plan([ID, bq.SchemaField("updated_at", "TIMESTAMP")], {"primary_keys": ["id"]})
    assert plan.cursor_column == "updated_at" and plan.strategy == "INCREMENTAL"


def test_array_column_cannot_be_set_as_cursor():
    fields = [ID, bq.SchemaField("seen", "TIMESTAMP", mode="REPEATED")]
    with pytest.raises(ValueError, match="not an array"):
        make_plan(fields, {"primary_keys": ["id"], "cursor_column": "seen"})


# ---- 5. columns that are not read are still known ---------------------------------------------


def test_partition_column_is_known_when_it_is_not_included():
    fields = [ID, NAME, bq.SchemaField("event_date", "DATE")]
    plan = make_plan(fields, {"primary_keys": ["id"], "include": ["id"]}, partition="event_date")
    assert plan.columns == ["id"]
    assert plan.column_types["event_date"] == "DATE"
    assert c._partition_bounds(plan, "20240102") == (dt.date(2024, 1, 2), dt.date(2024, 1, 3))


def test_filter_on_an_excluded_column_builds_a_restriction():
    fields = [ID, NAME]
    spec = {"primary_keys": ["id"], "exclude": ["name"], "filter": "name = 'x'"}
    plan = make_plan(fields, spec)
    assert plan.columns == ["id"]
    assert c._build_filter_restriction(plan.filter_condition, plan.column_types) == "`name` = 'x'"


# ---- 3. DATETIME filters and partition pruning ------------------------------------------------


def test_datetime_offset_is_dropped_without_shifting_like_the_literal():
    value = "2024-01-02T01:00:00+02:00"
    assert c._comparable("DATETIME", value) == dt.datetime(2024, 1, 2, 1)
    assert c._temporal_literal("DATETIME", value) == "DATETIME '2024-01-02 01:00:00.000000'"


def test_timestamp_offset_is_converted_to_utc():
    value = "2024-01-02T01:00:00+02:00"
    assert c._comparable("TIMESTAMP", value) == dt.datetime(2024, 1, 1, 23)
    assert c._temporal_literal("TIMESTAMP", value) == "TIMESTAMP '2024-01-01 23:00:00.000000+00'"


def test_datetime_filter_with_offset_keeps_the_partition_it_matches():
    fields = [ID, bq.SchemaField("event_datetime", "DATETIME")]
    spec = {"primary_keys": ["id"], "filter": "event_datetime = '2024-01-02T01:00:00+02:00'"}
    plan = make_plan(fields, spec, partition="event_datetime")
    tests = c._partition_tests(plan)
    assert c._partition_passes(plan, {"id": "20240102"}, tests)
    assert not c._partition_passes(plan, {"id": "20240101"}, tests)
    assert not c._partition_passes(plan, {"id": "20240103"}, tests)


# ---- 2. JSON inside arrays and records --------------------------------------------------------

JSON_FIELDS = [
    ID,
    bq.SchemaField("doc", "JSON"),
    bq.SchemaField("docs", "JSON", mode="REPEATED"),
    bq.SchemaField(
        "rec",
        "RECORD",
        fields=[bq.SchemaField("payload", "JSON"), bq.SchemaField("n", "INTEGER")],
    ),
    bq.SchemaField(
        "recs",
        "RECORD",
        mode="REPEATED",
        fields=[bq.SchemaField("payload", "JSON")],
    ),
    bq.SchemaField("plain", "RECORD", fields=[bq.SchemaField("n", "INTEGER")]),
]


def json_batch():
    """A page with the same columns as JSON_FIELDS, with JSON as text like BigQuery sends it."""
    return pa.record_batch(
        {
            "id": [1],
            "doc": ['{"a": 1}'],
            "docs": pa.array([['{"b": 2}', "[3]"]], type=pa.list_(pa.string())),
            "rec": pa.array(
                [{"payload": '{"c": 3}', "n": 7}],
                type=pa.struct([("payload", pa.string()), ("n", pa.int64())]),
            ),
            "recs": pa.array(
                [[{"payload": '{"d": 4}'}, {"payload": None}]],
                type=pa.list_(pa.struct([("payload", pa.string())])),
            ),
            "plain": pa.array([{"n": 1}], type=pa.struct([("n", pa.int64())])),
        }
    )


def test_json_is_found_at_any_depth():
    plan = make_plan(JSON_FIELDS, {"primary_keys": ["id"]})
    assert set(plan.json_columns) == {"doc", "docs", "rec", "recs"}


def test_json_text_is_decoded_in_columns_arrays_and_records():
    plan = make_plan(JSON_FIELDS, {"primary_keys": ["id"]})
    rows, _, _ = c._page_rows(plan, json_batch())
    row = rows[0]
    assert row["doc"] == {"a": 1}
    assert row["docs"] == [{"b": 2}, [3]]
    assert row["rec"] == {"payload": {"c": 3}, "n": 7}
    assert row["recs"] == [{"payload": {"d": 4}}, {"payload": None}]
    assert row["plain"] == {"n": 1}


def test_a_null_json_column_is_left_out():
    plan = make_plan(JSON_FIELDS, {"primary_keys": ["id"]})
    batch = pa.record_batch(
        {
            "id": [1],
            "doc": pa.array([None], type=pa.string()),
            "docs": pa.array([None], type=pa.list_(pa.string())),
            "rec": pa.array([None], type=pa.struct([("payload", pa.string()), ("n", pa.int64())])),
            "recs": pa.array([None], type=pa.list_(pa.struct([("payload", pa.string())]))),
            "plain": pa.array([None], type=pa.struct([("n", pa.int64())])),
        }
    )
    rows, _, _ = c._page_rows(plan, batch)
    assert rows == [{"id": 1}]


# ---- 6. pages are sent in slices --------------------------------------------------------------


class FakePage:
    """A page of the Storage Read API."""

    def __init__(self, batch):
        self.batch = batch

    def to_arrow(self):
        return self.batch


class FakeReadClient:
    """Returns the given pages for any stream."""

    def __init__(self, pages):
        self.pages = pages

    def read_rows(self, stream_name):
        outer = self

        class Reader:
            def rows(self, session):
                class Rows:
                    pages = [FakePage(b) for b in outer.pages]

                return Rows()

        return Reader()


class FakeOp:
    """Collects what the connector sends to the SDK."""

    def __init__(self):
        self.upserts = []

    def upsert(self, table, data, schema=None):
        self.upserts.append(data)

    def checkpoint(self, state):
        pass


def test_a_page_is_converted_and_flushed_in_slices(monkeypatch):
    rows = 2 * PAGE_CHUNK_ROWS + 5
    page = pa.record_batch({"id": list(range(rows)), "name": ["x"] * rows})
    plan = make_plan([ID, NAME], {"primary_keys": ["id"]})
    fake_op, flushes, converted = FakeOp(), [], []
    original = c._page_rows

    def spy(plan_, chunk, constants=None):
        converted.append(chunk.num_rows)
        return original(plan_, chunk, constants)

    monkeypatch.setattr(c, "op", fake_op)
    monkeypatch.setattr(c, "_page_rows", spy)
    monkeypatch.setattr(c, "_flush_if_due", lambda state, cells, size: flushes.append(cells))
    ctx = c.ClientContext(None, FakeReadClient([page]), "p", {})
    count, _ = c._read_stream(ctx, plan, {}, None, "stream", TableProgress("d.t"))
    assert count == rows == len(fake_op.upserts)
    assert converted == [PAGE_CHUNK_ROWS, PAGE_CHUNK_ROWS, 5]
    assert len(flushes) == 3
    assert [r["id"] for r in fake_op.upserts] == list(range(rows))


# ---- primary keys from the partition time -------------------------------------------------------

SNAPSHOT = [bq.SchemaField("client_id", "INTEGER"), bq.SchemaField("score", "FLOAT")]


def snapshot_plan(keys, **kwargs):
    return make_plan(SNAPSHOT, {"primary_keys": keys}, **{"partition": "ingestion", **kwargs})


def test_partition_time_can_be_part_of_the_key():
    plan = snapshot_plan(["client_id", "_partitiontime"])
    assert plan.primary_keys == ["client_id", "_partition_time"]
    assert plan.explicit_columns["_partition_time"] == "UTC_DATETIME"
    assert plan.columns == ["client_id"] or "_PARTITIONTIME" not in plan.columns


def test_partition_date_can_be_part_of_the_key():
    plan = snapshot_plan(["client_id", "_PARTITIONDATE"])
    assert plan.primary_keys == ["client_id", "_partition_date"]
    assert plan.explicit_columns["_partition_date"] == "NAIVE_DATE"


@pytest.mark.parametrize(
    "keys, kwargs, text",
    [
        (["client_id", "_PARTITIONTIME"], {"partition": None}, "ingestion"),
        (["client_id", "_PARTITIONTIME"], {"partition": "score"}, "ingestion"),
        (["client_id", "_PARTITIONDATE"], {"granularity": "HOUR"}, "hourly"),
        (["client_id", "_PARTITIONTIME", "_partitiontime"], {}, "more than once"),
        (["nope", "_PARTITIONTIME"], {}, "do not exist"),
    ],
)
def test_partition_key_errors(keys, kwargs, text):
    fields = SNAPSHOT + [bq.SchemaField("score2", "DATE")]
    if kwargs.get("partition") == "score":
        kwargs = {"partition": "score2"}
    with pytest.raises(ValueError, match=text):
        make_plan(fields, {"primary_keys": keys}, **{"partition": "ingestion", **kwargs})


def test_column_named_like_the_destination_column_is_refused():
    fields = SNAPSHOT + [bq.SchemaField("_partition_time", "TIMESTAMP")]
    with pytest.raises(ValueError, match="_partition_time"):
        make_plan(fields, {"primary_keys": ["client_id", "_PARTITIONTIME"]}, partition="ingestion")


def partitions(days):
    return [
        {"id": f"202501{d:02d}", "key": 20250100 + d, "rows": 10, "modified": None} for d in days
    ]


def test_each_partition_is_read_on_its_own_with_its_value():
    plan = snapshot_plan(["client_id", "_PARTITIONTIME"])
    batches, _ = c._plan_partition_batches(
        plan, partitions([1, 2, 3]), None, None, {}, False, 2, streaming=True
    )
    assert [b.constants["_partition_time"] for b in batches] == [
        dt.datetime(2025, 1, d, tzinfo=UTC) for d in (1, 2, 3)
    ]


def test_rows_without_a_partition_time_are_not_read():
    plan = snapshot_plan(["client_id", "_PARTITIONTIME"])
    null = {"id": "__NULL__", "key": None, "rows": 5, "modified": None}
    batches, _ = c._plan_partition_batches(
        plan, partitions([1]) + [null], None, None, {}, False, 2, streaming=True
    )
    assert len(batches) == 1 and "IS NULL" not in " ".join(batches[0].restriction)


def test_partition_value_is_added_to_every_row():
    plan = snapshot_plan(["client_id", "_PARTITIONTIME"])
    batch = pa.record_batch({"client_id": [1, 2], "score": [0.5, None]})
    constants = {"_partition_time": dt.datetime(2025, 1, 2, tzinfo=UTC)}
    rows, _, _ = c._page_rows(plan, batch, constants)
    assert [r["_partition_time"] for r in rows] == ["2025-01-02T00:00:00Z"] * 2


def test_table_without_partition_keys_is_unchanged():
    plan = snapshot_plan(["client_id"])
    batches, _ = c._plan_partition_batches(plan, partitions([1, 2]), None, None, {}, False, 2)
    assert plan.partition_keys == {} and batches[0].constants is None and len(batches) == 1
