"""Consumption history for the Neon Platform connector.

Usage is read in time windows from each table's saved position to the bucket in progress. A bucket is one day
for the daily tables and one hour for the hourly ones.
"""

# For time windows
from datetime import datetime, timedelta, timezone

# The paced, retrying client for the Neon management API
import neon_client

# For enabling Logs in your connector code
from fivetran_connector_sdk import Logging as log

# For supporting Data operations like upsert(), update(), delete() and checkpoint()
from fivetran_connector_sdk import Operations as op

# The state key, the saved-dictionary reader and the checkpoint
from sync_state import CONSUMPTION_STATE, save_state, saved_map

# The consumption tables and the metric names of the two consumption endpoints
from neon_tables import (
    BRANCH_CONSUMPTION_DAILY_TABLE,
    BRANCH_CONSUMPTION_HOURLY_TABLE,
    BRANCH_METRICS,
    PROJECT_CONSUMPTION_DAILY_TABLE,
    PROJECT_CONSUMPTION_HOURLY_TABLE,
    PROJECT_METRICS,
)

# Row building and fingerprints
from transforms import RowIssues, build_consumption_rows, fingerprint

# The API refuses a daily range that starts 60 or more days before the current day
MAX_DAILY_LOOKBACK_DAYS = 59
# The API keeps hourly consumption for 168 hours and refuses a range that starts at that edge
HOURLY_RETENTION_HOURS = 168
__HOURLY_LOOKBACK_HOURS = 166

# Consumption windows, in buckets (days for daily tables, hours for hourly ones). Each sync reads the most
# recent buckets again, because the API does not document when a recent bucket stops changing.
__DAILY_WINDOW_DAYS = 10
__DAILY_REREAD_DAYS = 3
__HOURLY_WINDOW_HOURS = 48
__HOURLY_REREAD_HOURS = 24

__STATE_TIME_FORMAT = "%Y-%m-%dT%H:%M:%SZ"


def consumption_tables(settings: dict) -> list:
    """
    List the consumption tables this connection writes, with how each is read.

    Args:
        settings: the parsed configuration

    Returns:
        One dict per table: the API scope and granularity, the bucket length, the metrics, and the window,
        re-read, first-sync lookback and oldest-readable lengths in buckets
    """
    daily = {
        "granularity": "daily",
        "bucket": timedelta(days=1),
        "window": __DAILY_WINDOW_DAYS,
        "reread": __DAILY_REREAD_DAYS,
        "lookback": settings["consumption_lookback_days"],
        "oldest": MAX_DAILY_LOOKBACK_DAYS,
    }
    hourly = {
        "granularity": "hourly",
        "bucket": timedelta(hours=1),
        "window": __HOURLY_WINDOW_HOURS,
        "reread": __HOURLY_REREAD_HOURS,
        "lookback": __HOURLY_LOOKBACK_HOURS,
        "oldest": __HOURLY_LOOKBACK_HOURS,
    }
    project_scope = {"scope": "projects", "metrics": PROJECT_METRICS}
    branch_scope = {"scope": "branches", "metrics": BRANCH_METRICS}
    tables = [
        {"table": PROJECT_CONSUMPTION_DAILY_TABLE, **project_scope, **daily},
        {"table": BRANCH_CONSUMPTION_DAILY_TABLE, **branch_scope, **daily},
    ]
    if settings["sync_hourly_consumption"]:
        tables = tables + [
            {"table": PROJECT_CONSUMPTION_HOURLY_TABLE, **project_scope, **hourly},
            {"table": BRANCH_CONSUMPTION_HOURLY_TABLE, **branch_scope, **hourly},
        ]
    return tables


def project_id_batches(spec: dict, settings: dict, project_ids: list) -> list:
    """
    Split a consumption read into requests of at most 100 projects.

    Args:
        spec: one entry of consumption_tables()
        settings: the parsed configuration
        project_ids: the ids of the projects this sync read

    Returns:
        A list of project id lists, one per request sequence. [None] reads every project of the organization,
        including deleted ones, which only the project-level endpoint supports.
    """
    if spec["scope"] == "projects" and not settings["project_ids"]:
        return [None]
    batches = []
    for first in range(0, len(project_ids), neon_client.MAX_PROJECT_IDS_PER_REQUEST):
        last = first + neon_client.MAX_PROJECT_IDS_PER_REQUEST
        batches.append(project_ids[first:last])
    return batches


def sync_consumption_window(
    client, spec: dict, settings: dict, batches: list, start, end, issues, counts
) -> list:
    """
    Read one time window of one consumption table and upsert its rows.

    Args:
        client: the paced session
        spec: one entry of consumption_tables()
        settings: the parsed configuration
        batches: the project id batches from project_id_batches()
        start: the first moment of the window
        end: the moment the window stops before
        issues: counts of values the sync could not use
        counts: rows written per table, updated in place

    Returns:
        The sorted names of the sources whose read failed somewhere in the window; empty when all were read
    """
    table = spec["table"]
    degraded = set()
    for batch in batches:
        cursor = None
        while True:
            entries, page_degraded, next_cursor = neon_client.fetch_consumption_page(
                client,
                spec["scope"],
                settings["org_id"],
                batch,
                spec["granularity"],
                start,
                end,
                spec["metrics"],
                cursor,
            )
            degraded.update(page_degraded)
            for entry in entries:
                for row in build_consumption_rows(
                    table, entry, spec["metrics"], page_degraded, issues
                ):
                    # The 'upsert' operation is used to insert or update data in the destination table.
                    # The first argument is the name of the destination table.
                    # The second argument is a dictionary containing the record to be upserted.
                    op.upsert(table=table, data=row)
                    counts[table] = counts.get(table, 0) + 1
            if next_cursor is None:
                break
            cursor = next_cursor
    return sorted(degraded)


def _saved_time(saved: dict, table: str, key: str):
    """
    Read one of the moments saved for a consumption table.

    Args:
        saved: the table's saved progress
        table: the table, for the error message
        key: "next", where the next read starts, or "read_at", the bucket in progress when that was saved

    Returns:
        The UTC datetime, or None when the key is not saved

    Raises:
        RuntimeError: if the saved value is not a timestamp
    """
    value = saved.get(key)
    if value is None:
        return None
    try:
        return datetime.strptime(value, __STATE_TIME_FORMAT).replace(tzinfo=timezone.utc)
    except (TypeError, ValueError) as e:
        raise RuntimeError(f"Saved state for {table} has an unreadable position") from e


def sync_consumption(
    client,
    spec: dict,
    settings: dict,
    project_ids: list,
    state: dict,
    now: datetime,
    issues: RowIssues,
    counts: dict,
    project_list_is_complete: bool = True,
):
    """
    Read one consumption table from its saved position to the current bucket, one window at a time.

    The first sync, and the first sync after org_id or project_ids changes, starts the lookback before the
    current bucket. A later sync continues from the saved position and reads again the buckets that were recent
    when it was saved. A read that stopped further back than those continues exactly where it stopped. No sync
    starts earlier than the API still holds. The bucket in progress is read on every sync and is never recorded
    as done.

    A read requested by project id covers only the projects the project list returned. When that list was
    incomplete, the rows are written and the saved position does not move, so the next sync reads the same
    range for the projects that were missing.

    When the reads of one or more syncs reach the bucket in progress without a single row for an organization
    that has projects, the saved position goes back to where those reads began, and the range is reported.

    When the API reports that a source failed for a window, the window's rows are still written, with null for
    the metrics that source supplies. The saved position then stops moving for the rest of the sync, so the next
    sync reads that window again.

    Args:
        client: the paced session
        spec: one entry of consumption_tables()
        settings: the parsed configuration
        project_ids: the ids of the projects this sync read
        state: the sync state, checkpointed after every window
        now: the current time, taken when this table's read starts
        issues: counts of values the sync could not use
        counts: rows written per table, updated in place
        project_list_is_complete: False when the API named projects it could not read in time
    """
    table = spec["table"]
    bucket = spec["bucket"]
    # Changing org_id or project_ids changes which projects the table covers, so its history is read again from
    # the start
    project_filter = fingerprint(
        {"org_id": settings["org_id"], "project_ids": sorted(settings["project_ids"])}
    )
    saved = saved_map(state[CONSUMPTION_STATE], table)
    if saved.get("project_filter") != project_filter:
        saved = {}
    saved_next = _saved_time(saved, table, "next")
    midnight = now.replace(hour=0, minute=0, second=0, microsecond=0)
    current_bucket = midnight + bucket * ((now - midnight) // bucket)
    end = current_bucket + bucket
    if saved_next is None:
        start = current_bucket - bucket * spec["lookback"]
    else:
        # The configured lookback applies to the first read only. A later sync continues from its saved
        # position however long ago that was. The buckets that were recent when the position was saved are
        # read again, because they may have changed since; a read that stopped further back than those
        # continues exactly where it stopped.
        start = min(saved_next, current_bucket)
        saved_read_at = _saved_time(saved, table, "read_at")
        if saved_read_at is not None:
            start = min(start, saved_read_at - bucket * spec["reread"])
        # Never earlier than the oldest bucket the API still returns
        start = max(start, current_bucket - bucket * spec["oldest"])
    # Where the run of reads without a single row began, if the last read ended inside one
    empty_from = saved.get("empty_from") or start.strftime(__STATE_TIME_FORMAT)

    batches = project_id_batches(spec, settings, project_ids)
    windows_left = settings["max_windows_per_sync"]
    position_is_frozen = batches != [None] and not project_list_is_complete
    rows_before = counts.get(table, 0)
    while start < end and windows_left > 0:
        window_end = min(start + bucket * spec["window"], end)
        degraded = sync_consumption_window(
            client, spec, settings, batches, start, window_end, issues, counts
        )
        if degraded:
            position_is_frozen = True
            message = (
                f"{table}: the API could not read {', '.join(degraded)} usage for "
                f"{start.strftime(__STATE_TIME_FORMAT)} to {window_end.strftime(__STATE_TIME_FORMAT)}. "
                "Those metrics are null for that window and the next sync reads it again."
            )
            log.warning(message)
            op.warning(message)
        if not position_is_frozen:
            position = {
                "next": min(window_end, current_bucket).strftime(__STATE_TIME_FORMAT),
                "project_filter": project_filter,
                "read_at": current_bucket.strftime(__STATE_TIME_FORMAT),
            }
            if counts.get(table, 0) == rows_before:
                position["empty_from"] = empty_from
            state[CONSUMPTION_STATE][table] = position
        save_state(state, issues)
        start = window_end
        windows_left -= 1

    if start < end:
        log.info(
            f"{table}: read up to {start.strftime(__STATE_TIME_FORMAT)}; the next sync continues"
        )
    elif project_ids and not position_is_frozen and counts.get(table, 0) == rows_before:
        # The API answers a request it cannot serve in full, such as one that names a metric it no longer
        # knows, with HTTP 200 and no usage. So no rows at all, from the start of the run of empty reads
        # through the bucket in progress, for an organization that has projects, is reported instead of being
        # recorded as read. The saved position goes back to where that run began.
        message = (
            f"{table}: the API returned no usage for {empty_from} to "
            f"{end.strftime(__STATE_TIME_FORMAT)} although the organization has projects. No rows were "
            "written, and the next sync reads the range again."
        )
        log.warning(message)
        op.warning(message)
        state[CONSUMPTION_STATE][table] = {
            "next": empty_from,
            "project_filter": project_filter,
            "empty_from": empty_from,
        }
        save_state(state, issues)
