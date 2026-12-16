"""Consumption history for the Neon Platform connector.

Usage is read in time windows from each table's saved position to the bucket in progress. A bucket is one day
for the daily tables and one hour for the hourly ones. A window is checkpointed after every full page with the
page position, so a sync that stops inside a window continues from that page.
"""

# For time windows
from datetime import datetime, timedelta, timezone

# For the type hints of the page position a window continues from
from typing import Callable, Optional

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
    if spec["scope"] == "projects":
        if not settings["project_ids"]:
            return [None]
        # The configured ids are requested, not the ones the project list returned, so a configured project
        # that has been deleted is still asked for. The API ignores an id it does not know.
        project_ids = list(settings["project_ids"])
    batches = []
    for first in range(0, len(project_ids), neon_client.MAX_PROJECT_IDS_PER_REQUEST):
        last = first + neon_client.MAX_PROJECT_IDS_PER_REQUEST
        batches.append(project_ids[first:last])
    return batches


def sync_consumption_window(
    client,
    spec: dict,
    settings: dict,
    batches: list,
    start,
    end,
    issues,
    counts,
    resume_from: Optional[tuple] = None,
    page_done: Optional[Callable] = None,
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
        resume_from: (batch index, cursor) of the page an interrupted read of this window stopped before, or None
        page_done: called after every full page and every batch but the last with (the index of the batch the
            next page belongs to, that page's cursor or None for a batch's first page, the sources that failed
            so far)

    Returns:
        The sorted names of the sources whose read failed somewhere in the window; empty when all were read
    """
    table = spec["table"]
    degraded = set()
    first_batch, saved_cursor = resume_from or (0, None)
    for index in range(first_batch, len(batches)):
        batch = batches[index]

        def fetch_page(cursor, batch=batch):
            return neon_client.fetch_consumption_page(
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

        # A saved cursor the API refuses reads its batch again from the first page. The rows are upserts, so
        # reading a page twice writes the same rows.
        page, _ = neon_client.fetch_from_saved_cursor(
            fetch_page, saved_cursor if index == first_batch else None, table
        )
        while True:
            entries, page_degraded, next_cursor = page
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
            # A page that is not full is followed only by the empty page that ends the list, so its position
            # is not worth a checkpoint
            if page_done is not None and len(entries) >= neon_client.consumption_page_size(
                spec["scope"]
            ):
                page_done(index, next_cursor, degraded)
            page = fetch_page(next_cursor)
        if page_done is not None and index + 1 < len(batches):
            page_done(index + 1, None, degraded)
    return sorted(degraded)


def _resume_point(saved: dict, window: dict, count: int) -> Optional[tuple]:
    """
    Find where an interrupted read of a window stopped, if the saved page position belongs to this window.

    The position is used only while the bucket in progress is the one it was saved in. Later than that, the
    pages read before the interruption no longer hold the latest values of the recent buckets, so the window
    is read from its first page.

    Args:
        saved: the table's saved progress
        window: the window's start, end, bucket in progress and batches fingerprint, as saved with a page
        count: how many batches there are

    Returns:
        (batch index, cursor or None), or None when the window is read from its first page
    """
    page = saved_map(saved, "page")
    if any(page.get(key) != value for key, value in window.items()):
        return None
    batch, cursor = page.get("batch"), page.get("cursor")
    if not isinstance(batch, int) or isinstance(batch, bool) or not 0 <= batch < count:
        return None
    if cursor is not None and not (isinstance(cursor, str) and cursor):
        return None
    return batch, cursor


def _saved_time(saved: dict, table: str, key: str):
    """
    Read one of the moments saved for a consumption table.

    Args:
        saved: the table's saved progress
        table: the table, for the error message
        key: "next", where the next read starts, "read_at", the bucket in progress when that was saved, or
            "first_start", the bucket a first read that has not finished its first window started from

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
    current bucket. A first read stopped inside its first window is read again from the bucket it started
    from. A later sync continues from the saved position and reads again the buckets that were recent when it
    was saved. A read that stopped further back than those continues exactly where it stopped. No sync starts
    earlier than the API still holds. The bucket in progress is read on every sync and is never recorded
    as done.

    Branch usage is requested for the projects the project list returned. When that list was incomplete, the
    rows are written and the saved position does not move, so the next sync reads the same range for the
    projects that were missing. Project usage is requested for the whole organization, or for the configured
    project_ids, and does not depend on the list.

    Inside a window, the position of the next page is checkpointed after every full page. A sync that stops there
    continues from that page when it next reads the same window with the same projects while the same bucket
    is in progress, and otherwise reads the window from its first page.

    A read that reaches the bucket in progress without a single row, for an organization that has projects, is
    reported with a warning.

    When the API reports that a source failed for a window, the window's rows are still written, with null for
    the metrics that source supplies. The saved position then stops moving for the rest of the sync, so the next
    sync reads that window again.

    Args:
        client: the paced session
        spec: one entry of consumption_tables()
        settings: the parsed configuration
        project_ids: the ids of the projects this sync read
        state: the sync state, checkpointed after every page and every window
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
        # A first read that stopped after a page checkpoint saved the bucket it started from, so a sync on a
        # later day reads from that bucket and not from the lookback before its own day, which would skip the
        # oldest buckets for the pages that were not read
        start = _saved_time(saved, table, "first_start") or (
            current_bucket - bucket * spec["lookback"]
        )
        start = max(start, current_bucket - bucket * spec["oldest"])
    else:
        # The configured lookback applies to the first read only. A later sync continues from its saved
        # position however long ago that was. The buckets that were recent when the position was saved are
        # read again, because they may have changed since; a read that stopped further back than those
        # continues exactly where it stopped.
        saved_read_at = _saved_time(saved, table, "read_at") or saved_next
        start = min(saved_next, current_bucket, saved_read_at - bucket * spec["reread"])
        # Never earlier than the oldest bucket the API still returns
        start = max(start, current_bucket - bucket * spec["oldest"])
    first_start = start

    batches = project_id_batches(spec, settings, project_ids)
    batches_fingerprint = fingerprint({"batches": batches})
    windows_left = settings["max_windows_per_sync"]
    position_is_frozen = spec["scope"] == "branches" and not project_list_is_complete
    rows_before = counts.get(table, 0)
    continued = False
    while start < end and windows_left > 0:
        window_end = min(start + bucket * spec["window"], end)
        window = {
            "start": start.strftime(__STATE_TIME_FORMAT),
            "end": window_end.strftime(__STATE_TIME_FORMAT),
            "bucket": current_bucket.strftime(__STATE_TIME_FORMAT),
            "batches": batches_fingerprint,
        }
        # Only the first window of a sync can continue an interrupted read
        resume_from = None
        if start == first_start:
            if not position_is_frozen:
                resume_from = _resume_point(saved, window, len(batches))
                continued = resume_from is not None
            if resume_from is None:
                # A read that does not continue the saved page position drops it before its first page. Any
                # checkpoint taken during the read, by this table or another, would otherwise save the old
                # position beside rows this read has already overwritten, and a later sync could continue
                # from it and skip those rows.
                entry = saved_map(state[CONSUMPTION_STATE], table)
                if "page" in entry:
                    state[CONSUMPTION_STATE][table] = {
                        k: v for k, v in entry.items() if k != "page"
                    }

        def page_done(batch: int, cursor: Optional[str], failed_sources: set, window=window):
            # A window that is going to be read again in full is not continued from a page
            if position_is_frozen or failed_sources:
                return
            entry = saved_map(state[CONSUMPTION_STATE], table)
            entry = dict(entry) if entry.get("project_filter") == project_filter else {}
            entry["project_filter"] = project_filter
            if "next" not in entry:
                # The first read saves where it started with its first page position
                entry["first_start"] = first_start.strftime(__STATE_TIME_FORMAT)
            entry["page"] = {**window, "batch": batch, "cursor": cursor}
            state[CONSUMPTION_STATE][table] = entry
            save_state(state, issues)

        degraded = sync_consumption_window(
            client,
            spec,
            settings,
            batches,
            start,
            window_end,
            issues,
            counts,
            resume_from,
            page_done,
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
            state[CONSUMPTION_STATE][table] = {
                "next": min(window_end, current_bucket).strftime(__STATE_TIME_FORMAT),
                "project_filter": project_filter,
                "read_at": current_bucket.strftime(__STATE_TIME_FORMAT),
            }
        else:
            # The window is read again in full by the next sync, so no page position of it is kept
            entry = saved_map(state[CONSUMPTION_STATE], table)
            if saved_next is None and (
                entry.get("project_filter") != project_filter or "next" not in entry
            ):
                # A first read that stops moving saves its start, so the next sync reads again from that start
                # and not from the configured lookback before its own day, which would skip the oldest buckets
                state[CONSUMPTION_STATE][table] = {
                    "next": first_start.strftime(__STATE_TIME_FORMAT),
                    "project_filter": project_filter,
                    "read_at": current_bucket.strftime(__STATE_TIME_FORMAT),
                }
            elif "page" in entry:
                state[CONSUMPTION_STATE][table] = {k: v for k, v in entry.items() if k != "page"}
        save_state(state, issues)
        start = window_end
        windows_left -= 1

    if start < end:
        log.info(
            f"{table}: read up to {start.strftime(__STATE_TIME_FORMAT)}; the next sync continues"
        )
    elif project_ids and not continued and counts.get(table, 0) == rows_before:
        # The API can answer HTTP 200 with no usage for a request it does not serve in full. A read through the
        # bucket in progress that wrote no row for an organization that has projects is therefore reported on
        # the dashboard. The position still moves: Neon also returns no usage for periods before an
        # organization's plan included the endpoint, and those must not be read again on every sync.
        message = (
            f"{table}: the API returned no usage for {first_start.strftime(__STATE_TIME_FORMAT)} to "
            f"{end.strftime(__STATE_TIME_FORMAT)} although the organization has projects. No rows were "
            "written for that range. If usage was expected, a full re-sync reads the range again."
        )
        log.warning(message)
        op.warning(message)
