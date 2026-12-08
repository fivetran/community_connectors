"""Operations for the Neon Platform connector.

The API lists a project's operations newest first and has no time filter. Each sync pages from the newest
operation back to the newest one a completed read already reached, and reads again the operations that had not
finished when they were last synced.
"""

# For the age of an operation that has not finished
from datetime import datetime, timedelta

# The paced, retrying client for the Neon management API
import neon_client

# For enabling Logs in your connector code
from fivetran_connector_sdk import Logging as log

# For supporting Data operations like upsert(), update(), delete() and checkpoint()
from fivetran_connector_sdk import Operations as op

# The state key, the saved-dictionary reader and the checkpoint
from sync_state import OPERATIONS_STATE, save_state, saved_map

# The destination table name
from neon_tables import OPERATIONS_TABLE

# Row building and timestamp comparison
from transforms import RowIssues, build_operation_row, timestamp_value

# Operations in these states will not change again. An operation in any other state is read again on later
# syncs, for up to __OPEN_OPERATION_DAYS after it was created.
__TERMINAL_OPERATION_STATUSES = ("finished", "failed", "error", "cancelled", "skipped")
__OPEN_OPERATION_DAYS = 7


def write_operation(row: dict, open_operations: dict, counts: dict):
    """
    Upsert one operation and track it for another read while it can still change.

    Args:
        row: the operations row
        open_operations: created_at by id of the operations to read again, updated in place
        counts: rows written per table, updated in place
    """
    # The 'upsert' operation is used to insert or update data in the destination table.
    # The first argument is the name of the destination table.
    # The second argument is a dictionary containing the record to be upserted.
    op.upsert(table=OPERATIONS_TABLE, data=row)
    counts[OPERATIONS_TABLE] = counts.get(OPERATIONS_TABLE, 0) + 1
    if row["status"] in __TERMINAL_OPERATION_STATUSES:
        open_operations.pop(row["id"], None)
    else:
        open_operations[row["id"]] = row["created_at"]


def reread_open_operations(
    client, project_id: str, open_operations: dict, now: datetime, issues, counts
):
    """
    Read again the operations that had not finished when they were last synced.

    Args:
        client: the paced session
        project_id: the project id
        open_operations: created_at by id of the operations to read again, updated in place
        now: the time the sync started
        issues: counts of values the sync could not use
        counts: rows written per table, updated in place
    """
    for operation_id in sorted(open_operations):
        created_at = timestamp_value(open_operations[operation_id])
        if now - created_at > timedelta(days=__OPEN_OPERATION_DAYS):
            # Its row keeps the last status read; the connector stops asking about it
            open_operations.pop(operation_id)
            continue
        try:
            raw = neon_client.fetch_operation(client, project_id, operation_id)
        except neon_client.NeonNotFoundError:
            log.info(f"Operation {operation_id} is no longer available; its row keeps its status")
            open_operations.pop(operation_id)
            continue
        write_operation(build_operation_row(raw, project_id, issues), open_operations, counts)


def sync_operations(
    client, project_id: str, state: dict, now: datetime, issues: RowIssues, counts
):
    """
    Read a project's operations newest first, back to the newest operation the last completed read reached.

    The API has no time filter, so the read pages from the newest operation until it meets one older than the
    saved high-water mark. The mark moves only when a read reaches it, and the cursor of an unfinished read is
    checkpointed after every page, so a sync that stops midway continues from that page.

    Args:
        client: the paced session
        project_id: the project id
        state: the sync state, checkpointed after every page
        now: the time the sync started
        issues: counts of values the sync could not use
        counts: rows written per table, updated in place
    """
    saved = saved_map(state[OPERATIONS_STATE], project_id)
    progress = {
        "high_water": saved.get("high_water"),
        "read_cursor": saved.get("read_cursor"),
        "read_newest": saved.get("read_newest"),
        "open": dict(saved_map(saved, "open")),
    }
    state[OPERATIONS_STATE][project_id] = progress
    reread_open_operations(client, project_id, progress["open"], now, issues, counts)

    floor = timestamp_value(progress["high_water"]) if progress["high_water"] else None

    def fetch_page(cursor):
        return neon_client.fetch_operations_page(client, project_id, cursor)

    # A saved cursor the API refuses reads the operations again from the newest. The high-water mark is kept, so
    # that read still stops where the last completed one did.
    page, _ = neon_client.fetch_from_saved_cursor(
        fetch_page, progress["read_cursor"], f"operations of project {project_id}"
    )
    while True:
        raws, next_cursor = page
        reached_floor = False
        for raw in raws:
            row = build_operation_row(raw, project_id, issues)
            created_at = timestamp_value(row["created_at"])
            # Operations created at the high-water mark itself are read again, because several can share it
            if floor is not None and created_at < floor:
                reached_floor = True
                continue
            write_operation(row, progress["open"], counts)
            newest = progress["read_newest"]
            if newest is None or created_at > timestamp_value(newest):
                progress["read_newest"] = row["created_at"]
        if reached_floor or next_cursor is None:
            break
        progress["read_cursor"] = next_cursor
        save_state(state, issues)
        page = fetch_page(next_cursor)

    if progress["read_newest"] is not None:
        progress["high_water"] = progress["read_newest"]
    progress["read_cursor"] = None
    progress["read_newest"] = None
