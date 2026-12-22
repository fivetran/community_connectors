"""Projects, branches and endpoints for the Neon Platform connector.

Each list is read in full on every sync. A row is upserted only when its fingerprint differs from the one saved
by the last sync, and a row the last sync wrote is marked deleted once a complete list no longer holds it.

The project list and each branch list are checkpointed after every page with the page position and the rows
read so far, so a sync that stops midway continues from that page. A list is taken as proof that a row is gone
only when one sync read all of it. A read that continued an interrupted one writes rows and marks none deleted,
because its pages come from two different moments.
"""

# For the type hint of a saved page cursor
from typing import Optional

# The paced, retrying client for the Neon management API
import neon_client

# For enabling Logs in your connector code
from fivetran_connector_sdk import Logging as log

# For supporting Data operations like upsert(), update(), delete() and checkpoint()
from fivetran_connector_sdk import Operations as op

# The state keys, the saved-dictionary reader and the checkpoint
from sync_state import (
    BRANCHES_STATE,
    ENDPOINTS_STATE,
    LIST_PROGRESS_STATE,
    OPERATIONS_STATE,
    PROJECTS_STATE,
    branch_list_progress,
    save_state,
    saved_map,
)

# Destination table names
from neon_tables import BRANCHES_TABLE, ENDPOINTS_TABLE, PROJECTS_TABLE

# Row building and fingerprints
from transforms import (
    RecordLayoutError,
    RowIssues,
    build_branch_row,
    build_endpoint_row,
    build_project_row,
    fingerprint,
)


def write_changed_rows(table: str, rows: list, saved: dict, current: dict, counts: dict):
    """
    Upsert the rows of one page whose content changed since the last sync, and record every row's fingerprint.

    Args:
        table: the destination table, keyed by id
        rows: the rows of one page
        saved: fingerprint by id from the last sync
        current: fingerprint by id for this sync, updated in place
        counts: rows written per table, updated in place
    """
    for row in rows:
        row_fingerprint = fingerprint(row)
        current[row["id"]] = row_fingerprint
        if saved.get(row["id"]) == row_fingerprint:
            continue
        # The 'upsert' operation is used to insert or update data in the destination table.
        # The first argument is the name of the destination table.
        # The second argument is a dictionary containing the record to be upserted.
        op.upsert(table=table, data=row)
        counts[table] = counts.get(table, 0) + 1


def delete_missing_rows(table: str, saved: dict, current: dict, counts: dict):
    """
    Mark deleted every row the last sync wrote that a complete list no longer holds.

    Call this only after every page of the list was read successfully. A failed or partial read raises before
    it gets here, so a row is never deleted because a response could not be read.

    Args:
        table: the destination table, keyed by id
        saved: fingerprint by id from the last sync
        current: fingerprint by id of the complete list just read
        counts: rows deleted per table, updated in place under "<table> deleted"
    """
    for row_id in sorted(set(saved) - set(current)):
        # The 'delete' operation marks a row as deleted in the destination table.
        # The first argument is the name of the destination table.
        # The second argument is a dictionary containing the primary key of the row.
        op.delete(table=table, keys={"id": row_id})
        counts[f"{table} deleted"] = counts.get(f"{table} deleted", 0) + 1


def forget_project(project_id: str, state: dict, counts: dict):
    """
    Mark deleted the branches and endpoints of a project the organization no longer has, and drop its state.

    Args:
        project_id: the project the complete project list no longer holds
        state: the sync state, updated in place
        counts: rows deleted per table, updated in place
    """
    # The branches an interrupted read wrote are in its saved progress, not yet in the saved list
    interrupted = _rows_of_progress(branch_list_progress(state).pop(project_id, None) or {})
    saved = state[BRANCHES_STATE].pop(project_id, None) or {}
    delete_missing_rows(BRANCHES_TABLE, {**saved, **interrupted}, {}, counts)
    delete_missing_rows(
        ENDPOINTS_TABLE, state[ENDPOINTS_STATE].pop(project_id, None) or {}, {}, counts
    )
    state[OPERATIONS_STATE].pop(project_id, None)


def _rows_of_progress(progress: dict) -> dict:
    """
    Read every row an interrupted list read has written and no complete read has recorded yet.

    Args:
        progress: the saved progress of the list, empty when the last read finished

    Returns:
        Fingerprint by id: the rows of the read that saved the progress, and the rows it carried over from a
        read before it whose position was not continued
    """
    return {**saved_map(progress, "carried"), **saved_map(progress, "current")}


def _carried(written_before: dict, current: dict) -> dict:
    """
    Pick the rows a page position must carry besides the rows of its own read.

    A read that starts again from the first page replaces the saved progress of the read before it. The rows
    that read wrote would then be in no saved list, and one of them that is gone could never be marked deleted.

    Args:
        written_before: fingerprint by id of the rows earlier interrupted reads wrote
        current: fingerprint by id of the rows this read has seen

    Returns:
        The rows of written_before this read has not seen
    """
    return {row_id: value for row_id, value in written_before.items() if row_id not in current}


def _saved_cursor(progress: dict) -> Optional[str]:
    """
    Read the page cursor of an interrupted list read.

    Args:
        progress: the saved progress of the list, empty when the last read finished

    Returns:
        The cursor, or None when there is no usable one
    """
    cursor = progress.get("cursor")
    return cursor if isinstance(cursor, str) and cursor else None


def sync_projects(client, settings: dict, state: dict, issues: RowIssues, counts: dict) -> tuple:
    """
    Read the organization's project list, write the projects that changed and mark deleted the ones that are gone.

    Args:
        client: the paced session
        settings: the parsed configuration
        state: the sync state, checkpointed after every page but the last
        issues: counts of values the sync could not use
        counts: rows written and deleted per table, updated in place

    Returns:
        (the ids of the projects to sync, in the order the API lists them; whether the list was complete, which
        is False when the API named projects it could not read in time or the read continued an interrupted one)
    """
    selected = settings["project_ids"]
    saved = state[PROJECTS_STATE]
    # A read interrupted under another org_id or project_ids covered other projects, so it is not continued
    list_filter = fingerprint({"org_id": settings["org_id"], "project_ids": sorted(selected)})
    progress = saved_map(state[LIST_PROGRESS_STATE], PROJECTS_STATE)
    state[LIST_PROGRESS_STATE].pop(PROJECTS_STATE, None)
    # The rows an interrupted read wrote are known rows whether or not that read is continued, so one of them
    # that is gone can still be marked deleted
    written_before = _rows_of_progress(progress)
    known = {**saved, **written_before}
    if progress.get("filter") != list_filter:
        progress = {}

    def fetch_page(cursor):
        return neon_client.fetch_projects_page(client, settings["org_id"], cursor)

    page, resumed = neon_client.fetch_from_saved_cursor(
        fetch_page, _saved_cursor(progress), "projects"
    )
    if not resumed:
        progress = {}
    current = dict(saved_map(progress, "current"))
    # Projects the organization still has that project_ids leaves out keep their saved fingerprint untouched
    unselected = dict(saved_map(progress, "unselected"))
    project_ids = [
        project_id for project_id in progress.get("project_ids") or [] if project_id in current
    ]
    unavailable = {str(project_id) for project_id in progress.get("unavailable") or []}
    listed = 0
    while True:
        raws, next_cursor, page_unavailable = page
        listed += len(raws)
        unavailable.update(page_unavailable)
        rows = [build_project_row(raw, issues) for raw in raws]
        if selected:
            unselected.update(
                {
                    row["id"]: known[row["id"]]
                    for row in rows
                    if row["id"] not in selected and row["id"] in known
                }
            )
            rows = [row for row in rows if row["id"] in selected]
        write_changed_rows(PROJECTS_TABLE, rows, known, current, counts)
        project_ids = project_ids + [row["id"] for row in rows]
        if next_cursor is None:
            break
        # The page position is saved with the rows read so far, so an interrupted sync continues from this page
        state[LIST_PROGRESS_STATE][PROJECTS_STATE] = {
            "filter": list_filter,
            "cursor": next_cursor,
            "current": current,
            "carried": _carried(written_before, current),
            "unselected": unselected,
            "project_ids": project_ids,
            "unavailable": sorted(unavailable),
        }
        save_state(state, issues)
        page = fetch_page(next_cursor)
    state[LIST_PROGRESS_STATE].pop(PROJECTS_STATE, None)

    # A configured project the API timed out on is reported as unread below, not as missing
    missing = [
        project_id
        for project_id in selected
        if project_id not in current and project_id not in unavailable
    ]
    if missing:
        message = (
            f"{len(missing)} of the configured project_ids are not in the organization's project list: "
            f"{', '.join(missing)}."
        )
        log.warning(message)
        op.warning(message)

    if unavailable:
        # The API timed out on some projects and listed only their ids, so the list is not complete and proves
        # nothing about which projects are gone
        message = (
            f"The API could not read {len(unavailable)} project(s) in time. They are not synced, no project is "
            "marked deleted on this sync, and the next sync reads branch usage again for the same range."
        )
        log.warning(message)
        op.warning(message)
        state[PROJECTS_STATE] = {**known, **current}
        return project_ids, False

    if resumed:
        # The pages come from two syncs, so a project missing from them is not proven gone, and a project
        # created since the first of them may be missing. The next sync reads the whole list and marks deleted
        # what it no longer holds. The list is reported as incomplete, which holds the position of the usage
        # that is requested for the listed projects.
        state[PROJECTS_STATE] = {**known, **current}
        return project_ids, False

    if known and not listed:
        # An empty list is a valid answer for an organization whose projects were all deleted, so the rows are
        # marked deleted. It is also what a wrong answer looks like, so it is reported instead of passing
        # silently.
        message = (
            f"The API returned no projects for an organization that had {len(known)} at the last sync. Their "
            "rows are marked deleted. If the projects still exist, the next sync writes them again."
        )
        log.warning(message)
        op.warning(message)

    deleted = sorted(set(known) - set(current) - set(unselected))
    delete_missing_rows(PROJECTS_TABLE, known, {**current, **unselected}, counts)
    for project_id in deleted:
        forget_project(project_id, state, counts)
    state[PROJECTS_STATE] = {**current, **unselected}
    # After an empty answer for an organization that had projects, the list is reported as incomplete, which
    # holds the position of the usage that is requested for the listed projects
    return project_ids, not (known and not listed)


def sync_branches(client, project_id: str, state: dict, issues: RowIssues, counts):
    """
    Read every branch of a project, write the ones that changed and mark deleted the ones that are gone.

    Args:
        client: the paced session
        project_id: the project id
        state: the sync state, checkpointed after every page but the last
        issues: counts of values the sync could not use
        counts: rows written and deleted per table, updated in place

    Raises:
        NeonNotFoundError: when the project is gone. The branches already written are kept in the state first,
            so they are marked deleted with the project.
    """
    saved = saved_map(state[BRANCHES_STATE], project_id)
    interrupted = branch_list_progress(state)
    progress = saved_map(interrupted, project_id)
    interrupted.pop(project_id, None)

    def fetch_page(cursor):
        return neon_client.fetch_branches_page(client, project_id, cursor)

    # The branches an interrupted read wrote are known rows whether or not that read is continued, so one of
    # them that is gone can still be marked deleted
    written_before = _rows_of_progress(progress)
    known = {**saved, **written_before}
    current = {}
    resumed = False
    try:
        page, resumed = neon_client.fetch_from_saved_cursor(
            fetch_page, _saved_cursor(progress), f"branches of project {project_id}"
        )
        if resumed:
            current = dict(saved_map(progress, "current"))
        while True:
            raws, next_cursor = page
            rows = [build_branch_row(raw, project_id, issues) for raw in raws]
            write_changed_rows(BRANCHES_TABLE, rows, known, current, counts)
            if next_cursor is None:
                break
            # The page position is saved with the branches read so far, so an interrupted sync continues from
            # this page
            interrupted[project_id] = {
                "cursor": next_cursor,
                "current": current,
                "carried": _carried(written_before, current),
            }
            save_state(state, issues)
            page = fetch_page(next_cursor)
    except neon_client.NeonNotFoundError:
        # The project was deleted during the read. A branch written by an earlier page is in no saved list
        # yet, so it is recorded here; otherwise it could never be marked deleted with its project. The list
        # is incomplete, so nothing is marked deleted from it.
        interrupted.pop(project_id, None)
        state[BRANCHES_STATE][project_id] = {**known, **current}
        raise
    except (neon_client.NeonApiError, RecordLayoutError):
        # Any other failure leaves the project to be read again. If it happened before this read saved a page
        # position of its own, the one it started from is put back, because the sync can go on to checkpoint
        # the state and the branches that position recorded must stay known.
        if progress and project_id not in interrupted:
            interrupted[project_id] = progress
        raise
    interrupted.pop(project_id, None)
    if resumed:
        # The pages come from two syncs, so a branch missing from them is not proven gone. The next sync
        # reads the whole list and marks deleted what it no longer holds.
        state[BRANCHES_STATE][project_id] = {**known, **current}
        return
    delete_missing_rows(BRANCHES_TABLE, known, current, counts)
    state[BRANCHES_STATE][project_id] = current


def sync_endpoints(client, project_id: str, state: dict, issues: RowIssues, counts):
    """
    Read every compute endpoint of a project, write the ones that changed and mark deleted the ones that are gone.

    Args:
        client: the paced session
        project_id: the project id
        state: the sync state, updated in place once the list is read
        issues: counts of values the sync could not use
        counts: rows written and deleted per table, updated in place
    """
    saved = saved_map(state[ENDPOINTS_STATE], project_id)
    current = {}
    rows = [
        build_endpoint_row(raw, project_id, issues)
        for raw in neon_client.fetch_endpoints(client, project_id)
    ]
    write_changed_rows(ENDPOINTS_TABLE, rows, saved, current, counts)
    delete_missing_rows(ENDPOINTS_TABLE, saved, current, counts)
    state[ENDPOINTS_STATE][project_id] = current
