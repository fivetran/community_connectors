"""Projects, branches and endpoints for the Neon Platform connector.

Each list is read in full on every sync. A row is upserted only when its fingerprint differs from the one saved
by the last sync, and a row the last sync wrote is marked deleted once a complete list no longer holds it.
"""

# The paced, retrying client for the Neon management API
import neon_client

# For enabling Logs in your connector code
from fivetran_connector_sdk import Logging as log

# For supporting Data operations like upsert(), update(), delete() and checkpoint()
from fivetran_connector_sdk import Operations as op

# The state keys and the saved-dictionary reader
from sync_state import (
    BRANCHES_STATE,
    ENDPOINTS_STATE,
    OPERATIONS_STATE,
    PROJECTS_STATE,
    saved_map,
)

# Destination table names
from neon_tables import BRANCHES_TABLE, ENDPOINTS_TABLE, PROJECTS_TABLE

# Row building and fingerprints
from transforms import (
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
    delete_missing_rows(
        BRANCHES_TABLE, state[BRANCHES_STATE].pop(project_id, None) or {}, {}, counts
    )
    delete_missing_rows(
        ENDPOINTS_TABLE, state[ENDPOINTS_STATE].pop(project_id, None) or {}, {}, counts
    )
    state[OPERATIONS_STATE].pop(project_id, None)


def sync_projects(client, settings: dict, state: dict, issues: RowIssues, counts: dict) -> tuple:
    """
    Read the organization's project list, write the projects that changed and mark deleted the ones that are gone.

    Args:
        client: the paced session
        settings: the parsed configuration
        state: the sync state, updated in place
        issues: counts of values the sync could not use
        counts: rows written and deleted per table, updated in place

    Returns:
        (the ids of the projects to sync, in the order the API lists them; whether the list was complete, which
        is False when the API named projects it could not read in time)
    """
    selected = settings["project_ids"]
    saved = state[PROJECTS_STATE]
    current = {}
    # Projects the organization still has that project_ids leaves out keep their saved fingerprint untouched
    unselected = {}
    project_ids = []
    unavailable = set()
    cursor = None
    while True:
        raws, next_cursor, page_unavailable = neon_client.fetch_projects_page(
            client, settings["org_id"], cursor
        )
        unavailable.update(page_unavailable)
        rows = [build_project_row(raw, issues) for raw in raws]
        if selected:
            unselected.update(
                {
                    row["id"]: saved[row["id"]]
                    for row in rows
                    if row["id"] not in selected and row["id"] in saved
                }
            )
            rows = [row for row in rows if row["id"] in selected]
        write_changed_rows(PROJECTS_TABLE, rows, saved, current, counts)
        project_ids = project_ids + [row["id"] for row in rows]
        if next_cursor is None:
            break
        cursor = next_cursor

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
            "marked deleted on this sync, and the next sync reads again the consumption that is requested by "
            "project."
        )
        log.warning(message)
        op.warning(message)
        state[PROJECTS_STATE] = {**saved, **current}
        return project_ids, False

    deleted = sorted(set(saved) - set(current) - set(unselected))
    delete_missing_rows(PROJECTS_TABLE, saved, {**current, **unselected}, counts)
    for project_id in deleted:
        forget_project(project_id, state, counts)
    state[PROJECTS_STATE] = {**current, **unselected}
    return project_ids, True


def sync_branches(client, project_id: str, state: dict, issues: RowIssues, counts):
    """
    Read every branch of a project, write the ones that changed and mark deleted the ones that are gone.

    Args:
        client: the paced session
        project_id: the project id
        state: the sync state, updated in place once the whole list is read
        issues: counts of values the sync could not use
        counts: rows written and deleted per table, updated in place
    """
    saved = saved_map(state[BRANCHES_STATE], project_id)
    current = {}
    cursor = None
    while True:
        raws, next_cursor = neon_client.fetch_branches_page(client, project_id, cursor)
        rows = [build_branch_row(raw, project_id, issues) for raw in raws]
        write_changed_rows(BRANCHES_TABLE, rows, saved, current, counts)
        if next_cursor is None:
            break
        cursor = next_cursor
    delete_missing_rows(BRANCHES_TABLE, saved, current, counts)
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
