"""The team, its projects with their cron jobs and domains, and the team's domains.

These lists are read in full on every sync. A row the connector wrote is marked deleted once a complete list no
longer holds it, and a project only after its own read answers 404. With project_ids, each configured project is
read on its own instead of the project list. A list is complete when one sync read every page of it: the project
list and the team domain list are checkpointed after every page, and a sync that continues an interrupted list
writes rows but marks none deleted, because its pages come from two different moments.
"""

# The paced, retrying client for the Vercel REST API
import vercel_client

# For enabling Logs in your connector code
from fivetran_connector_sdk import Logging as log

# For supporting Data operations like upsert(), update(), delete() and checkpoint()
from fivetran_connector_sdk import Operations as op

# The state keys, the delete-tracking key lists and the checkpoint
from sync_state import LIST_PROGRESS_STATE, forget_scope, known_keys, save_state, upsert_row

# Destination table names
from vercel_tables import (
    DOMAIN_TABLE,
    PROJECT_CRON_JOB_TABLE,
    PROJECT_DOMAIN_TABLE,
    PROJECT_TABLE,
    TEAM_TABLE,
)

# Row building
from transforms import (
    RecordLayoutError,
    RowIssues,
    build_cron_job_rows,
    build_domain_row,
    build_project_domain_row,
    build_project_row,
    build_team_row,
    domain_id_of,
    project_id_of,
)

# Joins the path and schedule of a cron job into one saved key; it cannot occur in either
__KEY_SEPARATOR = "\x1f"
# The statuses that mean the API refused a saved page cursor as sent
__REFUSED_CURSOR_STATUSES = (400, 404, 410, 422)


def _delete(table: str, keys: dict, counts: dict):
    """
    Mark one row deleted and count it.

    Args:
        table: the destination table
        keys: the row's primary key
        counts: rows deleted per table, updated in place under "<table> deleted"
    """
    # The 'delete' operation marks a row as deleted in the destination table.
    # The first argument is the name of the destination table.
    # The second argument is a dictionary containing the primary key of the row.
    op.delete(table=table, keys=keys)
    counts[f"{table} deleted"] = counts.get(f"{table} deleted", 0) + 1


def _remember(known: list, key: str):
    """
    Add a key to a saved key list, in place, once.

    Args:
        known: the saved keys of a table, held in the state
        key: the key of a row just upserted
    """
    if key not in known:
        known.append(key)


def _cron_key(row: dict) -> str:
    """
    Join a cron job row's path and schedule into its saved key.

    Args:
        row: a project_cron_job row

    Returns:
        The saved key
    """
    return f"{row['path']}{__KEY_SEPARATOR}{row['schedule']}"


def _delete_cron(project_id: str, key: str, counts: dict):
    """
    Mark one cron job deleted from its saved key.

    Args:
        project_id: the project the cron job belonged to
        key: the saved key, path and schedule joined
        counts: rows deleted per table, updated in place
    """
    path, _, schedule = key.partition(__KEY_SEPARATOR)
    _delete(
        PROJECT_CRON_JOB_TABLE,
        {"project_id": project_id, "path": path, "schedule": schedule},
        counts,
    )


def read_team(client, settings: dict) -> dict:
    """
    Read the team the connection syncs. Without team_id, the one team the token reads is used, and every later
    request is scoped to it: a request without teamId reads the token owner's personal account instead.

    Args:
        client: the paced session, scoped to the team found when no team_id is configured
        settings: the parsed configuration

    Returns:
        The team record

    Raises:
        VercelAccessError: if the token cannot read the team
        VercelApiError: if the token reads no team or several and no team_id is configured, or the team has no id
    """
    try:
        if settings["team_id"]:
            return vercel_client.fetch_team(client, settings["team_id"])
        teams = vercel_client.fetch_teams(client)
    except vercel_client.VercelApiError as e:
        if e.status_code == 403:
            raise vercel_client.VercelAccessError(
                f"The token cannot read the team ({e}). Create a token scoped to the whole team, not to "
                "one project."
            ) from e
        raise
    if len(teams) != 1:
        raise vercel_client.VercelApiError(
            f"The token reads {len(teams)} teams; set team_id to the team this connection syncs"
        )
    team = teams[0]
    team_id = team.get("id") if isinstance(team, dict) else None
    if not isinstance(team_id, str) or not team_id:
        raise vercel_client.VercelApiError("The team the token reads has no id")
    client.team_id = team_id
    return team


def sync_team(client, settings: dict, issues: RowIssues, counts: dict):
    """
    Read the team the connection syncs and write its row.

    Args:
        client: the paced session
        settings: the parsed configuration
        issues: counts of values the sync could not use
        counts: rows written per table, updated in place
    """
    upsert_row(TEAM_TABLE, build_team_row(read_team(client, settings), issues), counts)


def sync_cron_jobs(raw_project: dict, project_id: str, state: dict, issues, counts: dict):
    """
    Write a project's cron jobs and mark deleted the ones its definitions no longer hold. The definitions come
    inside the project record, so every read of the project is a complete list of them.

    Args:
        raw_project: the project as the project list returned it
        project_id: the project id
        state: the sync state, updated in place
        issues: counts of values the sync could not use
        counts: rows written and deleted per table, updated in place
    """
    known = known_keys(state, PROJECT_CRON_JOB_TABLE, project_id)
    current = []
    rows, skipped = build_cron_job_rows(raw_project, issues)
    for row in rows:
        upsert_row(PROJECT_CRON_JOB_TABLE, row, counts)
        key = _cron_key(row)
        _remember(known, key)
        current.append(key)
    # A definition that could not be read may be a saved one: a saved cron job with its path is not marked
    # deleted, and when the skipped definition has no path, no saved cron job of the project is
    issues.cron_definitions_skipped += len(skipped)
    protected = [
        key
        for key in known
        if key not in current and (None in skipped or key.partition(__KEY_SEPARATOR)[0] in skipped)
    ]
    for key in [key for key in known if key not in current and key not in protected]:
        _delete_cron(project_id, key, counts)
    known[:] = current + protected


def sync_project_domains(client, project_id: str, state: dict, issues, counts: dict):
    """
    Write a project's domains and, once every page is read, mark deleted the ones the list no longer holds.

    A project deleted after it was read answers HTTP 404. Its domains are skipped and counted for a dashboard
    warning, and the keys of any domain already written stay saved, so a later sync marks them deleted once the
    project's own read answers 404.

    Args:
        client: the paced session
        project_id: the project id
        state: the sync state, updated in place
        issues: counts of values and projects the sync could not use
        counts: rows written and deleted per table, updated in place
    """
    known = known_keys(state, PROJECT_DOMAIN_TABLE, project_id)
    current = []
    seen = set()
    followed = set()
    cursor = None
    try:
        while True:
            rows, cursor = vercel_client.fetch_project_domains_page(client, project_id, cursor)
            for raw in rows:
                # The page after a page edge starts with the domains of the edge's millisecond again
                if isinstance(raw.get("name"), str) and raw["name"] in seen:
                    continue
                row = build_project_domain_row(raw, project_id, issues)
                upsert_row(PROJECT_DOMAIN_TABLE, row, counts)
                _remember(known, row["name"])
                current.append(row["name"])
                seen.add(row["name"])
            if cursor is None:
                break
            if cursor is vercel_client.UNCLEAR_END:
                # The domains may go on past this page, so none is marked deleted and every saved key stays
                issues.reads_ended_unconfirmed += 1
                return
            vercel_client.check_new_cursor(followed, cursor, f"domains of project {project_id}")
            # Commit this page's rows and keys before the next one. The project list's saved position still
            # points at the page holding this project, so a resume reads the project again from its first
            # domain page.
            save_state(state, issues)
    except vercel_client.VercelNotFoundError:
        log.warning(f"Project {project_id} was read and then not found; its domains were skipped")
        issues.projects_not_found += 1
        return
    for name in [name for name in known if name not in current]:
        _delete(PROJECT_DOMAIN_TABLE, {"project_id": project_id, "name": name}, counts)
    known[:] = current


def forget_project(project_id: str, state: dict, counts: dict):
    """
    Mark a project deleted with its cron jobs and domains, and drop its saved keys. Called only once the
    project's own read answered 404.

    A project the configuration no longer selects is never passed here: its rows and saved keys stay as they
    are, so the sync that selects it again marks deleted what was removed in the meantime.

    Args:
        project_id: the project id
        state: the sync state, updated in place
        counts: rows deleted per table, updated in place
    """
    _delete(PROJECT_TABLE, {"id": project_id}, counts)
    for key in known_keys(state, PROJECT_CRON_JOB_TABLE, project_id):
        _delete_cron(project_id, key, counts)
    for name in known_keys(state, PROJECT_DOMAIN_TABLE, project_id):
        _delete(PROJECT_DOMAIN_TABLE, {"project_id": project_id, "name": name}, counts)
    forget_scope(state, PROJECT_CRON_JOB_TABLE, project_id)
    forget_scope(state, PROJECT_DOMAIN_TABLE, project_id)
    known = known_keys(state, PROJECT_TABLE)
    if project_id in known:
        known.remove(project_id)


def _saved_progress(state: dict, table: str, list_filter: str) -> dict:
    """
    Read the page position of an interrupted list read, if it was made under the same configuration.

    Args:
        state: the sync state
        table: the list's destination table
        list_filter: what the list read selects, so a read made under other settings is not continued

    Returns:
        The saved progress, or an empty dictionary
    """
    progress = state[LIST_PROGRESS_STATE].get(table)
    if not isinstance(progress, dict) or progress.get("filter") != list_filter:
        return {}
    if progress.get("cursor") is None or not isinstance(progress.get("listed"), list):
        return {}
    return progress


def _fetch_page(fetch_page, cursor, resumed: bool, label: str) -> tuple:
    """
    Fetch a page, and when a cursor saved by an earlier sync is refused, report that the read must restart.

    Args:
        fetch_page: a function that takes a cursor, or None for the first page
        cursor: the cursor to request
        resumed: whether the cursor was saved by an earlier sync
        label: what is being read, for the log

    Returns:
        (rows, next cursor, whether the saved cursor was refused)
    """
    try:
        rows, next_cursor = fetch_page(cursor)
    except vercel_client.VercelApiError as e:
        if not resumed or e.status_code not in __REFUSED_CURSOR_STATUSES:
            raise
        log.warning(f"{label}: the saved page position was refused ({e}); reading from the start")
        return [], None, True
    return rows, next_cursor, False


def _read_list(client, state, table, list_filter, fetch_page, id_of, handle_row, issues):
    """
    Read every page of a list, checkpointing the page position after each page.

    Args:
        client: the paced session
        state: the sync state, updated in place
        table: the list's destination table, which names its saved progress
        list_filter: what the read selects
        fetch_page: a function that takes a cursor and returns (rows, next), where next is the next cursor, None
            after the last page, or vercel_client.UNCLEAR_END
        id_of: a function that reads a raw record's id, raising RecordLayoutError when it has none
        handle_row: a function that takes one raw record and its id and writes whatever it selects
        issues: counts of values the sync could not use

    Returns:
        (ids of every record listed, whether this sync read the whole list from its first page)
    """
    progress = _saved_progress(state, table, list_filter)
    listed = list(progress.get("listed") or [])
    listed_set = set(listed)
    cursor = progress.get("cursor")
    resumed = cursor is not None
    # Only the cursor saved by an earlier sync may be refused and restart the list; a cursor this sync
    # received from the API is not, so a refusal of it fails the sync
    cursor_is_saved = resumed
    # A page repeats records already read (the last project of the page before, or the records of the edge's
    # millisecond), so a record this sync has handled is skipped. Kept for this run only: a list that resumes
    # writes the records its first page repeats again.
    handled = set()
    # Cursors this read has followed; one the API returns again fails the read instead of looping
    followed = set()
    while True:
        rows, next_cursor, refused = _fetch_page(fetch_page, cursor, cursor_is_saved, table)
        if refused:
            listed, listed_set, cursor, resumed, handled = [], set(), None, False, set()
            cursor_is_saved = False
            followed = set()
            continue
        cursor_is_saved = False
        for raw in rows:
            record_id = id_of(raw)
            if record_id in handled:
                continue
            handled.add(record_id)
            handle_row(raw, record_id)
            if record_id not in listed_set:
                listed.append(record_id)
                listed_set.add(record_id)
        if next_cursor is None:
            break
        if next_cursor is vercel_client.UNCLEAR_END:
            # The list may go on past this page, so this read marks nothing deleted; the next sync starts over
            issues.reads_ended_unconfirmed += 1
            state[LIST_PROGRESS_STATE].pop(table, None)
            return listed, False
        vercel_client.check_new_cursor(followed, next_cursor, table)
        cursor = next_cursor
        state[LIST_PROGRESS_STATE][table] = {
            "filter": list_filter,
            "cursor": cursor,
            # A copy: a checkpoint taken while this page's projects are read must not save ids beyond the cursor
            "listed": list(listed),
        }
        save_state(state, issues)
    state[LIST_PROGRESS_STATE].pop(table, None)
    return listed, not resumed


# What _read_project returns when a read failed in a way that proves nothing about the project
_UNCONFIRMED = object()


def _read_project(client, project_id: str, issues: RowIssues):
    """
    Read one project by its id.

    Args:
        client: the paced session
        project_id: the project id
        issues: counts of values and projects the sync could not use

    Returns:
        The project; None when the API answered 404; _UNCONFIRMED when the read failed any other way or returned
        another project, which is logged and counted
    """
    try:
        raw = vercel_client.fetch_project(client, project_id)
        # The endpoint also resolves a project name, so a different project's record says nothing about this one
        if project_id_of(raw) != project_id:
            raise RecordLayoutError(f"the read of {project_id} returned another project")
        return raw
    except vercel_client.VercelNotFoundError:
        return None
    except (vercel_client.VercelApiError, RecordLayoutError) as e:
        # Anything but the API's own 404 proves nothing, so the project is kept and reported
        log.warning(f"Project {project_id} could not be confirmed: {e}")
        issues.projects_unconfirmed += 1
        return _UNCONFIRMED


def sync_projects(client, settings: dict, state: dict, issues: RowIssues, counts: dict):
    """
    Write the projects the connection syncs with their cron jobs and domains, and mark deleted the ones the team
    no longer has.

    Without project_ids, the team's project list is read. After a complete list, each saved project the list
    left out is read on its own: one that answers is written, one that answers 404 is marked deleted, and one
    whose read fails any other way is kept and reported. Each next page of the project list starts with the
    last project of the page before it, so a project this sync has already handled is skipped.

    With project_ids, only the configured projects are read, each on its own (refer to
    _sync_selected_projects).

    Args:
        client: the paced session
        settings: the parsed configuration
        state: the sync state, checkpointed after every page of the list, or after every configured project
        issues: counts of values and projects the sync could not use
        counts: rows written and deleted per table, updated in place
    """
    known = known_keys(state, PROJECT_TABLE)

    def handle_project(raw, project_id):
        upsert_row(PROJECT_TABLE, build_project_row(raw, issues), counts)
        _remember(known, project_id)
        sync_cron_jobs(raw, project_id, state, issues, counts)
        sync_project_domains(client, project_id, state, issues, counts)

    if settings["project_ids"]:
        _sync_selected_projects(
            client, settings["project_ids"], state, handle_project, issues, counts
        )
        return

    listed, complete = _read_list(
        client,
        state,
        PROJECT_TABLE,
        "",
        lambda cursor: vercel_client.fetch_projects_page(client, cursor),
        project_id_of,
        handle_project,
        issues,
    )
    if not complete:
        return
    listed_ids = set(listed)
    # A project updated while the list was read can move onto a page already read, so the list alone does
    # not prove a project is gone; only the project's own 404 does
    for project_id in [project_id for project_id in known if project_id not in listed_ids]:
        raw = _read_project(client, project_id, issues)
        if raw is _UNCONFIRMED:
            continue
        if raw is None:
            forget_project(project_id, state, counts)
            continue
        handle_project(raw, project_id)


def _sync_selected_projects(
    client, selected: list, state: dict, handle_project, issues, counts: dict
):
    """
    Read each configured project on its own, which on a large team takes fewer requests than the project list.

    A configured project that answers 404 is reported and, if it was written before, marked deleted with its
    cron jobs and domains. Saved projects the configuration no longer selects keep their rows and saved keys.
    The state is checkpointed after each project.

    Args:
        client: the paced session
        selected: the configured project ids
        state: the sync state, checkpointed after every project
        handle_project: writes a project with its cron jobs and domains
        issues: counts of values and projects the sync could not use
        counts: rows written and deleted per table, updated in place
    """
    known = known_keys(state, PROJECT_TABLE)
    # A list read saved under the configuration without project_ids belongs to that configuration
    state[LIST_PROGRESS_STATE].pop(PROJECT_TABLE, None)
    for project_id in selected:
        raw = _read_project(client, project_id, issues)
        if raw is None:
            issues.projects_not_listed += 1
            if project_id in known:
                forget_project(project_id, state, counts)
        elif raw is not _UNCONFIRMED:
            handle_project(raw, project_id)
        save_state(state, issues)


def sync_domains(client, state: dict, issues: RowIssues, counts: dict):
    """
    Read the team's domain list, write every domain, and after a complete list mark deleted the ones it no longer
    holds.

    Args:
        client: the paced session
        state: the sync state, checkpointed after every page but the last
        issues: counts of values the sync could not use
        counts: rows written and deleted per table, updated in place
    """
    known = known_keys(state, DOMAIN_TABLE)

    def handle_domain(raw, domain_id):
        upsert_row(DOMAIN_TABLE, build_domain_row(raw, issues), counts)
        _remember(known, domain_id)

    listed, complete = _read_list(
        client,
        state,
        DOMAIN_TABLE,
        "",
        lambda cursor: vercel_client.fetch_domains_page(client, cursor),
        domain_id_of,
        handle_domain,
        issues,
    )
    if not complete:
        return
    for domain_id in [domain_id for domain_id in known if domain_id not in listed]:
        _delete(DOMAIN_TABLE, {"id": domain_id}, counts)
        known.remove(domain_id)
