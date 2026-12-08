"""Sync state for the Vercel Platform connector: the state keys, and the one place a checkpoint is written.

The state holds one dictionary per key. Every checkpoint writes the whole state, so no checkpoint can drop a key.

KNOWN_STATE holds the keys of every row a delete-tracked table has written and not yet marked deleted. A key is
added the moment its row is upserted, before the next checkpoint, so a sync that fails partway still remembers
every row it wrote. A key leaves only when its row is marked deleted: after a complete list, or once a project's own
read answers 404.
"""

# For enabling Logs in your connector code
from fivetran_connector_sdk import Logging as log

# For supporting Data operations like upsert(), update(), delete() and checkpoint()
from fivetran_connector_sdk import Operations as op

# Counts of values and projects a sync could not use
from transforms import RowIssues

# State keys. Each holds a dictionary, and every checkpoint writes the whole state.
KNOWN_STATE = "known"
LIST_PROGRESS_STATE = "list_progress"
DEPLOYMENTS_STATE = "deployments"
EVENTS_STATE = "events"
BILLING_STATE = "billing"
__STATE_KEYS = (
    KNOWN_STATE,
    LIST_PROGRESS_STATE,
    DEPLOYMENTS_STATE,
    EVENTS_STATE,
    BILLING_STATE,
)


def prepare_state(state: dict):
    """
    Make sure every state key holds a dictionary, in place. The state is empty on the first sync.

    Args:
        state: the state from the previous sync
    """
    for key in __STATE_KEYS:
        if not isinstance(state.get(key), dict):
            state[key] = {}


def known_keys(state: dict, table: str, scope=None) -> list:
    """
    Read the saved keys of one delete-tracked table, or of one project's rows in it.

    Args:
        state: the sync state
        table: the destination table
        scope: a project id for a table tracked per project, or None for a table tracked as a whole

    Returns:
        The list held in the state, created when it is missing, so adding to it changes the state
    """
    section = state[KNOWN_STATE]
    if scope is None:
        if not isinstance(section.get(table), list):
            section[table] = []
        return section[table]
    if not isinstance(section.get(table), dict):
        section[table] = {}
    by_scope = section[table]
    if not isinstance(by_scope.get(scope), list):
        by_scope[scope] = []
    return by_scope[scope]


def forget_scope(state: dict, table: str, scope: str):
    """
    Drop the saved keys of one project's rows in a table tracked per project.

    Args:
        state: the sync state
        table: the destination table
        scope: the project id
    """
    section = state[KNOWN_STATE].get(table)
    if isinstance(section, dict):
        section.pop(scope, None)


def upsert_row(table: str, row: dict, counts: dict):
    """
    Upsert one row and count it.

    Args:
        table: the destination table
        row: the row
        counts: rows written per table, updated in place
    """
    # The 'upsert' operation is used to insert or update data in the destination table.
    # The first argument is the name of the destination table.
    # The second argument is a dictionary containing the record to be upserted.
    op.upsert(table=table, data=row)
    counts[table] = counts.get(table, 0) + 1


def report_issues(issues: RowIssues):
    """
    Report what the sync could not use since the last checkpoint, in the connector log and on the Fivetran
    dashboard, then reset the counts.

    Args:
        issues: counts of values and projects the sync could not use
    """
    if issues.unusable_values:
        message = (
            f"Wrote null for {issues.unusable_values} value(s) the API sent in an unexpected type or out of "
            "range, or creation time(s) it left out or sent as zero."
        )
        log.warning(message)
        op.warning(message)
    if issues.projects_not_found:
        message = (
            f"Skipped the domains of {issues.projects_not_found} project(s) the API returned and then reported "
            "as not found. The next sync reads each of them again."
        )
        log.warning(message)
        op.warning(message)
    if issues.cron_definitions_skipped:
        message = (
            f"Skipped {issues.cron_definitions_skipped} cron definition(s) without a path or schedule, or cron "
            "values that are not an object or list. A saved cron job they could match was not marked deleted on "
            "this sync."
        )
        log.warning(message)
        op.warning(message)
    if issues.projects_not_listed:
        message = (
            f"{issues.projects_not_listed} configured project ID(s) answered HTTP 404: the team no longer has "
            "the project, or the ID is wrong (IDs are case-sensitive). Their events are still read."
        )
        log.warning(message)
        op.warning(message)
    if issues.projects_unconfirmed:
        message = (
            f"{issues.projects_unconfirmed} project(s) could not be confirmed with their own read, so they were "
            "neither written nor marked deleted. The next sync tries again."
        )
        log.warning(message)
        op.warning(message)
    if issues.deployment_projects_not_found:
        message = (
            f"Deployments of {issues.deployment_projects_not_found} configured project(s) were not found "
            "(HTTP 404): the team no longer has the project, or the ID is wrong. Their events are still read."
        )
        log.warning(message)
        op.warning(message)
    if issues.reads_ended_unconfirmed:
        message = (
            f"{issues.reads_ended_unconfirmed} list read(s) ended on a short page whose next cursor named the "
            "page's own position (the connector log names each one). Their rows were written and nothing was "
            "marked deleted from them. The next sync reads each list again from its first page. A deployment "
            "window ends as it does after a 404: when no newest creation time was saved for it, deployments it had "
            "not reached may not be read (refer to the README's Pagination section)."
        )
        log.warning(message)
        op.warning(message)
    if issues.charges_repeated:
        message = (
            f"{issues.charges_repeated} billing charge(s) arrived twice in one day with the same key and "
            "different values. The row read last was kept, so the day's cost in billing_charge may be low."
        )
        log.warning(message)
        op.warning(message)
    issues.clear()


def save_state(state: dict, issues: RowIssues):
    """
    Report the issues of the rows this checkpoint commits, then checkpoint the whole state.

    Args:
        state: the sync state, which always holds every state key
        issues: counts of values and projects the sync could not use
    """
    # Warnings are sent with the checkpoint that commits their rows, so a later failure cannot lose them
    report_issues(issues)

    # Save the progress by checkpointing the state. This is important for ensuring that the sync process can resume
    # from the correct position in case of next sync or interruptions.
    # You should checkpoint even if you are not using incremental sync, as it tells Fivetran it is safe to write to destination.
    # For large datasets, checkpoint regularly (e.g., every N records) not only at the end.
    # Learn more about how and where to checkpoint by reading our best practices documentation
    # (https://fivetran.com/docs/connector-sdk/best-practices#optimizingperformancewhenhandlinglargedatasets).
    op.checkpoint(state=state)
