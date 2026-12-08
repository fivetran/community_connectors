"""Sync state for the Neon Platform connector: the state keys, and the one place a checkpoint is written.

The state holds one dictionary per key. Every checkpoint writes the whole state, so no checkpoint can drop a key.
"""

# For enabling Logs in your connector code
from fivetran_connector_sdk import Logging as log

# For supporting Data operations like upsert(), update(), delete() and checkpoint()
from fivetran_connector_sdk import Operations as op

# Counts of values and projects a sync could not use
from transforms import RowIssues

# State keys. Each holds a dictionary, and every checkpoint writes the whole state.
PROJECTS_STATE = "projects"
BRANCHES_STATE = "branches"
ENDPOINTS_STATE = "endpoints"
OPERATIONS_STATE = "operations"
CONSUMPTION_STATE = "consumption"
# The page position of a project list or branch list that a sync was interrupted in
LIST_PROGRESS_STATE = "list_progress"
__STATE_KEYS = (
    PROJECTS_STATE,
    BRANCHES_STATE,
    ENDPOINTS_STATE,
    OPERATIONS_STATE,
    CONSUMPTION_STATE,
    LIST_PROGRESS_STATE,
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


def saved_map(section: dict, key: str) -> dict:
    """
    Read one dictionary saved under a state section.

    Args:
        section: a state section, such as the saved branches by project
        key: the entry to read, such as a project id

    Returns:
        The saved dictionary, or an empty one when nothing is saved under the key
    """
    value = section.get(key)
    return value if isinstance(value, dict) else {}


def branch_list_progress(state: dict) -> dict:
    """
    Read the saved page positions of interrupted branch lists, by project id.

    Args:
        state: the sync state

    Returns:
        The dictionary held in the state, created when it is missing, so a change to it is a change to the state
    """
    section = state[LIST_PROGRESS_STATE]
    if not isinstance(section.get(BRANCHES_STATE), dict):
        section[BRANCHES_STATE] = {}
    return section[BRANCHES_STATE]


def report_issues(issues: RowIssues):
    """
    Report what the sync could not use since the last checkpoint, in the connector log and on the Fivetran
    dashboard, then reset the counts.

    Args:
        issues: counts of values and projects the sync could not use
    """
    if issues.unusable_values:
        message = f"Wrote null for {issues.unusable_values} value(s) the API sent in an unexpected type or out of range."
        log.warning(message)
        op.warning(message)
    if issues.projects_not_found:
        message = (
            f"Skipped {issues.projects_not_found} project(s) the API listed and then reported as not found. "
            "The next sync reads the project list again."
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
