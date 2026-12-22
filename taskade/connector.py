"""Taskade connector for the Fivetran Connector SDK.
This connector syncs workspaces, folders, projects and tasks from the Taskade REST API v1
(https://www.taskade.com/api/documentation/v1) into your destination.
See the Technical Reference documentation (https://fivetran.com/docs/connector-sdk/technical-reference)
and the Best Practices documentation (https://fivetran.com/docs/connector-sdk/best-practices) for details.
"""

# For reading configuration from a JSON file
import json

# For pausing between retries of rate-limited or failed requests
import time

# Import required classes from fivetran_connector_sdk
from fivetran_connector_sdk import Connector

# For enabling Logs in your connector code
from fivetran_connector_sdk import Logging as log

# For supporting Data operations like upsert(), update(), delete() and checkpoint()
from fivetran_connector_sdk import Operations as op

# For reading the items of a list one at a time from the response stream
import ijson

# For making HTTP requests to the Taskade API (pre-installed in the Connector SDK runtime)
import requests

# For the errors raised while a streamed response body is read (installed with requests)
import urllib3

# Constants for API configuration
__BASE_URL = "https://www.taskade.com/api/v1"  # Taskade REST API v1
__TASK_PAGE_SIZE = 1000  # Tasks per request, the maximum that the API allows
__REQUEST_TIMEOUT_SECONDS = 60  # Timeout for each API request in seconds

# Constants for retry behavior
__MAX_RETRIES = 5  # Attempts per request before the sync fails
__BACKOFF_BASE_SECONDS = 2  # First retry delay in seconds, doubled on every attempt
__BACKOFF_MAX_SECONDS = 60  # Upper bound for a calculated backoff delay in seconds
__RATE_LIMIT_STATUS_CODE = (
    429  # HTTP status code that Taskade returns when a client is rate limited
)
__SERVER_ERROR_MIN_STATUS = 500  # Minimum HTTP status code treated as a transient server error
__UNAUTHORIZED_STATUS_CODE = 401  # HTTP status code for a missing or invalid token
__SKIPPABLE_STATUS_CODES = (403, 404)  # A folder or project that the token can no longer read

# Table names
__WORKSPACE_TABLE = "workspace"
__FOLDER_TABLE = "folder"
__PROJECT_TABLE = "project"
__TASK_TABLE = "task"
__TABLES = (__WORKSPACE_TABLE, __FOLDER_TABLE, __PROJECT_TABLE, __TASK_TABLE)


def validate_configuration(configuration: dict):
    """
    Validate the configuration dictionary to ensure it contains all required parameters.
    This function is called at the start of the update method to ensure that the connector
    has all necessary configuration values.
    Args:
        configuration: a dictionary that holds the configuration settings for the connector.
    Raises:
        ValueError: if any required configuration parameter is missing or is a placeholder.
    """
    access_token = (configuration.get("access_token") or "").strip()
    if not access_token or access_token.startswith("<"):
        raise ValueError(
            "Missing required configuration value: access_token. Create a personal access token "
            "in Taskade under Settings > API."
        )


def schema(configuration: dict):
    """
    Define the schema function which lets you configure the schema your connector delivers.
    See the technical reference documentation for more details on the schema function:
    https://fivetran.com/docs/connector-sdk/technical-reference/connector-sdk-methods#schema
    Args:
        configuration: a dictionary that holds the configuration settings for the connector.
    """
    return [
        {
            "table": __WORKSPACE_TABLE,
            "primary_key": ["id"],
            "columns": {"id": "STRING", "name": "STRING"},
        },
        {
            "table": __FOLDER_TABLE,
            "primary_key": ["id"],
            "columns": {"id": "STRING", "workspace_id": "STRING", "name": "STRING"},
        },
        {
            "table": __PROJECT_TABLE,
            "primary_key": ["id"],
            "columns": {
                "id": "STRING",
                "folder_id": "STRING",
                "workspace_id": "STRING",
                "name": "STRING",
                "icon": "JSON",
                "completed": "BOOLEAN",
            },
        },
        {
            "table": __TASK_TABLE,
            "primary_key": ["project_id", "id"],
            "columns": {
                "project_id": "STRING",
                "id": "STRING",
                "parent_id": "STRING",
                "text": "STRING",
                "completed": "BOOLEAN",
            },
        },
    ]


def update(configuration: dict, state: dict):
    """
    Define the update function, which is a required function, and is called by Fivetran during each sync.
    See the technical reference documentation for more details on the update function
    https://fivetran.com/docs/connector-sdk/technical-reference/connector-sdk-methods#update
    Args:
        configuration: A dictionary containing connection details
        state: A dictionary containing state information from previous runs
        The state dictionary is empty for the first sync or for any full re-sync
    """
    log.warning("Example: SaaS & APIs : Taskade")

    # Validate the configuration to ensure it contains all required values.
    validate_configuration(configuration=configuration)

    session = build_session(configuration["access_token"].strip())

    # The Taskade list endpoints have no filter for changed records, so every sync re-imports all
    # rows. A deferred truncate soft-deletes the rows that this sync does not see again, such as a
    # deleted task, but only after update() returns successfully.
    for table in __TABLES:
        op.truncate(table, deferred=True)

    workspace_ids = sync_list(session, "/workspaces", __WORKSPACE_TABLE, build_workspace_row)
    for workspace_id in workspace_ids:
        sync_folders(session, workspace_id, state)

    # Save the progress by checkpointing the state. This is important for ensuring that the sync process can resume
    # from the correct position in case of next sync or interruptions.
    # You should checkpoint even if you are not using incremental sync, as it tells Fivetran it is safe to write to destination.
    # For large datasets, checkpoint regularly (e.g., every N records) not only at the end.
    # Learn more about how and where to checkpoint by reading our best practices documentation
    # (https://fivetran.com/docs/connector-sdk/best-practices#optimizingperformancewhenhandlinglargedatasets).
    # The state stays empty, because each sync re-imports every row.
    op.checkpoint(state)
    log.info("Taskade sync complete")


def sync_folders(session: requests.Session, workspace_id: str, state: dict):
    """
    Upsert the folders of one workspace, then sync the projects of each folder.
    The list includes the home folder of the workspace, which has the workspace id.
    Args:
        session: The authenticated HTTP session.
        workspace_id: The id of the workspace.
        state: The state dictionary, passed to each checkpoint.
    """
    folder_ids = sync_list(
        session,
        f"/workspaces/{workspace_id}/folders",
        __FOLDER_TABLE,
        lambda folder: build_folder_row(folder, workspace_id),
        is_skippable=True,
    )
    for folder_id in folder_ids:
        sync_projects(session, workspace_id, folder_id, state)


def sync_projects(session: requests.Session, workspace_id: str, folder_id: str, state: dict):
    """
    Upsert the projects of one folder, then sync the tasks of each project.
    Args:
        session: The authenticated HTTP session.
        workspace_id: The id of the workspace that holds the folder.
        folder_id: The id of the folder.
        state: The state dictionary, passed to each checkpoint.
    """
    project_ids = sync_list(
        session,
        f"/folders/{folder_id}/projects",
        __PROJECT_TABLE,
        lambda project: build_project_row(project, folder_id, workspace_id),
        is_skippable=True,
    )
    for project_id in project_ids:
        sync_tasks(session, project_id, state)


def build_workspace_row(workspace: dict):
    """
    Map a workspace from the API to a row of the workspace table.
    Args:
        workspace: A workspace object from the API.
    Returns:
        A dictionary for the workspace table.
    """
    return {"id": workspace["id"], "name": workspace.get("name")}


def build_folder_row(folder: dict, workspace_id: str):
    """
    Map a folder from the API to a row of the folder table.
    Args:
        folder: A folder object from the API.
        workspace_id: The id of the workspace that holds the folder.
    Returns:
        A dictionary for the folder table.
    """
    return {"id": folder["id"], "workspace_id": workspace_id, "name": folder.get("name")}


def build_project_row(project: dict, folder_id: str, workspace_id: str):
    """
    Map a project from the API to a row of the project table.
    Args:
        project: A project object from the API.
        folder_id: The id of the folder that holds the project.
        workspace_id: The id of the workspace that holds the folder.
    Returns:
        A dictionary for the project table.
    """
    return {
        "id": project["id"],
        "folder_id": folder_id,
        "workspace_id": workspace_id,
        "name": project.get("name"),
        "icon": project.get("icon"),
        "completed": project.get("completed"),
    }


def sync_tasks(session: requests.Session, project_id: str, state: dict):
    """
    Upsert the tasks of one project, one page at a time.
    The API returns tasks in outline order. Each page holds up to __TASK_PAGE_SIZE tasks. While
    `hasMore` is true, the connector sends `nextCursor` as the `after` parameter to get the next page.
    Each page is written and checkpointed before the next page is requested, so memory use stays flat.
    Args:
        session: The authenticated HTTP session.
        project_id: The id of the project.
        state: The state dictionary, passed to each checkpoint.
    """
    params = {"limit": __TASK_PAGE_SIZE}
    while True:
        page = fetch_json(session, f"/projects/{project_id}/tasks", params, is_skippable=True)
        if page is None:
            return

        for task in page.get("items") or []:
            # The 'upsert' operation is used to insert or update data in the destination table.
            # The first argument is the name of the destination table.
            # The second argument is a dictionary containing the record to be upserted.
            op.upsert(table=__TASK_TABLE, data=build_task_row(task, project_id))

        # Save the progress by checkpointing the state. This is important for ensuring that the sync process can resume
        # from the correct position in case of next sync or interruptions.
        # You should checkpoint even if you are not using incremental sync, as it tells Fivetran it is safe to write to destination.
        # For large datasets, checkpoint regularly (e.g., every N records) not only at the end.
        # Learn more about how and where to checkpoint by reading our best practices documentation
        # (https://fivetran.com/docs/connector-sdk/best-practices#optimizingperformancewhenhandlinglargedatasets).
        # This checkpoint runs after each page of tasks.
        op.checkpoint(state)

        if page.get("hasMore") is not True:
            return
        next_cursor = page.get("nextCursor")
        if not next_cursor:
            # A missing cursor while more tasks exist would end the sync early, and the deferred
            # truncate would then soft-delete the tasks on the pages that were not read.
            raise RuntimeError(
                f"Taskade answered hasMore without a nextCursor for project {project_id}"
            )
        params = {"limit": __TASK_PAGE_SIZE, "after": next_cursor}


def build_task_row(task: dict, project_id: str):
    """
    Map a task from the API to a row of the task table.
    Args:
        task: A task object from the API.
        project_id: The id of the project that holds the task.
    Returns:
        A dictionary for the task table. parent_id links a subtask to its parent task.
    """
    return {
        "project_id": project_id,
        "id": task["id"],
        "parent_id": task.get("parentId"),
        "text": task.get("text"),
        "completed": task.get("completed", False),
    }


def build_session(access_token: str):
    """
    Create an HTTP session that sends the personal access token as a bearer token.
    Args:
        access_token: The Taskade personal access token from the configuration.
    Returns:
        A requests.Session with the authorization header set.
    """
    session = requests.Session()
    session.headers.update(
        {"Authorization": f"Bearer {access_token}", "Accept": "application/json"}
    )
    return session


def sync_list(
    session: requests.Session, path: str, table: str, build_row, is_skippable: bool = False
):
    """
    Upsert the items of a list endpoint that has no pagination, one item at a time.
    The body is parsed as it arrives, and only the ids stay in memory. The caller syncs the children
    after the whole list is read, so the response does not stay open during other requests.
    A read that fails part way is retried from the first item. Upserts make it safe to write the
    same rows twice.
    Args:
        session: The authenticated HTTP session.
        path: The endpoint path, relative to the API base URL.
        table: The name of the destination table.
        build_row: A function that maps an item from the API to a row of the table.
        is_skippable: True when a 403 or 404 response skips this parent instead of failing the sync.
    Returns:
        The ids of the items, or an empty list for a skipped parent.
    Raises:
        RuntimeError: if the list cannot be read after every retry.
    """
    last_error = None
    for attempt in range(1, __MAX_RETRIES + 1):
        ids = []
        try:
            for item in stream_items(session, path, is_skippable):
                # The 'upsert' operation is used to insert or update data in the destination table.
                # The first argument is the name of the destination table.
                # The second argument is a dictionary containing the record to be upserted.
                op.upsert(table=table, data=build_row(item))
                ids.append(item["id"])
            return ids
        except (
            requests.RequestException,
            urllib3.exceptions.HTTPError,
            ijson.IncompleteJSONError,
        ) as error:
            last_error = error
            wait_before_retry(attempt, f"Reading {path} stopped after {len(ids)} items: {error}")
    raise RuntimeError(f"Giving up on {path} after {__MAX_RETRIES} attempts: {last_error}")


def stream_items(session: requests.Session, path: str, is_skippable: bool):
    """
    GET a list endpoint and yield its `items` one at a time from the response stream.
    Args:
        session: The authenticated HTTP session.
        path: The endpoint path, relative to the API base URL.
        is_skippable: True when a 403 or 404 response skips this parent instead of failing the sync.
    Returns:
        A generator of the items, empty for a skipped parent.
    """
    response = send_request(session, path, None, is_skippable=is_skippable, stream=True)
    if response is None:
        return
    with response:
        # Let urllib3 decompress the body while it is read.
        response.raw.decode_content = True
        yield from ijson.items(response.raw, "items.item", use_float=True)


def fetch_json(
    session: requests.Session, path: str, params: dict = None, is_skippable: bool = False
):
    """
    GET a JSON resource from the Taskade API and decode the whole body.
    Args:
        session: The authenticated HTTP session.
        path: The endpoint path, relative to the API base URL.
        params: Optional query parameters.
        is_skippable: True when a 403 or 404 response skips this parent instead of failing the sync.
    Returns:
        The decoded JSON response body, or None for a skipped parent.
    """
    response = send_request(session, path, params, is_skippable=is_skippable)
    if response is None:
        return None
    return response.json()


def send_request(
    session: requests.Session,
    path: str,
    params: dict = None,
    is_skippable: bool = False,
    stream: bool = False,
):
    """
    Send a GET request to the Taskade API with retries and exponential backoff.
    Rate limits (429), server errors (5xx), timeouts and connection errors are retried.
    A 401 response fails the sync at once. Other 4xx responses fail the sync, except a 403 or 404
    on a skippable path, which is logged and skipped.
    Args:
        session: The authenticated HTTP session.
        path: The endpoint path, relative to the API base URL.
        params: Optional query parameters.
        is_skippable: True when a 403 or 404 response skips this parent instead of failing the sync.
        stream: True to leave the body unread, so the caller can read it in pieces.
    Returns:
        The successful response, or None for a skipped parent.
    Raises:
        RuntimeError: on a permanent client error or when every retry attempt has failed.
    """
    url = f"{__BASE_URL}{path}"
    last_error = None
    for attempt in range(1, __MAX_RETRIES + 1):
        try:
            response = session.get(
                url, params=params, timeout=__REQUEST_TIMEOUT_SECONDS, stream=stream
            )
        except (requests.ConnectionError, requests.Timeout) as error:
            last_error = error
            wait_before_retry(attempt, f"Network error on {path}: {error}")
            continue

        if response.ok:
            return response

        if response.status_code == __RATE_LIMIT_STATUS_CODE or (
            response.status_code >= __SERVER_ERROR_MIN_STATUS
        ):
            response.close()
            last_error = requests.HTTPError(f"HTTP {response.status_code} for {path}")
            wait_before_retry(
                attempt, f"HTTP {response.status_code} on {path}", get_retry_after(response)
            )
            continue

        if is_skippable and response.status_code in __SKIPPABLE_STATUS_CODES:
            response.close()
            log.warning(f"Skipping {path}: the API answered HTTP {response.status_code}")
            return None

        raise_permanent_error(response, path)

    raise RuntimeError(f"Giving up on {path} after {__MAX_RETRIES} attempts: {last_error}")


def get_retry_after(response: requests.Response):
    """
    Read the wait time in whole seconds from a rate-limited response.
    Taskade sends RateLimit-Reset on each rate-limited response. Retry-After is also honored.
    Args:
        response: The HTTP response.
    Returns:
        The number of seconds to wait, or None when no header holds a whole number.
    """
    for header in ("Retry-After", "RateLimit-Reset"):
        value = (response.headers.get(header) or "").strip()
        if value.isdigit():
            return int(value)
    return None


def wait_before_retry(attempt: int, reason: str, retry_after_seconds: int = None):
    """
    Sleep before the next retry, for the time that the API asks for or with exponential backoff.
    Args:
        attempt: The 1-based attempt number that just failed.
        reason: Description of the failure for the log.
        retry_after_seconds: Optional wait time from the response headers.
    """
    if attempt >= __MAX_RETRIES:
        return
    # A wait time sent by the server is a minimum, so it is used in full. The cap applies only
    # to the calculated exponential backoff.
    delay_seconds = min(__BACKOFF_BASE_SECONDS * (2 ** (attempt - 1)), __BACKOFF_MAX_SECONDS)
    if retry_after_seconds is not None:
        delay_seconds = retry_after_seconds
    log.warning(f"{reason}. Retrying in {delay_seconds}s (attempt {attempt}/{__MAX_RETRIES})")
    time.sleep(delay_seconds)


def raise_permanent_error(response: requests.Response, path: str):
    """
    Fail fast on a client error that a retry cannot fix.
    Args:
        response: The HTTP response with a 4xx status code.
        path: The endpoint path, for the error message.
    Raises:
        RuntimeError: always.
    """
    if response.status_code == __UNAUTHORIZED_STATUS_CODE:
        raise RuntimeError(
            "Taskade rejected the access token (HTTP 401). Check the 'access_token' configuration "
            "value. Tokens are managed in Taskade under Settings > API."
        )
    try:
        message = response.json().get("message")
    except ValueError:
        message = response.text[:200]
    raise RuntimeError(f"Taskade returned HTTP {response.status_code} for {path}: {message}")


# Create the connector object using the schema and update functions
connector = Connector(update=update, schema=schema)

# Check if the script is being run as the main module.
# This is Python's standard entry method allowing your script to be run directly from the command line or IDE 'run' button.
#
# IMPORTANT: The recommended way to test your connector is using the Fivetran debug command:
#   fivetran debug
#
# This local testing block is provided as a convenience for quick debugging during development,
# such as using IDE debug tools (breakpoints, step-through debugging, etc.).
# Note: This method is not called by Fivetran when executing your connector in production.
# Always test using 'fivetran debug' prior to finalizing and deploying your connector.
if __name__ == "__main__":
    # Open the configuration.json file and load its contents
    with open("configuration.json", "r") as f:
        configuration = json.load(f)

    # Test the connector locally
    connector.debug(configuration=configuration)
