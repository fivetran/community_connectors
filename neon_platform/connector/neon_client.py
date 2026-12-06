"""HTTP client for the Neon management API (https://console.neon.tech/api/v2).

Every list endpoint pages differently, so each has its own function that returns one page and the cursor for the
next, or None when the list is complete:

- Projects and operations always return pagination.cursor, even on the last page. The list ends with a page
  shorter than the requested limit.
- Branches return pagination.next after a full page. The list ends with a page that carries no next, which is
  empty when the page before it was exactly full.
- Endpoints are returned in one response.
- Consumption history ends with a page that has no rows or no cursor.

A response the client cannot classify raises NeonApiError. No function returns an empty list for a failed or
malformed response, because the connector marks rows deleted when a complete list no longer holds them.
"""

# For pacing requests and waiting between retries
import time

# For the type hints of the page reader that continues from a saved cursor
from typing import Callable, Optional

# For encoding ids into the URL path
from urllib.parse import quote

# For making HTTP requests to external APIs
import requests

# For enabling Logs in your connector code
from fivetran_connector_sdk import Logging as log

__BASE_URL = "https://console.neon.tech/api/v2"
__API_TIMEOUT_SECONDS = 60
__USER_AGENT = "Fivetran-Neon-Platform-Connector/1.0"

__MAX_RETRIES = 4
__BASE_DELAY_SECONDS = 2
__MAX_RETRY_AFTER_SECONDS = 120
# The least wait after an HTTP 429 that carries no Retry-After header. Neon counts its limits per minute, so
# three waits of this length outlast the minute the limit was reached in.
__RATE_LIMIT_STATUS = 429
__RATE_LIMIT_MIN_DELAY_SECONDS = 30
__RETRYABLE_STATUS_CODES = [__RATE_LIMIT_STATUS, 500, 502, 503, 504]
# Request errors worth another attempt: no connection, no answer in time, or a connection dropped while the
# body was being read
__RETRYABLE_REQUEST_ERRORS = (
    requests.exceptions.ConnectionError,
    requests.exceptions.Timeout,
    requests.exceptions.ChunkedEncodingError,
    requests.exceptions.ContentDecodingError,
)

# The least time between two requests. Neon allows 700 requests per minute in general and about 50 per minute
# per account on the consumption history endpoints.
__REQUEST_DELAY_SECONDS = 0.1
__CONSUMPTION_REQUEST_DELAY_SECONDS = 1.25

# Page sizes: the largest the API allows for projects, operations and consumption, and a bounded page for branches
__PROJECT_PAGE_SIZE = 400
__BRANCH_PAGE_SIZE = 1000
# The statuses that mean the API refused a request as sent, which for a saved cursor means the cursor
__REFUSED_CURSOR_STATUSES = (400, 404, 410, 422)
__OPERATION_PAGE_SIZE = 1000
__CONSUMPTION_PAGE_SIZES = {"projects": 100, "branches": 1000}

# The consumption endpoints accept at most this many project ids in one request
MAX_PROJECT_IDS_PER_REQUEST = 100

# How the API answers a consumption request from an organization whose plan does not include the endpoint. Its
# error code is empty, so the plan refusal is recognized by the status and the start of the message. The
# project-level and the branch-level endpoint word it differently.
__PLAN_REFUSAL_STATUS = 403
__PLAN_REFUSAL_MESSAGES = (
    "this endpoint is not available",
    "this endpoint requires a v3 paid plan",
)

# The longest piece of an API error message copied into the connector's own error
__MAX_ERROR_MESSAGE_LENGTH = 160

__TIME_FORMAT = "%Y-%m-%dT%H:%M:%SZ"

# No id is left unencoded in a URL path
__PATH_SAFE_CHARACTERS = ""


class NeonApiError(RuntimeError):
    """The API returned something the connector cannot use, so the sync fails instead of losing data."""

    # The HTTP status the API answered with, or None when the failure was not an HTTP status
    status_code = None


class NeonNotFoundError(NeonApiError):
    """The API answered HTTP 404 with its error object: the project or operation in the path does not exist."""


class ConsumptionUnavailableError(NeonApiError):
    """The organization's plan does not include the consumption history endpoint that was called."""


def create_session(api_key: str):
    """
    Create the requests session every call of a sync shares.

    Args:
        api_key: a Neon API key, sent as a Bearer token

    Returns:
        requests.Session with the authorization, Accept and User-Agent headers set
    """
    session = requests.Session()
    session.headers.update(
        {
            "Authorization": f"Bearer {api_key}",
            "Accept": "application/json",
            "User-Agent": __USER_AGENT,
        }
    )
    return session


class NeonClient:
    """A requests session plus the pacing state shared by every request of one sync."""

    def __init__(self, api_key: str):
        """
        Open the session.

        Args:
            api_key: a Neon API key
        """
        self.request_count = 0
        self.last_request_at = None
        self.session = create_session(api_key)

    def close(self):
        """Close the session."""
        self.session.close()


def parse_retry_after(value):
    """
    Read a Retry-After header given in seconds.

    Args:
        value: the header value, or None

    Returns:
        The number of seconds when the value is a whole number of seconds, otherwise None (an HTTP date or any
        other form falls back to the caller's backoff)
    """
    if value is None:
        return None
    text = str(value).strip(" \t")
    if not text.isascii() or not text.isdigit():
        return None
    # Any value this long is past the cap, and int() refuses very long digit strings
    return int(text) if len(text) <= 18 else 10**18


def retry_delay(response, attempt: int) -> int:
    """
    Choose the wait before a retry: exponential backoff, or the Retry-After header when it asks for longer.
    An HTTP 429 without the header waits at least 30 seconds.

    Args:
        response: the response being retried
        attempt: zero-based attempt number

    Returns:
        Seconds to wait, capped so a large header cannot stall the sync
    """
    backoff = __BASE_DELAY_SECONDS * (2**attempt)
    headers = getattr(response, "headers", None) or {}
    retry_after = parse_retry_after(headers.get("Retry-After"))
    if retry_after is None:
        if getattr(response, "status_code", None) == __RATE_LIMIT_STATUS:
            return max(backoff, __RATE_LIMIT_MIN_DELAY_SECONDS)
        return backoff
    return min(max(retry_after, backoff), __MAX_RETRY_AFTER_SECONDS)


def wait_for_turn(client: NeonClient, delay_seconds: float):
    """
    Sleep until the delay has passed since the previous request.

    Args:
        client: the client whose last request time to read and update
        delay_seconds: the least time between the previous request and this one
    """
    if client.last_request_at is not None:
        remaining = delay_seconds - (time.monotonic() - client.last_request_at)
        if remaining > 0:
            time.sleep(remaining)
    client.last_request_at = time.monotonic()


def error_body(response):
    """
    Read an API error body.

    Args:
        response: the error response

    Returns:
        The decoded body when it is the API's error object, which has a text code (often empty) and a text
        message. None when the body is anything else, such as an HTML page or another service's JSON.
    """
    try:
        body = response.json()
    except ValueError:
        return None
    if not isinstance(body, dict) or not isinstance(body.get("code"), str):
        return None
    return body if isinstance(body.get("message"), str) else None


def error_message(body) -> str:
    """
    Read the message of an API error body.

    Args:
        body: the result of error_body()

    Returns:
        The start of the API's message, or an empty string when the body is not the API's error object
    """
    return "" if body is None else body["message"].strip()[:__MAX_ERROR_MESSAGE_LENGTH]


def get_json_with_retry(
    client: NeonClient, path: str, params: dict, label: str, delay_seconds=None
) -> dict:
    """
    GET an API path with pacing and exponential backoff, and decode the JSON object in the body.

    Args:
        client: the paced session
        path: the path under the API base URL
        params: query parameters
        label: what is being fetched, for log and error messages
        delay_seconds: the least time since the previous request; the general API delay when None

    Returns:
        The decoded JSON object

    Raises:
        NeonNotFoundError: on an HTTP 404 that carries the API's error object
        ConsumptionUnavailableError: when the organization's plan does not include the endpoint
        NeonApiError: if every attempt fails, the status is not 200, or the body is not a JSON object
    """
    if delay_seconds is None:
        delay_seconds = __REQUEST_DELAY_SECONDS
    for attempt in range(__MAX_RETRIES):
        is_last_attempt = attempt == __MAX_RETRIES - 1
        wait_for_turn(client, delay_seconds)
        client.request_count += 1
        try:
            response = client.session.get(
                f"{__BASE_URL}{path}",
                params=params,
                timeout=__API_TIMEOUT_SECONDS,
                allow_redirects=False,
            )
        except __RETRYABLE_REQUEST_ERRORS as e:
            if is_last_attempt:
                raise NeonApiError(
                    f"{label}: {type(e).__name__} after {__MAX_RETRIES} attempts"
                ) from e
            wait_seconds = __BASE_DELAY_SECONDS * (2**attempt)
            log.warning(f"{label}: {type(e).__name__}, retrying in {wait_seconds}s")
            time.sleep(wait_seconds)
            continue
        except requests.exceptions.RequestException as e:
            raise NeonApiError(f"{label}: request failed ({type(e).__name__})") from e

        status_code = response.status_code
        if status_code in __RETRYABLE_STATUS_CODES and not is_last_attempt:
            wait_seconds = retry_delay(response, attempt)
            log.warning(f"{label}: HTTP {status_code}, retrying in {wait_seconds}s")
            time.sleep(wait_seconds)
            continue
        if status_code != 200:
            raise classify_error(response, label, attempt + 1)
        try:
            body = response.json()
        except ValueError as e:
            raise NeonApiError(f"{label}: the response body is not JSON") from e
        if not isinstance(body, dict):
            raise NeonApiError(f"{label}: the response is not a JSON object")
        return body

    raise NeonApiError(f"{label}: no response after {__MAX_RETRIES} attempts")


def classify_error(response, label: str, attempts: int) -> NeonApiError:
    """
    Build the error for a response whose status is not 200.

    Args:
        response: the response
        label: what was being fetched
        attempts: how many attempts were made

    Returns:
        NeonNotFoundError for a 404 that carries the API's error object, ConsumptionUnavailableError for the API's
        plan refusal, otherwise NeonApiError with the status and the API's message. A 404 with any other body
        did not come from the API and proves nothing about the record, so it is a plain NeonApiError.
    """
    status_code = response.status_code
    body = error_body(response)
    message = error_message(body)
    detail = f"{label}: HTTP {status_code} after {attempts} attempt(s)"
    if message:
        detail = f"{detail}: {message}"
    if status_code == 404 and body is not None:
        error = NeonNotFoundError(detail)
    elif status_code == __PLAN_REFUSAL_STATUS and message.casefold().startswith(
        __PLAN_REFUSAL_MESSAGES
    ):
        error = ConsumptionUnavailableError(detail)
    else:
        error = NeonApiError(detail)
    error.status_code = status_code
    return error


def rows_from_body(body: dict, key: str, label: str) -> list:
    """
    Read the list of records a response holds under one key.

    Args:
        body: the decoded response
        key: the field that holds the list, such as "projects"
        label: what was fetched, for error messages

    Returns:
        The records

    Raises:
        NeonApiError: if the field is missing, is not a list, or holds something that is not a record
    """
    rows = body.get(key)
    if not isinstance(rows, list):
        raise NeonApiError(f"{label}: the response has no {key} list")
    if not all(isinstance(row, dict) for row in rows):
        raise NeonApiError(f"{label}: the {key} list holds a value that is not a record")
    return rows


def _pagination_value(body: dict, key: str, label: str):
    """
    Read one value of a response's pagination object.

    A pagination object or a cursor of the wrong type is refused. Reading it as "no further page" would end the
    list early, and the caller would then treat the rows it never saw as gone.

    Args:
        body: the decoded response
        key: "cursor" or "next"
        label: what was fetched, for error messages

    Returns:
        The value when it is a non-empty string, or None when the response carries none

    Raises:
        NeonApiError: if pagination is present and not an object, or the value is present and not a string
    """
    pagination = body.get("pagination")
    if pagination is None:
        return None
    if not isinstance(pagination, dict):
        raise NeonApiError(f"{label}: the response's pagination is not an object")
    value = pagination.get(key)
    if value is None:
        return None
    if not isinstance(value, str):
        raise NeonApiError(f"{label}: the response's pagination {key} is not a string")
    return value or None


def next_cursor_after(cursor, next_cursor, label: str):
    """
    Check that a list is moving forward before the next page is requested.

    Args:
        cursor: the cursor the page just read was requested with, or None for the first page
        next_cursor: the cursor for the next page, or None when the list is complete
        label: what is being fetched, for the error message

    Returns:
        next_cursor

    Raises:
        NeonApiError: if the API returned the cursor it was just given, which would repeat the page forever
    """
    if next_cursor is not None and next_cursor == cursor:
        raise NeonApiError(f"{label}: the API returned the same cursor twice")
    return next_cursor


def consumption_page_size(scope: str) -> int:
    """
    Tell how many entries a full page of a consumption endpoint holds.

    Args:
        scope: "projects" or "branches"

    Returns:
        The limit the endpoint is requested with
    """
    return __CONSUMPTION_PAGE_SIZES[scope]


def fetch_from_saved_cursor(
    fetch_page: Callable, saved_cursor: Optional[str], label: str
) -> tuple:
    """
    Fetch the page a list read was interrupted before, or the first page when the saved cursor is refused.

    A cursor saved by an earlier sync can be one the API no longer accepts. Failing on it would fail every
    later sync the same way, so the list is read again from its start instead. Only a status that means the
    request itself was refused does this. A rate limit, a server error or a timeout keeps the saved position
    and fails the sync, so the next sync tries the same page again.

    Args:
        fetch_page: a function that takes a cursor, or None for the first page, and returns one page
        saved_cursor: the cursor saved before the interruption, or None when there is none
        label: what is being fetched, for the log

    Returns:
        (the page, whether it was fetched with the saved cursor)

    Raises:
        NeonApiError: when the saved page failed for a reason other than a refused request, or the first page
            cannot be read either, which includes NeonNotFoundError when the thing the list belongs to is gone
    """
    if saved_cursor is None:
        return fetch_page(None), False
    try:
        return fetch_page(saved_cursor), True
    except NeonApiError as e:
        if e.status_code not in __REFUSED_CURSOR_STATUSES:
            raise
        log.warning(
            f"{label}: the saved page position could not be read ({e}); reading from the start"
        )
        return fetch_page(None), False


def _cursor_of_full_page(
    body: dict, rows: list, page_size: int, cursor, label: str, unlisted: int = 0
):
    """
    Find the next cursor of a list that always returns a cursor and ends with a short page.

    Args:
        body: the decoded response
        rows: the records on the page
        page_size: the limit the page was requested with
        cursor: the cursor the page was requested with
        label: what was fetched, for error messages
        unlisted: how many records the page counted toward its limit and named without returning them

    Returns:
        The cursor for the next page, or None when this page is the last

    Raises:
        NeonApiError: if a page full of records carries no cursor, so the rest of the list cannot be read
    """
    # Read before the short-page return, so a malformed pagination object is refused on every page
    next_cursor = _pagination_value(body, "cursor", label)
    if len(rows) + unlisted < page_size:
        return None
    if next_cursor is None:
        if unlisted:
            # The caller already treats a page that names unread records as an incomplete list
            return None
        raise NeonApiError(f"{label}: a full page came back without a cursor")
    return next_cursor_after(cursor, next_cursor, label)


def fetch_projects_page(client: NeonClient, org_id: str, cursor=None) -> tuple:
    """
    Fetch one page of an organization's projects.

    Args:
        client: the paced session
        org_id: the organization id
        cursor: the cursor of the previous page, or None for the first page

    Returns:
        (projects, next cursor or None, ids of the projects the API could not read in time). The API lists the
        ids it timed out on instead of failing, so a page with any of them is not a complete list. Those
        projects are missing from the page's records, so a page is the last only when its records and those ids
        together are fewer than the limit.
    """
    label = "projects"
    params = {"org_id": org_id, "limit": __PROJECT_PAGE_SIZE}
    if cursor is not None:
        params["cursor"] = cursor
    body = get_json_with_retry(client, "/projects", params, label)
    rows = rows_from_body(body, "projects", label)
    # Only a missing or null value means none. Any other value that is not a list is refused below, so a
    # malformed response is never read as a complete list.
    unavailable = body.get("unavailable_project_ids")
    if unavailable is None:
        unavailable = []
    if not isinstance(unavailable, list):
        raise NeonApiError(f"{label}: unavailable_project_ids is not a list")
    return (
        rows,
        _cursor_of_full_page(body, rows, __PROJECT_PAGE_SIZE, cursor, label, len(unavailable)),
        [str(project_id) for project_id in unavailable],
    )


def fetch_branches_page(client: NeonClient, project_id: str, cursor=None) -> tuple:
    """
    Fetch one page of a project's branches, oldest first, including deleted branches that can still be recovered.

    Args:
        client: the paced session
        project_id: the project id
        cursor: pagination.next of the previous page, or None for the first page

    Returns:
        (branches, next cursor or None)
    """
    label = f"branches of project {project_id}"
    # Oldest first keeps the order stable while branches are created during the read
    params = {
        "include_deleted": "true",
        "sort_by": "created_at",
        "sort_order": "asc",
        "limit": __BRANCH_PAGE_SIZE,
    }
    if cursor is not None:
        params["cursor"] = cursor
    path = f"/projects/{quote(project_id, safe=__PATH_SAFE_CHARACTERS)}/branches"
    body = get_json_with_retry(client, path, params, label)
    rows = rows_from_body(body, "branches", label)
    next_cursor = _pagination_value(body, "next", label)
    if next_cursor is None and len(rows) >= __BRANCH_PAGE_SIZE:
        # Every full page carries pagination.next, and the list ends with a page that carries none. A full
        # page without one would otherwise be read as the end of the list, and the branches after it as gone.
        raise NeonApiError(f"{label}: a full page came back without a next cursor")
    return rows, next_cursor_after(cursor, next_cursor, label)


def fetch_endpoints(client: NeonClient, project_id: str) -> list:
    """
    Fetch every compute endpoint of a project. The API returns them in one response.

    Args:
        client: the paced session
        project_id: the project id

    Returns:
        The endpoints
    """
    label = f"endpoints of project {project_id}"
    path = f"/projects/{quote(project_id, safe=__PATH_SAFE_CHARACTERS)}/endpoints"
    return rows_from_body(get_json_with_retry(client, path, {}, label), "endpoints", label)


def fetch_operations_page(client: NeonClient, project_id: str, cursor=None) -> tuple:
    """
    Fetch one page of a project's operations, newest first.

    Args:
        client: the paced session
        project_id: the project id
        cursor: the cursor of the previous page, or None for the newest page

    Returns:
        (operations, next cursor or None)
    """
    label = f"operations of project {project_id}"
    params = {"limit": __OPERATION_PAGE_SIZE}
    if cursor is not None:
        params["cursor"] = cursor
    path = f"/projects/{quote(project_id, safe=__PATH_SAFE_CHARACTERS)}/operations"
    body = get_json_with_retry(client, path, params, label)
    rows = rows_from_body(body, "operations", label)
    return rows, _cursor_of_full_page(body, rows, __OPERATION_PAGE_SIZE, cursor, label)


def fetch_operation(client: NeonClient, project_id: str, operation_id: str) -> dict:
    """
    Fetch one operation.

    Args:
        client: the paced session
        project_id: the project id
        operation_id: the operation id

    Returns:
        The operation

    Raises:
        NeonNotFoundError: if the API no longer holds the operation
        NeonApiError: if the response is not an operation
    """
    label = f"operation {operation_id} of project {project_id}"
    path = (
        f"/projects/{quote(project_id, safe=__PATH_SAFE_CHARACTERS)}"
        f"/operations/{quote(operation_id, safe=__PATH_SAFE_CHARACTERS)}"
    )
    operation = get_json_with_retry(client, path, {}, label).get("operation")
    if not isinstance(operation, dict):
        raise NeonApiError(f"{label}: the response has no operation")
    return operation


def fetch_consumption_page(
    client: NeonClient,
    scope: str,
    org_id: str,
    project_ids,
    granularity: str,
    start,
    end,
    metrics: tuple,
    cursor=None,
) -> tuple:
    """
    Fetch one page of consumption history for a time range. The range includes start and excludes end.

    Args:
        client: the paced session
        scope: "projects" for usage per project, "branches" for usage per branch
        org_id: the organization id
        project_ids: up to 100 project ids to read, or None for every project of the organization (projects only)
        granularity: "daily" or "hourly"
        start: the first moment of the range, a UTC datetime on a day or hour boundary
        end: the moment the range stops before
        metrics: the metric names to request
        cursor: the cursor of the previous page, or None for the first page

    Returns:
        (one entry per project or branch, the sources whose read failed, next cursor or None)

    Raises:
        ConsumptionUnavailableError: when the organization's plan does not include the endpoint
        NeonApiError: for any other failure or a response of the wrong shape
    """
    label = (
        f"{granularity} consumption of {scope} "
        f"{start.strftime(__TIME_FORMAT)} to {end.strftime(__TIME_FORMAT)}"
    )
    params = {
        "org_id": org_id,
        "from": start.strftime(__TIME_FORMAT),
        "to": end.strftime(__TIME_FORMAT),
        "granularity": granularity,
        "metrics": ",".join(metrics),
        "limit": __CONSUMPTION_PAGE_SIZES[scope],
    }
    if project_ids:
        params["project_ids"] = ",".join(project_ids)
    if cursor is not None:
        params["cursor"] = cursor
    body = get_json_with_retry(
        client,
        f"/consumption_history/v2/{quote(scope, safe=__PATH_SAFE_CHARACTERS)}",
        params,
        label,
        delay_seconds=__CONSUMPTION_REQUEST_DELAY_SECONDS,
    )
    entries = rows_from_body(body, scope, label)
    # Only a missing or null value means no source failed. Any other value that is not a list of names is
    # refused below, so a malformed response never saves the window.
    degraded = body.get("degraded_sources")
    if degraded is None:
        degraded = []
    if not isinstance(degraded, list) or not all(isinstance(source, str) for source in degraded):
        raise NeonApiError(f"{label}: degraded_sources is not a list of names")
    next_cursor = _pagination_value(body, "cursor", label)
    if not entries:
        next_cursor = None
    return entries, degraded, next_cursor_after(cursor, next_cursor, label)
