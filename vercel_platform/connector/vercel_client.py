"""HTTP client for the Vercel REST API (https://api.vercel.com).

The client sends GET requests only. Every list endpoint pages differently, so each has its own function that
returns one page and the cursor for the next, or None when the list is complete:

- Projects send pagination.next as a number that goes into from=. Each next page starts with the last record of
  the page before it, so the caller dedupes by id.
- Project domains, team domains and deployments send pagination.next as milliseconds. The next page is asked
  for until one millisecond past it, so records created in the same millisecond on both sides of a page edge
  are all read, and the caller skips the ones it already has.
- Every one of those sends pagination.next on a full page, including the last one, and the list ends with a
  page that carries no next. A full page without one is refused, because reading it as the end of the list
  would make the records after it look deleted.
- Events send no pagination object. The caller pages by the createdAt of the oldest event and stops on a page
  shorter than the limit.
- Billing charges arrive as JSON Lines, one FOCUS row per line, for a range of whole days.

A response the client cannot classify raises VercelApiError. No function returns an empty list for a failed or
malformed response.
"""

# For decoding each line of the billing stream
import json

# For pacing requests and waiting between retries
import time

# For encoding ids into the URL path
from urllib.parse import quote

# For making HTTP requests to external APIs
import requests

# For enabling Logs in your connector code
from fivetran_connector_sdk import Logging as log

__BASE_URL = "https://api.vercel.com"
__API_TIMEOUT_SECONDS = 60
__BILLING_TIMEOUT_SECONDS = 120
__USER_AGENT = "Fivetran-Vercel-Platform-Connector/1.0"

__MAX_RETRIES = 5
__BASE_DELAY_SECONDS = 2
__MAX_RETRY_DELAY_SECONDS = 120
__RATE_LIMIT_STATUS = 429
__RETRYABLE_STATUS_CODES = (__RATE_LIMIT_STATUS, 500, 502, 503, 504)
# Request errors worth another attempt: no connection, no answer in time, or a connection dropped while the
# body was being read
__RETRYABLE_REQUEST_ERRORS = (
    requests.exceptions.ConnectionError,
    requests.exceptions.Timeout,
    requests.exceptions.ChunkedEncodingError,
    requests.exceptions.ContentDecodingError,
)

# The least time between two requests. The tightest published limits are 60 per minute for events and billing.
__REQUEST_DELAY_SECONDS = 0.2
__SLOW_REQUEST_DELAY_SECONDS = 1.0

# Page sizes. Deployments return at most 100 rows whatever limit is asked for, so 100 is also the size a full
# page is judged by.
PAGE_SIZE = 100
EVENT_PAGE_SIZE = 100
# The events endpoint accepts a limit up to this; used only to read past a full page of events that share one
# millisecond
EVENT_MAX_PAGE_SIZE = 1000

# The longest piece of an API error code copied into the connector's own error
__MAX_ERROR_CODE_LENGTH = 80

# No id is left unencoded in a URL path
__PATH_SAFE_CHARACTERS = ""


class VercelApiError(RuntimeError):
    """The API returned something the connector cannot use, so the sync fails instead of losing data."""

    # The HTTP status the API answered with, or None when the failure was not an HTTP status
    status_code = None


class VercelNotFoundError(VercelApiError):
    """The API answered HTTP 404 with its error object: the record in the path does not exist."""


class VercelAccessError(VercelApiError):
    """The token cannot read a team-wide endpoint. Billing answers 404 rather than 403 to such a token."""


class VercelClient:
    """A requests session plus the pacing state and team scope shared by every request of one sync."""

    def __init__(self, api_token: str, team_id=None):
        """
        Open the session.

        Args:
            api_token: a Vercel access token, sent as a Bearer token
            team_id: the team to scope every request to, or None to use the team the token is scoped to
        """
        self.team_id = team_id
        self.request_count = 0
        self.last_request_at = None
        self.session = create_session(api_token)

    def close(self):
        """Close the session."""
        self.session.close()


def create_session(api_token: str):
    """
    Create the requests session every call of a sync shares.

    Args:
        api_token: a Vercel access token

    Returns:
        requests.Session with the authorization and User-Agent headers set
    """
    session = requests.Session()
    session.headers.update({"Authorization": f"Bearer {api_token}", "User-Agent": __USER_AGENT})
    return session


def parse_seconds_header(value):
    """
    Read a header that holds a whole number of seconds.

    Args:
        value: the header value, or None

    Returns:
        The number, or None when the header is missing or is not ASCII digits
    """
    if value is None:
        return None
    text = str(value).strip(" \t")
    if not text.isascii() or not text.isdigit():
        return None
    # Any value this long is past every cap, and int() refuses very long digit strings
    return int(text) if len(text) <= 18 else 10**18


def retry_delay(response, attempt: int, now: float) -> int:
    """
    Choose the wait before a retry: Retry-After when sent, else the rate limit reset time on a 429, else
    exponential backoff.

    Args:
        response: the response being retried
        attempt: zero-based attempt number
        now: the current Unix time in seconds

    Returns:
        Seconds to wait, capped so a large header cannot stall the sync
    """
    backoff = __BASE_DELAY_SECONDS * (2**attempt)
    headers = getattr(response, "headers", None) or {}
    wait = parse_seconds_header(headers.get("Retry-After"))
    if wait is None and getattr(response, "status_code", None) == __RATE_LIMIT_STATUS:
        reset = parse_seconds_header(headers.get("X-RateLimit-Reset"))
        if reset is not None:
            wait = max(reset - int(now), 0) + 1
    if wait is None:
        wait = backoff
    return min(max(wait, 1), __MAX_RETRY_DELAY_SECONDS)


def wait_for_turn(client: VercelClient, delay_seconds: float):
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


def error_code(response) -> str:
    """
    Read the code of an API error body, {"error": {"code": ..., "message": ...}}. The message is never read,
    because it can repeat values from the request.

    Args:
        response: the error response

    Returns:
        The code, or an empty string when the body is not the API's error object
    """
    try:
        body = response.json()
    except ValueError:
        return ""
    if not isinstance(body, dict) or not isinstance(body.get("error"), dict):
        return ""
    code = body["error"].get("code")
    return code.strip()[:__MAX_ERROR_CODE_LENGTH] if isinstance(code, str) else ""


def classify_error(response, label: str, attempts: int) -> VercelApiError:
    """
    Build the error for a response whose status is not 200.

    Args:
        response: the response
        label: what was being fetched
        attempts: how many attempts were made

    Returns:
        VercelNotFoundError for a 404 that carries the API's error object, otherwise VercelApiError with the
        status and the API's error code. A 404 with any other body did not come from the API and proves nothing
        about the record.
    """
    status_code = response.status_code
    code = error_code(response)
    detail = f"{label}: HTTP {status_code} after {attempts} attempt(s)"
    if code:
        detail = f"{detail} ({code})"
    error = VercelNotFoundError(detail) if status_code == 404 and code else VercelApiError(detail)
    error.status_code = status_code
    return error


def _params(client: VercelClient, params: dict) -> dict:
    """
    Add the team scope to a request's query parameters.

    Args:
        client: the client
        params: the request's own parameters

    Returns:
        The parameters with teamId when the configuration names a team
    """
    params = dict(params)
    if client.team_id:
        params["teamId"] = client.team_id
    return params


def get_with_retry(client: VercelClient, path: str, params: dict, label: str, **options):
    """
    GET an API path with pacing and backoff, and return the 200 response.

    Args:
        client: the paced session
        path: the path under the API base URL, with every id already encoded
        params: query parameters
        label: what is being fetched, for log and error messages
        **options: delay_seconds, timeout, stream and accept, each optional

    Returns:
        The response, which the caller must close when it was requested as a stream

    Raises:
        VercelNotFoundError: on an HTTP 404 that carries the API's error object
        VercelApiError: if every attempt fails or the status is not 200
    """
    delay_seconds = options.get("delay_seconds", __REQUEST_DELAY_SECONDS)
    headers = {"Accept": options.get("accept", "application/json")}
    for attempt in range(__MAX_RETRIES):
        is_last_attempt = attempt == __MAX_RETRIES - 1
        wait_for_turn(client, delay_seconds)
        client.request_count += 1
        try:
            response = client.session.get(
                f"{__BASE_URL}{path}",
                params=_params(client, params),
                headers=headers,
                timeout=options.get("timeout", __API_TIMEOUT_SECONDS),
                allow_redirects=False,
                stream=options.get("stream", False),
            )
        except __RETRYABLE_REQUEST_ERRORS as e:
            if is_last_attempt:
                raise VercelApiError(
                    f"{label}: {type(e).__name__} after {__MAX_RETRIES} attempts"
                ) from e
            wait_seconds = __BASE_DELAY_SECONDS * (2**attempt)
            log.warning(f"{label}: {type(e).__name__}, retrying in {wait_seconds}s")
            time.sleep(wait_seconds)
            continue
        except requests.exceptions.RequestException as e:
            raise VercelApiError(f"{label}: request failed ({type(e).__name__})") from e

        status_code = response.status_code
        if status_code == 200:
            return response
        try:
            if status_code in __RETRYABLE_STATUS_CODES and not is_last_attempt:
                wait_seconds = retry_delay(response, attempt, time.time())
                log.warning(
                    f"{label}: HTTP {status_code} {error_code(response)}, retrying in {wait_seconds}s"
                )
                time.sleep(wait_seconds)
                continue
            raise classify_error(response, label, attempt + 1)
        finally:
            response.close()

    raise VercelApiError(f"{label}: no response after {__MAX_RETRIES} attempts")


def get_json(client: VercelClient, path: str, params: dict, label: str, **options) -> dict:
    """
    GET an API path and decode the JSON object in the body.

    Args:
        client: the paced session
        path: the path under the API base URL
        params: query parameters
        label: what is being fetched, for error messages
        **options: passed to get_with_retry

    Returns:
        The decoded JSON object

    Raises:
        VercelApiError: if the request fails or the body is not a JSON object
    """
    response = get_with_retry(client, path, params, label, **options)
    try:
        body = response.json()
    except ValueError as e:
        raise VercelApiError(f"{label}: the response body is not JSON") from e
    if not isinstance(body, dict):
        raise VercelApiError(f"{label}: the response is not a JSON object")
    return body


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
        VercelApiError: if the field is missing, is not a list, or holds something that is not a record
    """
    rows = body.get(key)
    if not isinstance(rows, list):
        raise VercelApiError(f"{label}: the response has no {key} list")
    if not all(isinstance(row, dict) for row in rows):
        raise VercelApiError(f"{label}: the {key} list holds a value that is not a record")
    return rows


# What next_cursor returns for a short page whose next names the position the page was read from. The page may
# be the last one or may have been trimmed, and following the cursor would return it again, so the caller writes
# the page, ends the read and treats it as incomplete: nothing is marked deleted, the next sync reads the list again
# from its first page, and a deployment window is read again from deployment_lookback_hours before the newest
# deployment saved by an earlier sync (deployment_history_days back when there is none).
UNCLEAR_END = object()


def next_cursor(body: dict, rows: list, page_size: int, cursor, label: str):
    """
    Read and check pagination.next of a list that ends with a page carrying no next. A page that carries a next
    is followed, whatever its length, unless a short page names the position it was read from (UNCLEAR_END).

    A malformed pagination object is never read as "no further page": that would end the list early, and the
    rows after it would look deleted.

    Args:
        body: the decoded response
        rows: the records on the page
        page_size: the limit the page was requested with
        cursor: the cursor the page was requested with, or None for the first page
        label: what was fetched, for error messages

    Returns:
        The cursor for the next page, None when this page is the last, or UNCLEAR_END when a short page names
        the position it was read from

    Raises:
        VercelApiError: if pagination is missing or not an object, next is not a whole number, text or null, a
            full page carries no next, or a full page names the cursor it was just given
    """
    pagination = body.get("pagination")
    if not isinstance(pagination, dict):
        raise VercelApiError(f"{label}: the response's pagination is missing or not an object")
    value = pagination.get("next")
    if isinstance(value, bool) or not isinstance(value, (int, str, type(None))):
        raise VercelApiError(f"{label}: the response's pagination next is not a number or text")
    if value == "":
        value = None
    if value is None:
        if len(rows) >= page_size:
            raise VercelApiError(f"{label}: a full page came back without a next cursor")
        return None
    if cursor is not None and str(value) == str(cursor):
        if len(rows) < page_size:
            log.warning(
                f"{label}: a short page named the position it was read from; the read ends unconfirmed"
            )
            return UNCLEAR_END
        raise VercelApiError(f"{label}: the API returned the same cursor twice")
    if len(rows) < page_size:
        # Not seen in testing: every short page ended its list without a next. The cursor is followed rather
        # than read as the end, because the rows after it would then be marked deleted.
        log.warning(f"{label}: a short page carried a next cursor, so the next page is read too")
    return value


def check_new_cursor(seen: set, cursor, label: str):
    """
    Refuse a cursor one read of a list has already followed, so a cursor that points back cannot loop.

    Args:
        seen: the cursors this read of the list has followed, updated in place
        cursor: the next cursor
        label: what is being read, for the error message

    Raises:
        VercelApiError: if the cursor was followed before in this read
    """
    key = str(cursor)
    if key in seen:
        raise VercelApiError(
            f"{label}: the API returned a cursor it had already returned in this list"
        )
    seen.add(key)


def until_param(cursor):
    """
    Turn a time cursor into the until value of the next page, one millisecond past the cursor.

    The cursor is the creation time of the last record of the page before. Records created in that same
    millisecond can sit on both sides of the page edge, so the next page is asked to include that millisecond
    again, and the caller skips the records it has already read. Nothing is lost whether the endpoint treats
    until as inclusive or exclusive.

    Args:
        cursor: pagination.next of the previous page

    Returns:
        The cursor plus one when it is a whole number or the digits of one, otherwise the cursor unchanged
    """
    if isinstance(cursor, int) and not isinstance(cursor, bool):
        return cursor + 1
    if isinstance(cursor, str) and cursor.isascii() and cursor.isdigit():
        return int(cursor) + 1
    return cursor


def fetch_teams(client: VercelClient) -> list:
    """
    Fetch the teams the token can read. A team-scoped token reads exactly one.

    Args:
        client: the paced session

    Returns:
        The teams
    """
    label = "teams"
    body = get_json(client, "/v2/teams", {"limit": PAGE_SIZE}, label)
    return rows_from_body(body, "teams", label)


def fetch_team(client: VercelClient, team_id: str) -> dict:
    """
    Fetch one team.

    Args:
        client: the paced session
        team_id: the team id

    Returns:
        The team
    """
    label = f"team {team_id}"
    return get_json(client, f"/v2/teams/{quote(team_id, safe=__PATH_SAFE_CHARACTERS)}", {}, label)


def fetch_project(client: VercelClient, project_id: str) -> dict:
    """
    Fetch one project.

    Args:
        client: the paced session
        project_id: the project id

    Returns:
        The project

    Raises:
        VercelNotFoundError: if the team does not have the project
    """
    label = f"project {project_id}"
    return get_json(
        client, f"/v9/projects/{quote(project_id, safe=__PATH_SAFE_CHARACTERS)}", {}, label
    )


def fetch_projects_page(client: VercelClient, cursor=None) -> tuple:
    """
    Fetch one page of the team's projects.

    Args:
        client: the paced session
        cursor: pagination.next of the previous page, or None for the first page

    Returns:
        (projects, next), where next is the cursor of the next page, None after the last page, or
        UNCLEAR_END
    """
    label = "projects"
    params = {"limit": PAGE_SIZE}
    if cursor is not None:
        params["from"] = cursor
    body = get_json(client, "/v10/projects", params, label)
    rows = rows_from_body(body, "projects", label)
    return rows, next_cursor(body, rows, PAGE_SIZE, cursor, label)


def fetch_project_domains_page(client: VercelClient, project_id: str, cursor=None) -> tuple:
    """
    Fetch one page of a project's domains.

    Args:
        client: the paced session
        project_id: the project id
        cursor: pagination.next of the previous page, or None for the first page

    Returns:
        (domains, next), where next is the cursor of the next page, None after the last page, or
        UNCLEAR_END
    """
    label = f"domains of project {project_id}"
    params = {"limit": PAGE_SIZE}
    if cursor is not None:
        params["until"] = until_param(cursor)
    path = f"/v9/projects/{quote(project_id, safe=__PATH_SAFE_CHARACTERS)}/domains"
    body = get_json(client, path, params, label)
    rows = rows_from_body(body, "domains", label)
    return rows, next_cursor(body, rows, PAGE_SIZE, cursor, label)


def fetch_domains_page(client: VercelClient, cursor=None) -> tuple:
    """
    Fetch one page of the team's domains.

    Args:
        client: the paced session
        cursor: pagination.next of the previous page, or None for the first page

    Returns:
        (domains, next), where next is the cursor of the next page, None after the last page, or
        UNCLEAR_END

    Raises:
        VercelAccessError: if the token cannot read the team's domains
    """
    label = "team domains"
    params = {"limit": PAGE_SIZE}
    if cursor is not None:
        params["until"] = until_param(cursor)
    try:
        body = get_json(client, "/v5/domains", params, label)
    except VercelApiError as e:
        if e.status_code == 403:
            raise _access_error(e, "team domains") from e
        raise
    rows = rows_from_body(body, "domains", label)
    return rows, next_cursor(body, rows, PAGE_SIZE, cursor, label)


def fetch_deployments_page(client: VercelClient, since: int, until=None, project_id=None) -> tuple:
    """
    Fetch one page of deployments created at or after since, newest first.

    Args:
        client: the paced session
        since: the earliest creation time, in Unix milliseconds, inclusive
        until: pagination.next of the previous page, or None for the newest page
        project_id: the project to read, or None for every project of the team

    Returns:
        (deployments, next), where next is the cursor of the next page, None after the last page, or
        UNCLEAR_END
    """
    label = "deployments" if project_id is None else f"deployments of project {project_id}"
    params = {"limit": PAGE_SIZE, "since": since}
    if until is not None:
        params["until"] = until_param(until)
    if project_id is not None:
        params["projectId"] = project_id
    body = get_json(client, "/v7/deployments", params, label)
    rows = rows_from_body(body, "deployments", label)
    return rows, next_cursor(body, rows, PAGE_SIZE, until, label)


def fetch_events_page(
    client: VercelClient, since=None, until=None, project_id=None, limit=None
) -> list:
    """
    Fetch one page of events, newest first. The endpoint takes ISO 8601 times and answers HTTP 400 to a number.

    Args:
        client: the paced session
        since: the earliest createdAt as ISO 8601 text, inclusive, or None for the oldest the API keeps
        until: the createdAt every event must be older than, as ISO 8601 text, or None for the newest page
        project_id: the project to read, or None for every project of the team
        limit: the page size, EVENT_PAGE_SIZE when None

    Returns:
        The events

    Raises:
        VercelAccessError: if the token cannot read the team's events
    """
    label = "events" if project_id is None else f"events of project {project_id}"
    params = {"limit": EVENT_PAGE_SIZE if limit is None else limit}
    if since is not None:
        params["since"] = since
    if until is not None:
        params["until"] = until
    if project_id is not None:
        params["projectIds"] = project_id
    try:
        body = get_json(
            client,
            "/v3/events",
            params,
            label,
            delay_seconds=__SLOW_REQUEST_DELAY_SECONDS,
        )
    except VercelApiError as e:
        if e.status_code == 403 and project_id is None:
            raise _access_error(e, "the team's events") from e
        raise
    return rows_from_body(body, "events", label)


def fetch_billing_charges(client: VercelClient, start: str, end: str):
    """
    Fetch the billing charges of a range of whole days, one row at a time as the stream arrives. The range
    includes start and excludes end.

    A connection that drops while the stream is being read is retried from the start of the range, so a row
    can be yielded twice; each row's key is stable, so writing it again changes nothing.

    Args:
        client: the paced session
        start: the first day, YYYY-MM-DD
        end: the day after the last, YYYY-MM-DD; never equal to start, which the API refuses

    Returns:
        A generator of FOCUS rows. The request is sent when the first row is asked for.

    Raises:
        VercelAccessError: if the token cannot read billing. A 404 here means no access, never "no charges"
        VercelApiError: if a line of the stream is not a JSON object, or the stream keeps failing
    """
    label = f"billing charges {start} to {end}"
    for attempt in range(__MAX_RETRIES):
        try:
            response = get_with_retry(
                client,
                "/v1/billing/charges",
                {"from": start, "to": end},
                label,
                delay_seconds=__SLOW_REQUEST_DELAY_SECONDS,
                timeout=__BILLING_TIMEOUT_SECONDS,
                stream=True,
                accept="application/jsonl",
            )
        except VercelApiError as e:
            # Billing answers 404 with its error object to a token that cannot read it; a 404 from anything
            # else proves nothing about the token
            if e.status_code == 403 or isinstance(e, VercelNotFoundError):
                raise _access_error(e, "billing charges", billing=True) from e
            raise
        try:
            for line in response.iter_lines(decode_unicode=False):
                if not line or not line.strip():
                    continue
                try:
                    row = json.loads(line)
                except ValueError as e:
                    raise VercelApiError(f"{label}: a line of the response is not JSON") from e
                if not isinstance(row, dict):
                    raise VercelApiError(f"{label}: a line of the response is not a JSON object")
                yield row
            return
        except __RETRYABLE_REQUEST_ERRORS as e:
            if attempt == __MAX_RETRIES - 1:
                raise VercelApiError(
                    f"{label}: the stream failed ({type(e).__name__}) after {__MAX_RETRIES} attempts"
                ) from e
            wait_seconds = __BASE_DELAY_SECONDS * (2**attempt)
            log.warning(
                f"{label}: the stream failed ({type(e).__name__}), retrying in {wait_seconds}s"
            )
            time.sleep(wait_seconds)
        except requests.exceptions.RequestException as e:
            raise VercelApiError(f"{label}: the stream failed ({type(e).__name__})") from e
        finally:
            response.close()


def _access_error(error: VercelApiError, what: str, billing: bool = False) -> VercelAccessError:
    """
    Turn a refusal of a team-wide endpoint into the error that names the token scope.

    Args:
        error: the error the request raised
        what: the data that could not be read
        billing: whether the endpoint is billing, which also needs a role that can view billing

    Returns:
        VercelAccessError with the original status
    """
    role = ", with a role that can view billing" if billing else ""
    access = VercelAccessError(
        f"The token cannot read {what} ({error}). Create a token scoped to the whole team, not to one "
        f"project{role}."
    )
    access.status_code = error.status_code
    return access
