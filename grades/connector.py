"""This connector syncs Grades.com businesses, their reviews from Google and other review sites, and monthly review stats
into your destination, using the Grades.com Reviews API.
See the Technical Reference documentation (https://fivetran.com/docs/connector-sdk/technical-reference)
and the Best Practices documentation (https://fivetran.com/docs/connector-sdk/best-practices) for details
"""

# For reading configuration from a JSON file
import json

# For pausing between retries
import time

# For parsing review publish times, building the incremental filter and computing monthly stats periods
from datetime import date, datetime, timedelta, timezone

# Import required classes from fivetran_connector_sdk
from fivetran_connector_sdk import Connector

# For enabling Logs in your connector code
from fivetran_connector_sdk import Logging as log

# For supporting Data operations like upsert(), update(), delete() and checkpoint()
from fivetran_connector_sdk import Operations as op

# For calling the Grades.com Reviews API (pre-installed in the Connector SDK runtime)
import requests

__BASE_URL = "https://app.grades.com/api/v1"
__USER_AGENT = "fivetran-community-connector-grades/0.1.0"
__PAGE_SIZE = 100  # The largest page the Grades.com API returns
__REQUEST_TIMEOUT_SECONDS = 60
__MAX_RETRIES = 5
__RETRY_BASE_DELAY_SECONDS = 2
__MAX_RETRY_DELAY_SECONDS = 120
__RETRYABLE_STATUS_CODES = {429, 500, 502, 503, 504}
# A business the API key reaches can still refuse one kind of data: 402 = the business's plan does not include it,
# 403 = the user's role is not enough, 409 = a location whose data is read through its head office.
__SKIPPABLE_STATUS_CODES = {402, 403, 409}
__DEFAULT_LOOKBACK_DAYS = 30
__MAX_LOOKBACK_DAYS = 365
__INITIAL_STATS_MONTHS = 12  # Months of review stats read on the first sync
__TIMESTAMP_FORMAT = "%Y-%m-%dT%H:%M:%SZ"

__COMPANY_TABLE = "company"
__REVIEW_TABLE = "review"
__REVIEW_STATS_TABLE = "review_stats"


class SkippedForCompanyError(Exception):
    """Raised when the API refuses one kind of data for one business (plan, role or head office view)."""


def is_unset(value) -> bool:
    """
    Tell whether an optional configuration value was left empty or as its placeholder.
    Args:
        value: the configuration value, a string.
    Returns:
        True when the value is missing, blank or still the `<...>` placeholder.
    """
    text = str(value or "").strip()
    return not text or text.startswith("<")


def validate_configuration(configuration: dict):
    """
    Validate the configuration dictionary to ensure it contains all required parameters.
    This function is called at the start of the update method to ensure that the connector has all necessary configuration values.
    Args:
        configuration: a dictionary that holds the configuration settings for the connector.
    Raises:
        ValueError: if any required configuration parameter is missing or a value is not valid.
    """
    api_key = str(configuration.get("api_key") or "").strip()
    if is_unset(api_key):
        raise ValueError(
            "Missing required configuration value: api_key. Create a key at https://my.grades.com/connect"
        )
    if not api_key.isascii() or any(character.isspace() for character in api_key):
        raise ValueError("The api_key value is not a valid Grades.com API key")

    start_date = configuration.get("start_date")
    if not is_unset(start_date):
        try:
            date.fromisoformat(str(start_date).strip())
        except ValueError:
            raise ValueError(
                "start_date must be a date in the format YYYY-MM-DD, e.g. 2024-01-01"
            ) from None

    lookback_days = configuration.get("lookback_days")
    if not is_unset(lookback_days):
        text = str(lookback_days).strip()
        if not text.isdigit() or int(text) > __MAX_LOOKBACK_DAYS:
            raise ValueError(
                f"lookback_days must be a whole number from 0 to {__MAX_LOOKBACK_DAYS}"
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
            "table": __COMPANY_TABLE,
            "primary_key": ["uuid"],
            "columns": {
                "uuid": "STRING",
                "name": "STRING",
                "address": "JSON",
                "created_at": "UTC_DATETIME",
            },
        },
        {
            "table": __REVIEW_TABLE,
            "primary_key": ["uuid"],
            "columns": {
                "uuid": "STRING",
                "company_uuid": "STRING",
                "rating": "INT",
                "published_at": "UTC_DATETIME",
                "response_date": "UTC_DATETIME",
                "created_at": "UTC_DATETIME",
                "removed_at": "UTC_DATETIME",
                "tags": "JSON",
                "reply": "JSON",
            },
        },
        {
            "table": __REVIEW_STATS_TABLE,
            "primary_key": ["company_uuid", "period_start"],
            "columns": {
                "company_uuid": "STRING",
                "period_start": "NAIVE_DATE",
                "period_end": "NAIVE_DATE",
                "total": "INT",
                "average_rating": "DOUBLE",
                "responded": "INT",
                "unanswered": "INT",
                "by_rating": "JSON",
                "by_platform": "JSON",
            },
        },
    ]


def create_session(api_key: str):
    """
    Create an HTTP session that sends the Grades.com API key and the headers every request needs.
    Args:
        api_key: the Grades.com API key from the configuration.
    Returns:
        A requests.Session with the authorization, accept and user agent headers set.
    """
    session = requests.Session()
    session.headers.update(
        {
            "Authorization": f"Bearer {api_key.strip()}",
            "Accept": "application/json",
            "User-Agent": __USER_AGENT,
        }
    )
    return session


def get_retry_delay_seconds(response, attempt: int) -> float:
    """
    Work out how long to wait before the next attempt: the Retry-After header when the API sends one, else
    exponential backoff.
    Args:
        response: the failed response, or None when the request did not get a response.
        attempt: the zero-based number of the attempt that failed.
    Returns:
        The number of seconds to wait.
    """
    retry_after = response.headers.get("Retry-After", "") if response is not None else ""
    if str(retry_after).strip().isdigit():
        return min(int(str(retry_after).strip()), __MAX_RETRY_DELAY_SECONDS)
    return min(__RETRY_BASE_DELAY_SECONDS * (2**attempt), __MAX_RETRY_DELAY_SECONDS)


def describe_error(response) -> str:
    """
    Build a short error message from a Grades.com error response. Errors are JSON with `detail` or `title`.
    Args:
        response: the failed response.
    Returns:
        A message with the status code and the API's explanation, never the API key.
    """
    try:
        body = response.json()
    except ValueError:
        body = None
    detail = ""
    if isinstance(body, dict):
        detail = str(body.get("detail") or body.get("title") or "")[:300]
    return f"Grades.com API error {response.status_code}: {detail or 'no details'}"


def raise_for_error(response):
    """
    Raise the right exception for a response that is not a success and will not be retried.
    Args:
        response: the response to check.
    Raises:
        ValueError: when the API key is refused or lacks a scope (configuration problems).
        SkippedForCompanyError: when the API refuses this data for one business only.
        RuntimeError: for any other error.
    """
    if response.status_code == 401:
        raise ValueError(
            "Grades.com refused the API key (unknown, expired or revoked). "
            "Create a key at https://my.grades.com/connect with the scopes companies:read and reviews:read"
        )
    if response.status_code == 403 and "required_scopes" in response.text:
        raise ValueError(
            "The Grades.com API key lacks a scope. Give the key the scopes companies:read and reviews:read"
        )
    if response.status_code in __SKIPPABLE_STATUS_CODES:
        raise SkippedForCompanyError(describe_error(response))
    raise RuntimeError(describe_error(response))


def fetch_json(session, path: str, params: dict) -> dict:
    """
    Send a GET request to the Grades.com API and return the JSON body.
    Rate limits (429) and server errors (5xx) are retried with exponential backoff, honoring Retry-After.
    Timeouts and connection errors are retried the same way. Other errors fail fast.
    Args:
        session: the requests.Session from create_session().
        path: the API path after /api/v1, e.g. /companies.
        params: the query parameters.
    Returns:
        The decoded JSON body, a dictionary.
    Raises:
        RuntimeError: when the request still fails after the last retry.
    """
    url = f"{__BASE_URL}{path}"
    for attempt in range(__MAX_RETRIES):
        response = None
        try:
            response = session.get(
                url, params=params, timeout=__REQUEST_TIMEOUT_SECONDS, allow_redirects=False
            )
        except (requests.Timeout, requests.ConnectionError) as e:
            if attempt == __MAX_RETRIES - 1:
                raise RuntimeError(
                    f"Could not reach Grades.com after {__MAX_RETRIES} attempts: {type(e).__name__}"
                )
            log.warning(f"Request to {path} failed ({type(e).__name__}), retrying")
        else:
            if 200 <= response.status_code < 300:
                return response.json()
            if response.status_code not in __RETRYABLE_STATUS_CODES:
                raise_for_error(response)
            if attempt == __MAX_RETRIES - 1:
                raise RuntimeError(f"{describe_error(response)} after {__MAX_RETRIES} attempts")

        delay_seconds = get_retry_delay_seconds(response, attempt)
        status = response.status_code if response is not None else "no response"
        log.warning(
            f"Grades.com request to {path} returned {status}; retry {attempt + 1}/{__MAX_RETRIES - 1} "
            f"in {delay_seconds}s"
        )
        time.sleep(delay_seconds)
    raise RuntimeError(f"Request to {path} failed after {__MAX_RETRIES} attempts")


def fetch_pages(session, path: str, params: dict):
    """
    Yield one page of records at a time from a Grades.com list endpoint.
    The API uses cursor paging: each response carries `meta.next_cursor`, which is sent back as `cursor` to get the
    next page; a missing or null cursor means the last page. Only one page is held in memory at a time.
    Args:
        session: the requests.Session from create_session().
        path: the API path after /api/v1.
        params: the query parameters for the first page.
    Yields:
        The list of records in each page.
    """
    page_params = dict(params, limit=__PAGE_SIZE)
    while True:
        body = fetch_json(session, path, page_params)
        yield body.get("data") or []
        next_cursor = (body.get("meta") or {}).get("next_cursor")
        if not next_cursor:
            break
        page_params = dict(params, limit=__PAGE_SIZE, cursor=next_cursor)


def parse_timestamp(value):
    """
    Read an ISO 8601 time from the API or the state as a UTC datetime.
    Args:
        value: the time as a string, e.g. 2026-11-12T15:04:05Z, or None.
    Returns:
        A timezone-aware datetime, or None when the value is empty or not a time.
    """
    if not value:
        return None
    try:
        parsed = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    except ValueError:
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def get_published_from(configuration: dict, cursor_value):
    """
    Build the `published_from` filter for a business's reviews.
    The first sync starts at start_date (or reads every review when it is not set). Later syncs start lookback_days
    before the newest review already synced, so replies, edits and removals on recent reviews are picked up.
    Args:
        configuration: the connector configuration.
        cursor_value: the newest `published_at` synced for this business, from the state, or None.
    Returns:
        The filter value as a date or UTC date-time string, or None to read every review.
    """
    cursor = parse_timestamp(cursor_value)
    if cursor is None:
        start_date = configuration.get("start_date")
        return None if is_unset(start_date) else str(start_date).strip()
    lookback_days = configuration.get("lookback_days")
    days = __DEFAULT_LOOKBACK_DAYS if is_unset(lookback_days) else int(str(lookback_days).strip())
    return (cursor - timedelta(days=days)).strftime(__TIMESTAMP_FORMAT)


def sync_reviews(session, configuration: dict, state: dict, company_uuid: str):
    """
    Sync one business's reviews, oldest first, from the incremental cursor in the state.
    Reviews removed from their review site are included, with `removed_at` set. The state's cursor for the business
    moves to the newest `published_at` written, and the state is checkpointed after each page.
    Args:
        session: the requests.Session from create_session().
        configuration: the connector configuration.
        state: the state dictionary, updated in place.
        company_uuid: the business's uuid.
    Returns:
        The number of reviews written.
    """
    cursors = state.setdefault("reviews_published_through", {})
    newest = parse_timestamp(cursors.get(company_uuid))
    params = {"sort": "oldest", "include_removed": "true"}
    published_from = get_published_from(configuration, cursors.get(company_uuid))
    if published_from:
        params["published_from"] = published_from

    review_count = 0
    for reviews in fetch_pages(session, f"/companies/{company_uuid}/reviews", params):
        for review in reviews:
            record = dict(review, company_uuid=company_uuid)
            # The 'upsert' operation is used to insert or update data in the destination table.
            # The first argument is the name of the destination table.
            # The second argument is a dictionary containing the record to be upserted.
            op.upsert(table=__REVIEW_TABLE, data=record)
            published_at = parse_timestamp(review.get("published_at"))
            if published_at and (newest is None or published_at > newest):
                newest = published_at
            review_count += 1
        if newest is not None:
            cursors[company_uuid] = newest.strftime(__TIMESTAMP_FORMAT)
        # Save the progress by checkpointing the state. This is important for ensuring that the sync process can resume
        # from the correct position in case of next sync or interruptions.
        # You should checkpoint even if you are not using incremental sync, as it tells Fivetran it is safe to write to destination.
        # For large datasets, checkpoint regularly (e.g., every N records) not only at the end.
        # Learn more about how and where to checkpoint by reading our best practices documentation
        # (https://fivetran.com/docs/connector-sdk/best-practices#optimizingperformancewhenhandlinglargedatasets).
        op.checkpoint(state)
    return review_count


def get_stats_months(state: dict, company_uuid: str, today: date):
    """
    List the calendar months whose review stats this sync reads for one business.
    The first sync reads the last __INITIAL_STATS_MONTHS months. Later syncs read again from the month before the
    last one synced, because late-arriving reviews and replies change the totals of recent months.
    Args:
        state: the state dictionary.
        company_uuid: the business's uuid.
        today: today's date (UTC).
    Returns:
        A list of (first_day, last_day) date pairs, oldest first, ending with the current month.
    """
    current_month = today.replace(day=1)
    synced_month = (state.get("stats_synced_month") or {}).get(company_uuid)
    if synced_month:
        first_month = shift_month(date.fromisoformat(f"{synced_month}-01"), -1)
    else:
        first_month = shift_month(current_month, -(__INITIAL_STATS_MONTHS - 1))
    months = []
    month = first_month
    while month <= current_month:
        next_month = shift_month(month, 1)
        months.append((month, min(next_month - timedelta(days=1), today)))
        month = next_month
    return months


def shift_month(month_start: date, months: int) -> date:
    """
    Move the first day of a month by a number of months.
    Args:
        month_start: the first day of a month.
        months: how many months to move, negative for earlier months.
    Returns:
        The first day of the resulting month.
    """
    index = month_start.year * 12 + (month_start.month - 1) + months
    return date(index // 12, index % 12 + 1, 1)


def sync_review_stats(session, state: dict, company_uuid: str, today: date):
    """
    Sync one business's monthly review stats (totals, average rating, replies, counts by rating and by site).
    One request per month: GET /companies/{uuid}/stats/period with the month's first and last day. The current month
    is read up to today. The state is checkpointed after the business's months are written.
    Args:
        session: the requests.Session from create_session().
        state: the state dictionary, updated in place.
        company_uuid: the business's uuid.
        today: today's date (UTC).
    """
    for first_day, last_day in get_stats_months(state, company_uuid, today):
        body = fetch_json(
            session,
            f"/companies/{company_uuid}/stats/period",
            {"from": first_day.isoformat(), "to": last_day.isoformat()},
        )
        stats = body.get("data") or {}
        record = {
            "company_uuid": company_uuid,
            "period_start": first_day.isoformat(),
            "period_end": last_day.isoformat(),
            "timezone": stats.get("timezone"),
            "total": stats.get("total"),
            "average_rating": stats.get("average_rating"),
            "responded": stats.get("responded"),
            "unanswered": stats.get("unanswered"),
            "by_rating": stats.get("by_rating"),
            "by_platform": stats.get("by_platform"),
        }
        # The 'upsert' operation is used to insert or update data in the destination table.
        # The first argument is the name of the destination table.
        # The second argument is a dictionary containing the record to be upserted.
        op.upsert(table=__REVIEW_STATS_TABLE, data=record)

    state.setdefault("stats_synced_month", {})[company_uuid] = today.strftime("%Y-%m")
    # Save the progress by checkpointing the state. This is important for ensuring that the sync process can resume
    # from the correct position in case of next sync or interruptions.
    # Learn more about how and where to checkpoint by reading our best practices documentation
    # (https://fivetran.com/docs/connector-sdk/best-practices#optimizingperformancewhenhandlinglargedatasets).
    op.checkpoint(state)


def sync_company(session, configuration: dict, state: dict, company: dict, today: date):
    """
    Write one business, then sync its reviews and its monthly review stats.
    A business whose plan, role or head office setup does not allow one kind of data is skipped for that table only.
    Args:
        session: the requests.Session from create_session().
        configuration: the connector configuration.
        state: the state dictionary, updated in place.
        company: the business record from GET /companies.
        today: today's date (UTC).
    """
    company_uuid = company["uuid"]
    # The 'upsert' operation is used to insert or update data in the destination table.
    # The first argument is the name of the destination table.
    # The second argument is a dictionary containing the record to be upserted.
    op.upsert(table=__COMPANY_TABLE, data=company)

    try:
        review_count = sync_reviews(session, configuration, state, company_uuid)
        log.info(f"Business {company_uuid}: synced {review_count} review(s)")
    except SkippedForCompanyError as e:
        log.warning(f"Business {company_uuid}: reviews skipped ({e})")

    try:
        sync_review_stats(session, state, company_uuid, today)
    except SkippedForCompanyError as e:
        log.warning(f"Business {company_uuid}: review stats skipped ({e})")


def get_today() -> date:
    """
    Return today's date in UTC, the last day of the current review stats month.
    Returns:
        Today's date (UTC).
    """
    return datetime.now(timezone.utc).date()


def update(configuration: dict, state: dict):
    """
    Define the update function, which is a required function, and is called by Fivetran during each sync.
    Reads every business the API key reaches, one page at a time, and for each business syncs its reviews
    (incremental on `published_at`) and its monthly review stats.
    See the technical reference documentation for more details on the update function
    https://fivetran.com/docs/connector-sdk/technical-reference/connector-sdk-methods#update
    Args:
        configuration: A dictionary containing connection details
        state: A dictionary containing state information from previous runs
        The state dictionary is empty for the first sync or for any full re-sync
    """
    log.warning("Example: SaaS & APIs : Grades.com reviews")

    # Validate the configuration to ensure it contains all required values.
    validate_configuration(configuration=configuration)

    session = create_session(configuration["api_key"])
    today = get_today()
    company_count = 0

    for companies in fetch_pages(session, "/companies", {}):
        for company in companies:
            if not company.get("uuid"):
                continue
            sync_company(session, configuration, state, company, today)
            company_count += 1

    log.info(f"Synced {company_count} business(es) from Grades.com")
    # Save the progress by checkpointing the state. This is important for ensuring that the sync process can resume
    # from the correct position in case of next sync or interruptions.
    # Learn more about how and where to checkpoint by reading our best practices documentation
    # (https://fivetran.com/docs/connector-sdk/best-practices#optimizingperformancewhenhandlinglargedatasets).
    op.checkpoint(state)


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
