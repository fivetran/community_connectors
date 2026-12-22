"""
Neon Platform connector - Syncs the control-plane data of one Neon organization from the Neon management API:
its projects, branches, compute endpoints and operations, and its daily (optionally hourly) consumption history
for each project and each branch.

Projects, branches and endpoints are read in full on every sync; a row is written only when it changed and is
marked deleted when the API stops listing it. Operations are read newest first back to the newest one already
synced. Consumption is read in time windows, and a sync that has caught up reads the most recent days again.

See the Technical Reference documentation (https://fivetran.com/docs/connector-sdk/technical-reference)
and the Best Practices documentation (https://fivetran.com/docs/connector-sdk#connectordevelopmentbestpractices) for details
"""

# For reading configuration from a JSON file
import json

# For validating organization and project ids
import re

# For the current time in UTC
from datetime import datetime, timezone

# Import required classes from fivetran_connector_sdk
from fivetran_connector_sdk import Connector

# For the setup form and the result type returned by its setup test
from fivetran_connector_sdk import ConfigurationForm, Test

# For enabling Logs in your connector code
from fivetran_connector_sdk import Logging as log

# For supporting Data operations like upsert(), update(), delete() and checkpoint()
from fivetran_connector_sdk import Operations as op

# The paced, retrying client for the Neon management API
import neon_client

# Consumption history: the tables a connection writes and the windowed read of each
from consumption import (
    HOURLY_RETENTION_HOURS,
    MAX_DAILY_LOOKBACK_DAYS,
    consumption_tables,
    sync_consumption,
)

# A project's operations, read newest first
from operation_log import sync_operations

# The setup form's field layout, kept in its own module so the connector stays readable
from setup_form import build_form

# Projects, branches and endpoints, read in full and written when changed
from snapshots import sync_branches, sync_endpoints, sync_projects

# The state keys' setup and the checkpoint
from sync_state import prepare_state, save_state

# Every destination table, and the two written only when hourly consumption is on
from neon_tables import HOURLY_TABLES, TABLE_CONFIG

# Counts of values and projects a sync could not use, and the error for a record that cannot be keyed
from transforms import RecordLayoutError, RowIssues

# Organization and project ids are lowercase letters, digits and hyphens, at most 60 characters
__ID_PATTERN = re.compile(r"[a-z0-9-]{1,60}\Z")
# An API key is sent in a request header, which carries printable ASCII without spaces
__API_KEY_PATTERN = re.compile(r"[\x21-\x7e]+\Z")

# Configuration defaults and limits
__DEFAULT_SYNC_HOURLY_CONSUMPTION = "false"
__BOOLEAN_VALUES = {"true": True, "false": False}
__DEFAULT_CONSUMPTION_LOOKBACK_DAYS = MAX_DAILY_LOOKBACK_DAYS
__DEFAULT_MAX_WINDOWS_PER_SYNC = 20
__MAX_WINDOWS_PER_SYNC_CEILING = 100

# Every checkpoint writes the whole state, which grows with the number of projects. With fewer projects than
# this, the state is checkpointed after each one; from this many, after every second one; from twice as many,
# after every third; and so on.
__PROJECTS_PER_CHECKPOINT_STEP = 100
# A project whose own lists fail is held until the other projects are read. This many failed projects in a row
# mean the API is failing, not one project, so the sync stops there instead of retrying through the rest.
__MAX_PROJECT_FAILURES_IN_A_ROW = 3
# Statuses that are about the key or the account, never about one project
__ACCOUNT_WIDE_STATUSES = (401, 403, 429)


def _is_placeholder(value) -> bool:
    """
    Check for an unset value or an unedited angle-bracket placeholder.

    Args:
        value: the configuration value to check

    Returns:
        True when the value is missing, empty, or a <PLACEHOLDER> string
    """
    if value is None:
        return True
    if not isinstance(value, str):
        return False
    stripped = value.strip()
    return not stripped or (stripped.startswith("<") and stripped.endswith(">"))


def _optional_str(configuration: dict, key: str, default: str) -> str:
    """
    Read an optional setting, treating a missing, blank or placeholder value as unset.

    Args:
        configuration: a dictionary that holds the configuration settings for the connector.
        key: the configuration key to read
        default: the value to use when the key is unset

    Returns:
        The configured value as a stripped string, or the default
    """
    value = configuration.get(key)
    if _is_placeholder(value):
        return default
    return str(value).strip()


def _required_str(configuration: dict, key: str) -> str:
    """
    Read a required setting.

    Args:
        configuration: a dictionary that holds the configuration settings for the connector.
        key: the configuration key to read

    Returns:
        The configured value as a stripped string

    Raises:
        ValueError: if the key is missing, blank, not a string, or still a placeholder
    """
    value = configuration.get(key)
    if _is_placeholder(value) or not isinstance(value, str):
        raise ValueError(f"Missing required configuration value: {key}")
    return value.strip()


def parse_api_key_config(value: str) -> str:
    """
    Check the API key's characters. The message never repeats the key.

    Args:
        value: the configured text

    Returns:
        The API key

    Raises:
        ValueError: if the key holds a space or a character outside printable ASCII, such as an invisible
            character picked up when the key was pasted
    """
    if not __API_KEY_PATTERN.match(value):
        raise ValueError(
            "api_key must not contain spaces or characters outside printable ASCII; copy the key again"
        )
    return value


def parse_org_id_config(value: str) -> str:
    """
    Check the organization id.

    Args:
        value: the configured text

    Returns:
        The organization id

    Raises:
        ValueError: if the value is not shaped like a Neon id
    """
    if not __ID_PATTERN.match(value):
        raise ValueError(
            "org_id must be a Neon organization ID: lowercase letters, digits and hyphens"
        )
    return value


def parse_project_ids_config(value: str) -> list:
    """
    Parse the optional comma-separated project ids.

    Args:
        value: such as "example-project-12345678,other-project-87654321", or an empty string

    Returns:
        The project ids in the order given, without duplicates; an empty list means every project

    Raises:
        ValueError: if an entry is not shaped like a Neon id
    """
    project_ids = []
    for part in value.split(","):
        project_id = part.strip()
        if not project_id:
            continue
        if not __ID_PATTERN.match(project_id):
            raise ValueError(
                "project_ids must be comma-separated Neon project IDs: lowercase letters, digits "
                "and hyphens"
            )
        if project_id not in project_ids:
            project_ids.append(project_id)
    return project_ids


def parse_bool_config(key: str, value: str) -> bool:
    """
    Parse a true or false setting.

    Args:
        key: the configuration key, for the error message
        value: the configured text

    Returns:
        The boolean

    Raises:
        ValueError: if the value is anything other than true or false
    """
    normalized = value.strip().casefold()
    if normalized not in __BOOLEAN_VALUES:
        raise ValueError(f"{key} must be true or false")
    return __BOOLEAN_VALUES[normalized]


def parse_positive_int_config(key: str, value: str, ceiling: int) -> int:
    """
    Parse a positive whole number with a ceiling.

    Args:
        key: the configuration key, for the error message
        value: the configured text
        ceiling: the largest value allowed

    Returns:
        The number

    Raises:
        ValueError: if the value is not a whole number between 1 and the ceiling
    """
    # int() also reads digits from other scripts, a sign, underscores and spaces, so only ASCII digits are accepted
    try:
        if not (value.isascii() and value.isdecimal()):
            raise ValueError(value)
        number = int(value)
    except ValueError as e:
        raise ValueError(f"{key} must be a whole number") from e
    if number <= 0 or number > ceiling:
        raise ValueError(f"{key} must be between 1 and {ceiling}")
    return number


def validate_configuration(configuration: dict) -> dict:
    """
    Validate the configuration dictionary to ensure all required parameters are present and valid.

    api_key and org_id are required. Every other setting is optional; a missing, blank or placeholder value
    takes its default.

    Args:
        configuration: a dictionary that holds the configuration settings for the connector.

    Returns:
        The parsed settings

    Raises:
        ValueError: if any configuration parameter is missing or invalid.
    """
    return {
        "api_key": parse_api_key_config(_required_str(configuration, "api_key")),
        "org_id": parse_org_id_config(_required_str(configuration, "org_id")),
        "project_ids": parse_project_ids_config(_optional_str(configuration, "project_ids", "")),
        "sync_hourly_consumption": parse_bool_config(
            "sync_hourly_consumption",
            _optional_str(
                configuration, "sync_hourly_consumption", __DEFAULT_SYNC_HOURLY_CONSUMPTION
            ),
        ),
        "consumption_lookback_days": parse_positive_int_config(
            "consumption_lookback_days",
            _optional_str(
                configuration,
                "consumption_lookback_days",
                str(__DEFAULT_CONSUMPTION_LOOKBACK_DAYS),
            ),
            MAX_DAILY_LOOKBACK_DAYS,
        ),
        "max_windows_per_sync": parse_positive_int_config(
            "max_windows_per_sync",
            _optional_str(
                configuration, "max_windows_per_sync", str(__DEFAULT_MAX_WINDOWS_PER_SYNC)
            ),
            __MAX_WINDOWS_PER_SYNC_CEILING,
        ),
    }


def schema(configuration: dict):
    """
    Define the schema function which lets you configure the schema your connector delivers.
    See the technical reference documentation for more details on the schema function:
    https://fivetran.com/docs/connector-sdk/technical-reference/connector-sdk-methods#schema
    Args:
        configuration: a dictionary that holds the configuration settings for the connector.
    """
    # The two hourly tables are declared only when the connection writes them
    hourly = parse_bool_config(
        "sync_hourly_consumption",
        _optional_str(configuration, "sync_hourly_consumption", __DEFAULT_SYNC_HOURLY_CONSUMPTION),
    )
    return [
        {"table": table_name, "primary_key": config["primary_key"], "columns": config["columns"]}
        for table_name, config in TABLE_CONFIG.items()
        if hourly or table_name not in HOURLY_TABLES
    ]


def get_current_time() -> datetime:
    """
    Return the current time in UTC, the time zone of every timestamp the API returns.

    Returns:
        The current UTC time
    """
    return datetime.now(timezone.utc)


def sync_project(client, project_id: str, state: dict, now: datetime, issues: RowIssues, counts):
    """
    Sync one project's branches, endpoints and operations.

    A project deleted after the project list was read answers HTTP 404. The rest of the project is skipped and
    it is counted for a dashboard warning; the next sync no longer finds it in the project list and marks its
    rows deleted.

    Args:
        client: the paced session
        project_id: the project id
        state: the sync state, updated in place
        now: the time the sync started
        issues: counts of values and projects the sync could not use
        counts: rows written and deleted per table, updated in place
    """
    try:
        sync_branches(client, project_id, state, issues, counts)
        sync_endpoints(client, project_id, state, issues, counts)
        sync_operations(client, project_id, state, now, issues, counts)
    except neon_client.NeonNotFoundError:
        log.warning(f"Project {project_id} was listed and then not found; skipped for this sync")
        issues.projects_not_found += 1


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
    log.warning("Example: Source Examples : Neon Platform")

    settings = validate_configuration(configuration)
    prepare_state(state)
    now = get_current_time()
    client = neon_client.NeonClient(settings["api_key"])
    issues = RowIssues()
    counts = {}

    try:
        project_ids, project_list_is_complete = sync_projects(
            client, settings, state, issues, counts
        )
        save_state(state, issues)

        # Consumption is read before the projects' own lists, because the API keeps it for the shortest time
        # and a failure further on must not delay it. A consumption table that fails is held until the other
        # tables and those lists are synced, so it does not delay them either. The first failure is raised
        # at the end.
        consumption_failure = None
        for spec in consumption_tables(settings):
            try:
                # The time is taken again for each table: after a sync passes midnight UTC, the first day of a
                # range counted from the time the sync started is a day the API no longer returns
                sync_consumption(
                    client,
                    spec,
                    settings,
                    project_ids,
                    state,
                    get_current_time(),
                    issues,
                    counts,
                    project_list_is_complete,
                )
            except neon_client.ConsumptionUnavailableError:
                # The plan refusal is not an empty result: nothing is written and the table's saved position
                # stays where it was
                message = (
                    f"{spec['table']} was not synced: the organization's Neon plan does not include this "
                    "consumption history endpoint."
                )
                log.warning(message)
                op.warning(message)
            except (neon_client.NeonApiError, RecordLayoutError) as e:
                log.warning(
                    f"{spec['table']} failed and the sync fails after the project lists are read: {e}"
                )
                if consumption_failure is None:
                    consumption_failure = e

        # A project whose branches, endpoints or operations cannot be read is held the same way, so one
        # project that keeps failing does not stop the projects listed after it on every sync
        project_failure = None
        failures_in_a_row = 0
        checkpoint_every = 1 + len(project_ids) // __PROJECTS_PER_CHECKPOINT_STEP
        for position, project_id in enumerate(project_ids, start=1):
            try:
                sync_project(client, project_id, state, now, issues, counts)
                failures_in_a_row = 0
            except (neon_client.NeonApiError, RecordLayoutError) as e:
                if getattr(e, "status_code", None) in __ACCOUNT_WIDE_STATUSES:
                    # A refused key or a rate limit is not about this project, so the next one would fail too
                    raise
                log.warning(
                    f"Project {project_id} failed and the sync fails after the other projects are read: {e}"
                )
                if project_failure is None:
                    project_failure = e
                failures_in_a_row += 1
                if failures_in_a_row >= __MAX_PROJECT_FAILURES_IN_A_ROW:
                    break
            if position % checkpoint_every == 0 and position < len(project_ids):
                save_state(state, issues)

        save_state(state, issues)
        if consumption_failure is not None:
            raise consumption_failure
        if project_failure is not None:
            raise project_failure

        summary = ", ".join(f"{name} {count}" for name, count in sorted(counts.items()))
        if not summary:
            summary = "no changed rows"
        log.info(f"Sync complete in {client.request_count} request(s): {summary}")
    finally:
        client.close()


def verify_api_access(configuration: dict):
    """
    Setup test: validate the configuration and read the first page of the organization's project list.

    Args:
        configuration: a dictionary that holds the configuration settings for the connector.

    Returns:
        Test().success() or Test().failure(reason)
    """
    test = Test()
    try:
        settings = validate_configuration(configuration)
    except ValueError as e:
        return test.failure(str(e))
    client = neon_client.NeonClient(settings["api_key"])
    try:
        neon_client.fetch_projects_page(client, settings["org_id"])
    except neon_client.NeonApiError as e:
        return test.failure(f"The Neon API could not be read: {e}")
    finally:
        client.close()
    return test.success()


def configuration_form() -> ConfigurationForm:
    """
    Declare the setup form Fivetran renders for this connector and the setup test it can run.

    The field layout lives in setup_form.py; this function supplies the defaults and the setup test, which needs
    the connector's own validation code.

    Returns:
        ConfigurationForm with one field per configuration key and one setup test
    """
    return build_form(
        defaults={
            "consumption_lookback_days": __DEFAULT_CONSUMPTION_LOOKBACK_DAYS,
            "max_windows_per_sync": __DEFAULT_MAX_WINDOWS_PER_SYNC,
            "hourly_retention_hours": HOURLY_RETENTION_HOURS,
        },
        tests=[("Read the organization's projects from the Neon API", verify_api_access)],
    )


# Create the connector object using the schema and update functions
connector = Connector(update=update, schema=schema, configuration_form=configuration_form)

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
