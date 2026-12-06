"""
Vercel Platform connector - Syncs one Vercel team from the Vercel REST API: the team, its projects with their cron
jobs and domains, the team's domains, its deployments and activity events, and its daily billing charges in the
FinOps Foundation's FOCUS format.

Projects, cron jobs and domains are read in full on every sync and marked deleted when the API stops listing
them. Deployments and events are read newest first back to the newest one already synced. Billing charges are
read one day at a time, and each sync reads the most recent days again.

See the Technical Reference documentation (https://fivetran.com/docs/connector-sdk/technical-reference)
and the Best Practices documentation (https://fivetran.com/docs/connector-sdk#connectordevelopmentbestpractices) for details
"""

# For reading configuration from a JSON file
import json

# For validating team and project ids
import re

# For the current time in UTC
from datetime import datetime, timedelta, timezone

# Import required classes from fivetran_connector_sdk
from fivetran_connector_sdk import Connector

# For the setup form and the result type returned by its setup test
from fivetran_connector_sdk import ConfigurationForm, Test

# For enabling Logs in your connector code
from fivetran_connector_sdk import Logging as log

# The paced, retrying client for the Vercel REST API
import vercel_client

# Billing charges, one day at a time
from billing import billing_today, sync_billing

# Deployments and events, newest first
from history import sync_deployments, sync_events

# The team, projects with their cron jobs and domains, and the team's domains
from inventory import read_team, sync_domains, sync_projects, sync_team

# The setup form's field layout, kept in its own module so the connector stays readable
from setup_form import build_form

# The state keys' setup and the checkpoint
from sync_state import prepare_state, save_state

# Every destination table
from vercel_tables import TABLE_CONFIG

# Row building: the counts of values a sync could not use, and the error for a record that cannot be keyed
import transforms

# Team ids are team_ followed by letters and digits; project ids are prj_ followed by letters and digits
__TEAM_ID_PATTERN = re.compile(r"team_[A-Za-z0-9]{1,64}\Z")
__PROJECT_ID_PATTERN = re.compile(r"prj_[A-Za-z0-9]{1,64}\Z")
# A token is sent in a request header, which carries printable ASCII without spaces
__API_TOKEN_PATTERN = re.compile(r"[\x21-\x7e]+\Z")

# Configuration defaults and limits
__BOOLEAN_VALUES = {"true": True, "false": False}
__DEFAULT_INCLUDE_EVENT_TEXT = "false"
__DEFAULT_DEPLOYMENT_HISTORY_DAYS = 90
__MAX_DEPLOYMENT_HISTORY_DAYS = 3650
__DEFAULT_DEPLOYMENT_LOOKBACK_HOURS = 24
__MAX_DEPLOYMENT_LOOKBACK_HOURS = 720
__DEFAULT_BILLING_HISTORY_DAYS = 90
# The billing endpoint answers one year at most, and keeps no older charges
__MAX_BILLING_HISTORY_DAYS = 365
__DEFAULT_BILLING_LOOKBACK_DAYS = 7
__MAX_BILLING_LOOKBACK_DAYS = 60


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


def parse_api_token_config(value: str) -> str:
    """
    Check the token's characters. The message never repeats the token.

    Args:
        value: the configured text

    Returns:
        The token

    Raises:
        ValueError: if the token holds a space or a character outside printable ASCII, such as an invisible
            character picked up when it was pasted
    """
    if not __API_TOKEN_PATTERN.match(value):
        raise ValueError(
            "api_token must not contain spaces or characters outside printable ASCII; copy the token again"
        )
    return value


def parse_team_id_config(value: str):
    """
    Check the optional team id.

    Args:
        value: the configured text, or an empty string

    Returns:
        The team id, or None when it is not set

    Raises:
        ValueError: if the value is not shaped like a Vercel team id
    """
    if not value:
        return None
    if not __TEAM_ID_PATTERN.match(value):
        raise ValueError("team_id must be a Vercel team ID: team_ followed by letters and digits")
    return value


def parse_project_ids_config(value: str) -> list:
    """
    Parse the optional comma-separated project ids.

    Args:
        value: such as "prj_exampleProjectId01,prj_exampleProjectId02", or an empty string

    Returns:
        The project ids in the order given, without duplicates; an empty list means every project

    Raises:
        ValueError: if an entry is not shaped like a Vercel project id
    """
    project_ids = []
    for part in value.split(","):
        project_id = part.strip()
        if not project_id:
            continue
        if not __PROJECT_ID_PATTERN.match(project_id):
            raise ValueError(
                "project_ids must be comma-separated Vercel project IDs: prj_ followed by letters and digits"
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


def _bounded(configuration: dict, key: str, default: int, ceiling: int) -> int:
    """
    Read an optional positive whole number.

    Args:
        configuration: a dictionary that holds the configuration settings for the connector.
        key: the configuration key
        default: the value when the key is unset
        ceiling: the largest value allowed

    Returns:
        The number
    """
    return parse_positive_int_config(key, _optional_str(configuration, key, str(default)), ceiling)


def validate_configuration(configuration: dict) -> dict:
    """
    Validate the configuration dictionary to ensure all required parameters are present and valid.

    api_token is required. Every other setting is optional; a missing, blank or placeholder value takes its
    default.

    Args:
        configuration: a dictionary that holds the configuration settings for the connector.

    Returns:
        The parsed settings

    Raises:
        ValueError: if any configuration parameter is missing or invalid.
    """
    return {
        "api_token": parse_api_token_config(_required_str(configuration, "api_token")),
        "team_id": parse_team_id_config(_optional_str(configuration, "team_id", "")),
        "project_ids": parse_project_ids_config(_optional_str(configuration, "project_ids", "")),
        "deployment_history_days": _bounded(
            configuration,
            "deployment_history_days",
            __DEFAULT_DEPLOYMENT_HISTORY_DAYS,
            __MAX_DEPLOYMENT_HISTORY_DAYS,
        ),
        "deployment_lookback_hours": _bounded(
            configuration,
            "deployment_lookback_hours",
            __DEFAULT_DEPLOYMENT_LOOKBACK_HOURS,
            __MAX_DEPLOYMENT_LOOKBACK_HOURS,
        ),
        "billing_history_days": _bounded(
            configuration,
            "billing_history_days",
            __DEFAULT_BILLING_HISTORY_DAYS,
            __MAX_BILLING_HISTORY_DAYS,
        ),
        "billing_lookback_days": _bounded(
            configuration,
            "billing_lookback_days",
            __DEFAULT_BILLING_LOOKBACK_DAYS,
            __MAX_BILLING_LOOKBACK_DAYS,
        ),
        "include_event_text": parse_bool_config(
            "include_event_text",
            _optional_str(configuration, "include_event_text", __DEFAULT_INCLUDE_EVENT_TEXT),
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
    return [
        {
            "table": table_name,
            "primary_key": config["primary_key"],
            "columns": config["columns"],
        }
        for table_name, config in TABLE_CONFIG.items()
    ]


def get_current_time() -> datetime:
    """
    Return the current time in UTC.

    Returns:
        The current UTC time
    """
    return datetime.now(timezone.utc)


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
    log.warning("Example: Source Examples : Vercel Platform")

    settings = validate_configuration(configuration)
    prepare_state(state)
    now = get_current_time()
    client = vercel_client.VercelClient(settings["api_token"], settings["team_id"])
    issues = transforms.RowIssues()
    counts = {}

    try:
        sync_team(client, settings, issues, counts)
        sync_projects(client, settings, state, issues, counts)
        save_state(state, issues)
        sync_domains(client, state, issues, counts)
        save_state(state, issues)
        now_ms = int(now.timestamp() * 1000)
        sync_deployments(client, settings, state, now_ms, issues, counts)
        sync_events(client, settings, state, now_ms, issues, counts)
        sync_billing(client, settings, state, now, issues, counts)
    except (vercel_client.VercelApiError, transforms.RecordLayoutError):
        # Every row written before the failure is in the saved delete-tracking keys, so this checkpoint keeps
        # them: a row written and then deleted at the source before the next complete sync is still marked deleted
        save_state(state, issues)
        raise
    finally:
        client.close()

    save_state(state, issues)
    summary = ", ".join(f"{name} {count}" for name, count in sorted(counts.items()))
    log.info(f"Sync complete in {client.request_count} request(s): {summary or 'no rows'}")


def verify_api_access(configuration: dict):
    """
    Setup test: validate the configuration and read the team, its domains, its billing charges and, without
    project_ids, its events. Each of these needs a token scoped to the whole team.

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
    client = vercel_client.VercelClient(settings["api_token"], settings["team_id"])
    try:
        read_team(client, settings)
        vercel_client.fetch_domains_page(client)
        today = billing_today(get_current_time())
        # The rows arrive as they are read, so asking for the first one sends the request
        next(
            vercel_client.fetch_billing_charges(
                client, today.isoformat(), (today + timedelta(days=1)).isoformat()
            ),
            None,
        )
        if settings["project_ids"]:
            missing = missing_projects(client, settings["project_ids"])
            if missing:
                return test.failure(
                    f"The team has no project with ID {', '.join(missing)}. Project IDs are case-sensitive."
                )
        else:
            vercel_client.fetch_events_page(client)
    except (vercel_client.VercelApiError, transforms.RecordLayoutError) as e:
        return test.failure(f"The Vercel API could not be read: {e}")
    finally:
        client.close()
    return test.success()


def missing_projects(client, project_ids: list) -> list:
    """
    Read the whole project list and find the configured project ids it does not hold.

    Args:
        client: the paced session
        project_ids: the configured project ids

    Returns:
        The configured ids the team does not list, in the order given
    """
    listed = set()
    cursor = None
    while True:
        rows, cursor = vercel_client.fetch_projects_page(client, cursor)
        listed.update(transforms.project_id_of(raw) for raw in rows)
        if cursor is None:
            return [project_id for project_id in project_ids if project_id not in listed]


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
            "deployment_history_days": __DEFAULT_DEPLOYMENT_HISTORY_DAYS,
            "max_deployment_history_days": __MAX_DEPLOYMENT_HISTORY_DAYS,
            "deployment_lookback_hours": __DEFAULT_DEPLOYMENT_LOOKBACK_HOURS,
            "max_deployment_lookback_hours": __MAX_DEPLOYMENT_LOOKBACK_HOURS,
            "billing_history_days": __DEFAULT_BILLING_HISTORY_DAYS,
            "max_billing_history_days": __MAX_BILLING_HISTORY_DAYS,
            "billing_lookback_days": __DEFAULT_BILLING_LOOKBACK_DAYS,
            "max_billing_lookback_days": __MAX_BILLING_LOOKBACK_DAYS,
        },
        tests=[("Read the team, its domains and its billing charges", verify_api_access)],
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
