"""Row building for the Vercel Platform connector: one function per table, plus the value coercers they share.

Every builder returns exactly the columns vercel_tables.TABLE_CONFIG declares for its table, read from an explicit
list of fields. Fields the API sends that hold personal data or secrets (emails, names, usernames, commit
messages, environment variable values, protection bypass secrets, billing addresses) are never read.

A value of the wrong type is written as null and counted in RowIssues, which the connector reports on the Fivetran
dashboard. A record without its primary key raises RecordLayoutError, because a row that cannot be keyed cannot be
written and skipping it would look like the record was deleted.
"""

# For the billing charge key and its hash
import hashlib

# For refusing infinity and NaN in a number column
import math

# For reading the fraction of a second in an API timestamp
import re

# For parsing API timestamps and converting them to UTC
from datetime import datetime, timezone

# Every destination table's columns, and the billing fields each column is read from
from vercel_tables import (
    BILLING_CHARGE_TABLE,
    BILLING_NUMBER_FIELDS,
    BILLING_TEXT_FIELDS,
    BILLING_TIME_FIELDS,
    DEPLOYMENT_TABLE,
    DOMAIN_TABLE,
    EVENT_TABLE,
    PROJECT_CRON_JOB_TABLE,
    PROJECT_DOMAIN_TABLE,
    PROJECT_TABLE,
    TABLE_CONFIG,
    TEAM_TABLE,
)

__TIMESTAMP_FORMAT = "%Y-%m-%dT%H:%M:%SZ"
__TIMESTAMP_FORMAT_WITH_FRACTION = "%Y-%m-%dT%H:%M:%S.%fZ"
# The fraction of a second in an RFC 3339 timestamp, which may have any number of digits
__FRACTION_PATTERN = re.compile(r"\.(\d+)")
# A whole number sent as text: ASCII digits with at most one leading minus sign
__WHOLE_NUMBER_PATTERN = re.compile(r"-?[0-9]+\Z")
# The range of a LONG column
__MIN_LONG = -(2**63)
__MAX_LONG = 2**63 - 1
__MILLISECONDS_PER_SECOND = 1000
# A time in milliseconds is usable after 1970 and before the year 3000, a range every datetime conversion holds
__MAX_MILLISECONDS = 32_503_680_000_000
# The fields that together identify one billing charge. Vercel documents no key for a charge row; the first seven
# were unique across every row of a 45-day read, and RegionId and Tags.ProjectId can be null. ChargeClass keeps a
# FOCUS correction row apart from the charge it corrects.
__CHARGE_KEY_FIELDS = (
    "SubAccountId",
    "ChargePeriodStart",
    "SkuId",
    "SkuPriceId",
    "RegionId",
    "ProjectId",
    "ChargeCategory",
    "ChargeClass",
)
# Separates the key parts before hashing; it cannot occur in any of them
__CHARGE_KEY_SEPARATOR = "\x1f"
# The commit fields of a deployment's meta, by the Git provider that sets them
__COMMIT_FIELDS = {
    "commit_sha": ("githubCommitSha", "gitlabCommitSha", "bitbucketCommitSha"),
    "commit_ref": ("githubCommitRef", "gitlabCommitRef", "bitbucketCommitRef"),
    "commit_repo": ("githubCommitRepo", "gitlabProjectName", "bitbucketRepoName"),
}


class RecordLayoutError(RuntimeError):
    """A record lacks a field its row cannot be keyed without, so the sync fails instead of skipping it."""


class RowIssues:
    """Counts of values and projects a sync could not use, reported once per checkpoint."""

    def __init__(self):
        """Start every count at zero."""
        self.clear()

    def clear(self):
        """Reset every count after it has been reported."""
        self.unusable_values = 0
        self.projects_not_found = 0
        self.cron_definitions_skipped = 0
        self.projects_not_listed = 0
        self.deployment_projects_not_found = 0
        self.projects_unconfirmed = 0
        self.charges_repeated = 0
        self.reads_ended_unconfirmed = 0


def _count(issues):
    """
    Count one value that was written as null.

    Args:
        issues: the counts to update, or None when the caller does not track them
    """
    if issues is not None:
        issues.unusable_values += 1


def as_int(value, issues=None):
    """
    Coerce a value to a whole number.

    Args:
        value: the API value
        issues: counts of values the sync could not use

    Returns:
        The int, or None when the value is missing, is not a whole number, or does not fit a LONG column. A JSON
        true or false is not a number.
    """
    if value is None:
        return None
    number = None
    if isinstance(value, bool):
        pass
    elif isinstance(value, int):
        number = value
    elif isinstance(value, float) and value.is_integer():
        number = int(value)
    elif isinstance(value, str) and __WHOLE_NUMBER_PATTERN.match(value):
        try:
            number = int(value)
        except ValueError:
            # int() refuses a digit string longer than the interpreter's limit
            pass
    if number is not None and __MIN_LONG <= number <= __MAX_LONG:
        return number
    _count(issues)
    return None


def as_float(value, issues=None):
    """
    Coerce a value to a number that may have a fraction. Billing costs arrive as 3 on one row and 0.25 on the next.

    Args:
        value: the API value
        issues: counts of values the sync could not use

    Returns:
        The float, or None when the value is missing, is not a number, or is too large for a float. A JSON
        true or false is not a number.
    """
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        _count(issues)
        return None
    try:
        number = float(value)
    except OverflowError:
        # A whole number too large for a float
        number = math.inf
    if not math.isfinite(number):
        _count(issues)
        return None
    # -0.0 and 0.0 are one value; adding 0.0 writes both as 0.0
    return number + 0.0


def as_bool(value, issues=None):
    """
    Read a JSON boolean.

    Args:
        value: the API value
        issues: counts of values the sync could not use

    Returns:
        True or False, or None when the value is missing or is not a boolean
    """
    if value is None or isinstance(value, bool):
        return value
    _count(issues)
    return None


def as_str(value, issues=None):
    """
    Read a JSON string.

    Args:
        value: the API value
        issues: counts of values the sync could not use

    Returns:
        The string, or None when the value is missing or is not a string
    """
    if value is None or isinstance(value, str):
        return value
    _count(issues)
    return None


def as_id_text(value, issues=None):
    """
    Read an id that a source sends as a number for some records and as text for others, such as a repository
    id (a number for GitHub and GitLab, a UUID for Bitbucket).

    Args:
        value: the API value
        issues: counts of values the sync could not use

    Returns:
        The id as text, or None when the value is missing or is neither a whole number nor text
    """
    if value is None:
        return None
    if isinstance(value, str):
        return value
    number = as_int(value, issues)
    return None if number is None else str(number)


def domain_id_of(raw: dict) -> str:
    """
    Read a team domain's id without building its row.

    Args:
        raw: a domain from /v5/domains

    Returns:
        The id

    Raises:
        RecordLayoutError: if the id is missing, empty or not a string
    """
    return _require_id(raw, "id", "a domain")


def project_id_of(raw: dict) -> str:
    """
    Read a project's id without building its row.

    Args:
        raw: a project from /v10/projects

    Returns:
        The id

    Raises:
        RecordLayoutError: if the id is missing, empty or not a string
    """
    return _require_id(raw, "id", "a project")


def _format(moment: datetime) -> str:
    """
    Format a UTC datetime the way every timestamp column is written.

    Args:
        moment: an aware datetime in UTC

    Returns:
        YYYY-MM-DDTHH:MM:SSZ, with six fraction digits when the time has a fraction
    """
    if moment.microsecond:
        return moment.strftime(__TIMESTAMP_FORMAT_WITH_FRACTION)
    return moment.strftime(__TIMESTAMP_FORMAT)


def _parse_rfc3339(value):
    """
    Parse an RFC 3339 timestamp, as the billing endpoint sends them, to an aware UTC datetime.

    Args:
        value: text such as 2026-01-15T08:00:00.000Z

    Returns:
        The time in UTC, or None when the value is not a timestamp with a time zone, or falls outside the years a
        datetime can hold
    """
    # datetime.fromisoformat reads exactly six fraction digits on every supported Python version
    text = __FRACTION_PATTERN.sub(lambda m: "." + m.group(1)[:6].ljust(6, "0"), value.strip(), 1)
    if text.endswith(("Z", "z")):
        text = text[:-1] + "+00:00"
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError:
        return None
    if parsed.tzinfo is None:
        return None
    try:
        return parsed.astimezone(timezone.utc)
    except OverflowError:
        return None


def parse_timestamp(value, issues=None):
    """
    Normalize an RFC 3339 timestamp, as the billing endpoint sends them, to UTC.

    Args:
        value: the API value, such as 2026-01-15T08:00:00.000Z
        issues: counts of values the sync could not use

    Returns:
        The UTC time as YYYY-MM-DDTHH:MM:SSZ, with six fraction digits when the source has a non-zero fraction,
        or None when the value is missing or is not a timestamp with a time zone
    """
    if value is None:
        return None
    if not isinstance(value, str):
        _count(issues)
        return None
    parsed = _parse_rfc3339(value)
    if parsed is None:
        _count(issues)
        return None
    return _format(parsed)


def _charge_start_key(value: str):
    """
    Write a charge's start time the one way charge_id hashes it.

    Args:
        value: ChargePeriodStart as the API sent it

    Returns:
        The UTC time as YYYY-MM-DDTHH:MM:SS.mmmZ, the form the API sends today, so the key of a charge stays
        the same whatever form the API sends later (six fraction digits when the time has a part of a
        millisecond); None when the value is not a timestamp with a time zone
    """
    parsed = _parse_rfc3339(value)
    if parsed is None:
        return None
    if parsed.microsecond % 1000:
        return parsed.strftime(__TIMESTAMP_FORMAT_WITH_FRACTION)
    return parsed.strftime("%Y-%m-%dT%H:%M:%S.") + f"{parsed.microsecond // 1000:03d}Z"


def ms_timestamp(value, issues=None):
    """
    Convert a Unix time in milliseconds, the form most Vercel endpoints use, to a UTC timestamp.

    Args:
        value: the API value, such as 1767225600000
        issues: counts of values the sync could not use

    Returns:
        The UTC time as YYYY-MM-DDTHH:MM:SSZ, with six fraction digits when the time has milliseconds, or None.
        None is not counted for a missing value or zero, which means the time is not set. It is counted for a
        value that is not a whole number, or that falls before 1970 or in or after the year 3000.
    """
    milliseconds = as_int(value, issues)
    if milliseconds is None or milliseconds == 0:
        # Zero is the API's way of saying a time is not set, like a missing value
        return None
    if not _usable_ms(milliseconds):
        _count(issues)
        return None
    moment = datetime.fromtimestamp(milliseconds / __MILLISECONDS_PER_SECOND, tz=timezone.utc)
    return _format(moment)


def _usable_ms(milliseconds: int) -> bool:
    """
    Tell whether a time in Unix milliseconds is one a Vercel record can have.

    Args:
        milliseconds: the time

    Returns:
        True after 1970 and before the year 3000
    """
    return 0 < milliseconds < __MAX_MILLISECONDS


def creation_ms(raw: dict, *fields: str):
    """
    Read a record's creation time from the first of several fields that holds a usable one.

    Args:
        raw: the API record
        *fields: the fields to try, in order, such as "created" and then "createdAt" for a deployment

    Returns:
        The time in Unix milliseconds, or None when no field holds a whole number after 1970 and before 3000
    """
    for field in fields:
        value = as_int(raw.get(field))
        if value is not None and _usable_ms(value):
            return value
    return None


def _creation_timestamp(raw: dict, fields: tuple, issues, created_ms=None):
    """
    Convert a record's creation time for its created_at column. Every record has one, so it is counted when no
    field supplies a usable one, including when the fields are missing or zero.

    Args:
        raw: the API record
        fields: the fields to try, in order
        issues: counts of values the sync could not use
        created_ms: the creation time the caller already read with creation_ms(), or None to read it here

    Returns:
        The UTC timestamp, or None
    """
    milliseconds = created_ms if created_ms is not None else creation_ms(raw, *fields)
    if milliseconds is None:
        _count(issues)
        return None
    return ms_timestamp(milliseconds, issues)


def _mapping(value) -> dict:
    """
    Read a nested object, treating a missing value, an explicit null or a value of another type as empty.

    Args:
        value: the API value

    Returns:
        The dictionary, or an empty one
    """
    return value if isinstance(value, dict) else {}


def _require_id(raw: dict, field: str, what: str) -> str:
    """
    Read an id a row cannot be keyed without.

    Args:
        raw: the API record
        field: the id field
        what: the kind of record, for the error message

    Returns:
        The id

    Raises:
        RecordLayoutError: if the id is missing, empty or not a string
    """
    value = raw.get(field)
    if not isinstance(value, str) or not value.strip():
        raise RecordLayoutError(f"The API returned {what} without a usable {field}")
    return value


def _complete(table: str, values: dict) -> dict:
    """
    Order a row's values by the table's declared columns.

    Args:
        table: the destination table
        values: the row's values by column

    Returns:
        A row with every declared column, in declared order
    """
    return {column: values.get(column) for column in TABLE_CONFIG[table]["columns"]}


def build_team_row(raw: dict, issues=None) -> dict:
    """
    Build a team row from six fields. The team object also carries invite codes and billing contact details,
    which are never read.

    Args:
        raw: a team from /v2/teams
        issues: counts of values the sync could not use

    Returns:
        The row
    """
    return _complete(
        TEAM_TABLE,
        {
            "id": _require_id(raw, "id", "a team"),
            "slug": as_str(raw.get("slug"), issues),
            "name": as_str(raw.get("name"), issues),
            "plan": as_str(_mapping(raw.get("billing")).get("plan"), issues),
            "created_at": ms_timestamp(raw.get("createdAt"), issues),
            "updated_at": ms_timestamp(raw.get("updatedAt"), issues),
        },
    )


def build_project_row(raw: dict, issues=None) -> dict:
    """
    Build a project row. The project object also carries environment variables with their values and protection
    bypass secrets, which are never read.

    Args:
        raw: a project from /v10/projects
        issues: counts of values the sync could not use

    Returns:
        The row
    """
    link = _mapping(raw.get("link"))
    crons = _mapping(raw.get("crons"))
    return _complete(
        PROJECT_TABLE,
        {
            "id": _require_id(raw, "id", "a project"),
            "name": as_str(raw.get("name"), issues),
            "account_id": as_str(raw.get("accountId"), issues),
            "framework": as_str(raw.get("framework"), issues),
            "node_version": as_str(raw.get("nodeVersion"), issues),
            "root_directory": as_str(raw.get("rootDirectory"), issues),
            "output_directory": as_str(raw.get("outputDirectory"), issues),
            "serverless_function_region": as_str(raw.get("serverlessFunctionRegion"), issues),
            "live": as_bool(raw.get("live"), issues),
            "paused": as_bool(raw.get("paused"), issues),
            "git_provider": as_str(link.get("type"), issues),
            "git_repo_id": as_id_text(link.get("repoId"), issues),
            "git_production_branch": as_str(link.get("productionBranch"), issues),
            "crons_deployment_id": as_str(crons.get("deploymentId"), issues),
            "crons_enabled_at": ms_timestamp(crons.get("enabledAt"), issues),
            "crons_disabled_at": ms_timestamp(crons.get("disabledAt"), issues),
            "crons_updated_at": ms_timestamp(crons.get("updatedAt"), issues),
            "created_at": ms_timestamp(raw.get("createdAt"), issues),
            "updated_at": ms_timestamp(raw.get("updatedAt"), issues),
        },
    )


def build_cron_job_rows(raw_project: dict, issues=None) -> tuple:
    """
    Build the cron job rows of one project from its crons.definitions. A definition has no id of its own, so a
    row is keyed by the project, the path and the schedule.

    Args:
        raw_project: a project from /v10/projects
        issues: counts of values the sync could not use

    Returns:
        (one row per definition without duplicates, the path of each definition skipped because it has no path
        or schedule, None for one without a path)

    A crons value that is not an object, or definitions that are not a list, is returned as one skipped
    definition without a path, so none of the project's saved cron jobs is marked deleted.
    """
    project_id = _require_id(raw_project, "id", "a project")
    crons = raw_project.get("crons")
    if crons is None:
        return [], []
    definitions = crons.get("definitions") if isinstance(crons, dict) else None
    if isinstance(crons, dict) and definitions is None:
        return [], []
    # Read as no cron jobs, a malformed value would mark every saved cron job of the project deleted; failing
    # the sync would stop every table after this project. The project's cron jobs are skipped instead, which
    # keeps all of its saved ones (a skipped definition without a path protects them all).
    if not isinstance(definitions, list):
        return [], [None]
    rows = {}
    skipped = []
    for definition in definitions:
        definition = _mapping(definition)
        path = definition.get("path")
        schedule = definition.get("schedule")
        if not isinstance(path, str) or not isinstance(schedule, str) or not path or not schedule:
            skipped.append(path if isinstance(path, str) and path else None)
            continue
        rows[(path, schedule)] = _complete(
            PROJECT_CRON_JOB_TABLE,
            {
                "project_id": project_id,
                "path": path,
                "schedule": schedule,
                "host": as_str(definition.get("host"), issues),
            },
        )
    return list(rows.values()), skipped


def build_project_domain_row(raw: dict, project_id: str, issues=None) -> dict:
    """
    Build a project_domain row.

    Args:
        raw: a domain from /v9/projects/{id}/domains
        project_id: the project the domains were requested for
        issues: counts of values the sync could not use

    Returns:
        The row
    """
    return _complete(
        PROJECT_DOMAIN_TABLE,
        {
            "project_id": project_id,
            "name": _require_id(raw, "name", "a project domain"),
            "apex_name": as_str(raw.get("apexName"), issues),
            "verified": as_bool(raw.get("verified"), issues),
            "redirect": as_str(raw.get("redirect"), issues),
            "redirect_status_code": as_int(raw.get("redirectStatusCode"), issues),
            "git_branch": as_str(raw.get("gitBranch"), issues),
            "custom_environment_id": as_str(raw.get("customEnvironmentId"), issues),
            "created_at": ms_timestamp(raw.get("createdAt"), issues),
            "updated_at": ms_timestamp(raw.get("updatedAt"), issues),
        },
    )


def build_domain_row(raw: dict, issues=None) -> dict:
    """
    Build a domain row. The creator's email and username are never read.

    Args:
        raw: a domain from /v5/domains
        issues: counts of values the sync could not use

    Returns:
        The row
    """
    return _complete(
        DOMAIN_TABLE,
        {
            "id": _require_id(raw, "id", "a domain"),
            "name": as_str(raw.get("name"), issues),
            "service_type": as_str(raw.get("serviceType"), issues),
            "verified": as_bool(raw.get("verified"), issues),
            "renew": as_bool(raw.get("renew"), issues),
            "expires_at": ms_timestamp(raw.get("expiresAt"), issues),
            "bought_at": ms_timestamp(raw.get("boughtAt"), issues),
            "transferred_at": ms_timestamp(raw.get("transferredAt"), issues),
            "created_at": ms_timestamp(raw.get("createdAt"), issues),
        },
    )


def _first_text(meta: dict, fields: tuple, issues):
    """
    Read the first of several provider-specific commit fields that is set.

    Args:
        meta: a deployment's meta object
        fields: the field names to try, in order
        issues: counts of values the sync could not use

    Returns:
        The text, or None when no field is set
    """
    for field in fields:
        if meta.get(field) is not None:
            return as_str(meta.get(field), issues)
    return None


def build_deployment_row(raw: dict, issues=None, created_ms=None) -> dict:
    """
    Build a deployment row. Only the creator's id and the commit sha, ref and repository are read; the commit
    author's name, email and login and the commit message are not.

    Args:
        raw: a deployment from /v7/deployments
        issues: counts of values the sync could not use
        created_ms: its creation time when the caller already read it, which saves reading it twice

    Returns:
        The row
    """
    meta = _mapping(raw.get("meta"))
    return _complete(
        DEPLOYMENT_TABLE,
        {
            "id": _require_id(raw, "uid", "a deployment"),
            "project_id": as_str(raw.get("projectId"), issues),
            "name": as_str(raw.get("name"), issues),
            "url": as_str(raw.get("url"), issues),
            "ready_state": as_str(raw.get("readyState", raw.get("state")), issues),
            "ready_substate": as_str(raw.get("readySubstate"), issues),
            "target": as_str(raw.get("target"), issues),
            "source": as_str(raw.get("source"), issues),
            "type": as_str(raw.get("type"), issues),
            "error_code": as_str(raw.get("errorCode"), issues),
            "checks_state": as_str(raw.get("checksState"), issues),
            "checks_conclusion": as_str(raw.get("checksConclusion"), issues),
            "is_rollback_candidate": as_bool(raw.get("isRollbackCandidate"), issues),
            "creator_id": as_str(_mapping(raw.get("creator")).get("uid"), issues),
            **{
                column: _first_text(meta, fields, issues)
                for column, fields in __COMMIT_FIELDS.items()
            },
            "created_at": _creation_timestamp(raw, ("created", "createdAt"), issues, created_ms),
            "building_at": ms_timestamp(raw.get("buildingAt"), issues),
            "ready_at": ms_timestamp(raw.get("ready"), issues),
        },
    )


def build_event_row(raw: dict, include_text: bool, issues=None, created_ms=None) -> dict:
    """
    Build an event row. The user and principal objects carry emails and usernames, so only their ids are read.

    Args:
        raw: an event from /v3/events
        include_text: whether to keep the event's text, which names people, projects and URLs
        issues: counts of values the sync could not use
        created_ms: its creation time when the caller already read it, which saves reading it twice

    Returns:
        The row
    """
    return _complete(
        EVENT_TABLE,
        {
            "id": _require_id(raw, "id", "an event"),
            "type": as_str(raw.get("type"), issues),
            "user_id": as_str(raw.get("userId"), issues),
            "principal_id": as_str(raw.get("principalId"), issues),
            "text": as_str(raw.get("text"), issues) if include_text else None,
            "created_at": _creation_timestamp(raw, ("createdAt",), issues, created_ms),
        },
    )


def charge_key_parts(raw: dict) -> tuple:
    """
    Read the fields that identify one billing charge.

    Args:
        raw: a FOCUS row from /v1/billing/charges

    Returns:
        The values in a fixed order; Tags.ProjectId stands in for "ProjectId", and ChargePeriodStart is the
        parsed time written one fixed way (refer to _charge_start_key), so a change in how the API writes the
        timestamp keeps every charge's key

    Raises:
        RecordLayoutError: if a part is present and is not text, so two different charges could not share a key
    """
    tags = _mapping(raw.get("Tags"))
    parts = []
    for field in __CHARGE_KEY_FIELDS:
        value = tags.get(field) if field == "ProjectId" else raw.get(field)
        if value is not None and not isinstance(value, str):
            raise RecordLayoutError(f"A billing charge has a {field} that is not text")
        if field == "ChargePeriodStart" and value is not None:
            # A start that is not a timestamp with a time zone keeps its text, as every key did before, so one
            # such row does not stop billing; the column is written as null and counted
            value = _charge_start_key(value) or value
        parts.append(value)
    return tuple(parts)


def charge_id(raw: dict) -> str:
    """
    Hash a billing charge's key. Vercel sends no id for a charge, and two of the key's parts can be null, which a
    destination primary key cannot hold.

    Args:
        raw: a FOCUS row from /v1/billing/charges

    Returns:
        The SHA-256 hex digest of the key parts, with a null part written as an empty field and ChargeClass
        left out when it is null
    """
    *parts, charge_class = charge_key_parts(raw)
    text = __CHARGE_KEY_SEPARATOR.join("" if part is None else part for part in parts)
    # ChargeClass is null on an ordinary charge, which then keeps the key of the seven other parts
    if charge_class is not None:
        text = f"{text}{__CHARGE_KEY_SEPARATOR}{charge_class}"
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def build_billing_charge_row(raw: dict, issues=None) -> dict:
    """
    Build a billing_charge row. BillingAccountName, SubAccountName and Tags.ProjectName repeat the team and
    project tables and are not read.

    Args:
        raw: a FOCUS row from /v1/billing/charges
        issues: counts of values the sync could not use

    Returns:
        The row

    Raises:
        RecordLayoutError: if the row has no ChargePeriodStart or SkuId, which the key cannot do without
    """
    for field in ("ChargePeriodStart", "SkuId"):
        _require_id(raw, field, "a billing charge")
    values = {
        "charge_id": charge_id(raw),
        "project_id": as_str(_mapping(raw.get("Tags")).get("ProjectId"), issues),
    }
    values.update(
        {column: as_str(raw.get(field), issues) for field, column in BILLING_TEXT_FIELDS.items()}
    )
    values.update(
        {
            column: parse_timestamp(raw.get(field), issues)
            for field, column in BILLING_TIME_FIELDS.items()
        }
    )
    values.update(
        {
            column: as_float(raw.get(field), issues)
            for field, column in BILLING_NUMBER_FIELDS.items()
        }
    )
    return _complete(BILLING_CHARGE_TABLE, values)
