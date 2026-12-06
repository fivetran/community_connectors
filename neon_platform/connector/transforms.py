"""Row building for the Neon Platform connector: one function per table, plus the value coercers they share.

Every builder returns exactly the columns neon_tables.TABLE_CONFIG declares for its table. A value of the wrong type
is written as null and counted in RowIssues, which the connector reports on the Fivetran dashboard. A record
without its primary key raises RecordLayoutError, because a row that cannot be keyed cannot be written and
skipping it would look like the record was deleted.
"""

# For fingerprinting a row so an unchanged row is not written again
import hashlib

# For serializing a row before it is fingerprinted
import json

# For refusing infinity and NaN in a number column
import math

# For reading the fraction of a second in an API timestamp
import re

# For parsing API timestamps and converting them to UTC
from datetime import datetime, timezone

# Every destination table's columns, and the metric prefix each consumption source supplies
from neon_tables import (
    BRANCHES_TABLE,
    DEGRADED_SOURCE_METRIC_PREFIXES,
    ENDPOINTS_TABLE,
    OPERATIONS_TABLE,
    PROJECTS_TABLE,
    TABLE_CONFIG,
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
__FINGERPRINT_LENGTH = 16


class RecordLayoutError(RuntimeError):
    """A record lacks a field its row cannot be keyed without, so the sync stops instead of skipping it."""


class RowIssues:
    """Counts of values a sync could not use, reported once per checkpoint."""

    def __init__(self):
        """Start every count at zero."""
        self.unusable_values = 0
        self.projects_not_found = 0

    def clear(self):
        """Reset every count after it has been reported."""
        self.unusable_values = 0
        self.projects_not_found = 0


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
    Coerce a value to a number that may have a fraction, such as a compute unit size of 0.25.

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
    return number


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


def parse_timestamp(value, issues=None):
    """
    Normalize an RFC 3339 timestamp to UTC.

    Args:
        value: the API value, such as 2026-01-15T08:30:00Z
        issues: counts of values the sync could not use

    Returns:
        The UTC time as YYYY-MM-DDTHH:MM:SSZ, with six fraction digits when the source has a fraction, or None
        when the value is missing or is not a timestamp with a time zone
    """
    if value is None:
        return None
    if not isinstance(value, str):
        _count(issues)
        return None
    # datetime.fromisoformat reads exactly six fraction digits on every supported Python version
    text = __FRACTION_PATTERN.sub(lambda m: "." + m.group(1)[:6].ljust(6, "0"), value.strip(), 1)
    if text.endswith(("Z", "z")):
        text = text[:-1] + "+00:00"
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError:
        _count(issues)
        return None
    if parsed.tzinfo is None:
        _count(issues)
        return None
    try:
        parsed = parsed.astimezone(timezone.utc)
    except OverflowError:
        # The UTC time falls outside the years a datetime can hold
        _count(issues)
        return None
    if parsed.microsecond:
        return parsed.strftime(__TIMESTAMP_FORMAT_WITH_FRACTION)
    return parsed.strftime(__TIMESTAMP_FORMAT)


def timestamp_value(text: str) -> datetime:
    """
    Read a timestamp written by parse_timestamp back into a datetime, for comparing two of them.

    Args:
        text: a timestamp in either format parse_timestamp returns

    Returns:
        The UTC datetime
    """
    fmt = __TIMESTAMP_FORMAT_WITH_FRACTION if "." in text else __TIMESTAMP_FORMAT
    return datetime.strptime(text, fmt).replace(tzinfo=timezone.utc)


def fingerprint(row: dict) -> str:
    """
    Fingerprint a row, so a sync can tell whether it changed since it was last written.

    Args:
        row: the row as it would be upserted

    Returns:
        The first 16 hex characters of the SHA-256 of the row's sorted JSON
    """
    serialized = json.dumps(row, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(serialized.encode("utf-8")).hexdigest()[:__FINGERPRINT_LENGTH]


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


def build_project_row(raw: dict, issues=None) -> dict:
    """
    Build a projects row.

    Args:
        raw: a project from the project list
        issues: counts of values the sync could not use

    Returns:
        The row
    """
    defaults = raw.get("default_endpoint_settings")
    defaults = defaults if isinstance(defaults, dict) else {}
    return _complete(
        PROJECTS_TABLE,
        {
            "id": _require_id(raw, "id", "a project"),
            "name": as_str(raw.get("name"), issues),
            "org_id": as_str(raw.get("org_id"), issues),
            "platform_id": as_str(raw.get("platform_id"), issues),
            "region_id": as_str(raw.get("region_id"), issues),
            "pg_version": as_int(raw.get("pg_version"), issues),
            "provisioner": as_str(raw.get("provisioner"), issues),
            "creation_source": as_str(raw.get("creation_source"), issues),
            "store_passwords": as_bool(raw.get("store_passwords"), issues),
            "history_retention_seconds": as_int(raw.get("history_retention_seconds"), issues),
            "branch_logical_size_limit_bytes": as_int(
                raw.get("branch_logical_size_limit_bytes"), issues
            ),
            # The API names this field active_time; its unit is seconds
            "active_time_seconds": as_int(raw.get("active_time"), issues),
            "default_autoscaling_limit_min_cu": as_float(
                defaults.get("autoscaling_limit_min_cu"), issues
            ),
            "default_autoscaling_limit_max_cu": as_float(
                defaults.get("autoscaling_limit_max_cu"), issues
            ),
            "default_suspend_timeout_seconds": as_int(
                defaults.get("suspend_timeout_seconds"), issues
            ),
            "compute_last_active_at": parse_timestamp(raw.get("compute_last_active_at"), issues),
            "maintenance_starts_at": parse_timestamp(raw.get("maintenance_starts_at"), issues),
            "created_at": parse_timestamp(raw.get("created_at"), issues),
            "updated_at": parse_timestamp(raw.get("updated_at"), issues),
        },
    )


def build_branch_row(raw: dict, project_id: str, issues=None) -> dict:
    """
    Build a branches row.

    Args:
        raw: a branch from a project's branch list
        project_id: the project the list was requested for
        issues: counts of values the sync could not use

    Returns:
        The row. deleted_at, recoverable_until and deletion_method are set only for a deleted branch that can
        still be recovered.
    """
    created_by = raw.get("created_by")
    created_by = created_by if isinstance(created_by, dict) else {}
    recovery = raw.get("recovery")
    recovery = recovery if isinstance(recovery, dict) else {}
    return _complete(
        BRANCHES_TABLE,
        {
            "id": _require_id(raw, "id", "a branch"),
            "project_id": project_id,
            "parent_id": as_str(raw.get("parent_id"), issues),
            "parent_lsn": as_str(raw.get("parent_lsn"), issues),
            "parent_timestamp": parse_timestamp(raw.get("parent_timestamp"), issues),
            "name": as_str(raw.get("name"), issues),
            "current_state": as_str(raw.get("current_state"), issues),
            "pending_state": as_str(raw.get("pending_state"), issues),
            "state_changed_at": parse_timestamp(raw.get("state_changed_at"), issues),
            "logical_size": as_int(raw.get("logical_size"), issues),
            "creation_source": as_str(raw.get("creation_source"), issues),
            # Only the display name is kept; the avatar URL the API also returns is not synced
            "created_by_name": as_str(created_by.get("name"), issues),
            "init_source": as_str(raw.get("init_source"), issues),
            # The API names this field default, a reserved SQL keyword
            "is_default": as_bool(raw.get("default"), issues),
            "protected": as_bool(raw.get("protected"), issues),
            "compute_time_seconds": as_int(raw.get("compute_time_seconds"), issues),
            "active_time_seconds": as_int(raw.get("active_time_seconds"), issues),
            "written_data_bytes": as_int(raw.get("written_data_bytes"), issues),
            "data_transfer_bytes": as_int(raw.get("data_transfer_bytes"), issues),
            "ttl_interval_seconds": as_int(raw.get("ttl_interval_seconds"), issues),
            "expires_at": parse_timestamp(raw.get("expires_at"), issues),
            "last_reset_at": parse_timestamp(raw.get("last_reset_at"), issues),
            "restore_status": as_str(raw.get("restore_status"), issues),
            "restored_from": as_str(raw.get("restored_from"), issues),
            "restored_as": as_str(raw.get("restored_as"), issues),
            "deleted_at": parse_timestamp(recovery.get("deleted_at"), issues),
            "recoverable_until": parse_timestamp(recovery.get("recoverable_until"), issues),
            "deletion_method": as_str(recovery.get("deletion_method"), issues),
            "created_at": parse_timestamp(raw.get("created_at"), issues),
            "updated_at": parse_timestamp(raw.get("updated_at"), issues),
        },
    )


def build_endpoint_row(raw: dict, project_id: str, issues=None) -> dict:
    """
    Build an endpoints row.

    Args:
        raw: a compute endpoint from a project's endpoint list
        project_id: the project the list was requested for
        issues: counts of values the sync could not use

    Returns:
        The row. The endpoint's hostname is not synced.
    """
    return _complete(
        ENDPOINTS_TABLE,
        {
            "id": _require_id(raw, "id", "an endpoint"),
            "project_id": project_id,
            "branch_id": as_str(raw.get("branch_id"), issues),
            "name": as_str(raw.get("name"), issues),
            # The API names this field type
            "endpoint_type": as_str(raw.get("type"), issues),
            "current_state": as_str(raw.get("current_state"), issues),
            "pending_state": as_str(raw.get("pending_state"), issues),
            "autoscaling_limit_min_cu": as_float(raw.get("autoscaling_limit_min_cu"), issues),
            "autoscaling_limit_max_cu": as_float(raw.get("autoscaling_limit_max_cu"), issues),
            "suspend_timeout_seconds": as_int(raw.get("suspend_timeout_seconds"), issues),
            "region_id": as_str(raw.get("region_id"), issues),
            "provisioner": as_str(raw.get("provisioner"), issues),
            "compute_release_version": as_str(raw.get("compute_release_version"), issues),
            "disabled": as_bool(raw.get("disabled"), issues),
            "passwordless_access": as_bool(raw.get("passwordless_access"), issues),
            "creation_source": as_str(raw.get("creation_source"), issues),
            "last_active": parse_timestamp(raw.get("last_active"), issues),
            "started_at": parse_timestamp(raw.get("started_at"), issues),
            "suspended_at": parse_timestamp(raw.get("suspended_at"), issues),
            "created_at": parse_timestamp(raw.get("created_at"), issues),
            "updated_at": parse_timestamp(raw.get("updated_at"), issues),
        },
    )


def build_operation_row(raw: dict, project_id: str, issues=None) -> dict:
    """
    Build an operations row.

    Args:
        raw: an operation from a project's operation list
        project_id: the project the list was requested for
        issues: counts of values the sync could not use

    Returns:
        The row

    Raises:
        RecordLayoutError: if the operation has no id or no readable created_at, which orders the list
    """
    operation_id = _require_id(raw, "id", "an operation")
    created_at = parse_timestamp(raw.get("created_at"))
    if created_at is None:
        raise RecordLayoutError(f"Operation {operation_id} has no readable created_at")
    return _complete(
        OPERATIONS_TABLE,
        {
            "id": operation_id,
            "project_id": project_id,
            "branch_id": as_str(raw.get("branch_id"), issues),
            "endpoint_id": as_str(raw.get("endpoint_id"), issues),
            "action": as_str(raw.get("action"), issues),
            "status": as_str(raw.get("status"), issues),
            "error": as_str(raw.get("error"), issues),
            "failures_count": as_int(raw.get("failures_count"), issues),
            "total_duration_ms": as_int(raw.get("total_duration_ms"), issues),
            "retry_at": parse_timestamp(raw.get("retry_at"), issues),
            "created_at": created_at,
            "updated_at": parse_timestamp(raw.get("updated_at"), issues),
        },
    )


def _omitted_metric_value(metric: str, degraded_sources: list):
    """
    Choose what to write for a metric a consumption timeframe does not list.

    The API leaves out a metric whose value is zero. It also leaves out the metrics of a source whose read
    failed, and names that source in degraded_sources.

    Args:
        metric: the metric name
        degraded_sources: the sources the response reported as failed

    Returns:
        0 when the omission means no usage, or None when the metric's value is unknown
    """
    for source in degraded_sources:
        prefix = DEGRADED_SOURCE_METRIC_PREFIXES.get(source)
        # A source this connector does not know could supply any metric, so every omission is unknown
        if prefix is None or metric.startswith(prefix):
            return None
    return 0


def _list_or_empty(value):
    """
    Read a consumption list that the API may send as null or leave out when there is no usage.

    Args:
        value: the field's value

    Returns:
        An empty list for null or a missing field, otherwise the value unchanged, so a wrong shape still fails
    """
    return [] if value is None else value


def _list_of_records(value, what: str) -> list:
    """
    Check that a consumption field is a list of objects.

    Args:
        value: the field's value
        what: the field, for the error message

    Returns:
        The list

    Raises:
        RecordLayoutError: if the value is not a list of objects
    """
    if not isinstance(value, list) or not all(isinstance(item, dict) for item in value):
        raise RecordLayoutError(f"The API returned consumption with unreadable {what}")
    return value


def build_consumption_rows(
    table: str, entry: dict, metrics: tuple, degraded_sources: list, issues=None
) -> list:
    """
    Build the rows of one project's or one branch's consumption history: one row per timeframe of each billing
    period.

    Args:
        table: the destination consumption table
        entry: one element of the response's projects or branches list
        metrics: the metric names that were requested, each a column of the table
        degraded_sources: the sources the response reported as failed
        issues: counts of values the sync could not use

    Returns:
        The rows, which is an empty list for a project or branch with no usage recorded in the range

    Raises:
        RecordLayoutError: if the entry lacks an id, a period id or a timeframe start, or a metric has no name
    """
    ids = {"project_id": _require_id(entry, "project_id", "consumption")}
    if "branch_id" in TABLE_CONFIG[table]["columns"]:
        ids["branch_id"] = _require_id(entry, "branch_id", "branch consumption")
    rows = []
    for period in _list_of_records(_list_or_empty(entry.get("periods")), "periods"):
        period_values = {
            "period_id": _require_id(period, "period_id", "a consumption period"),
            "period_plan": as_str(period.get("period_plan"), issues),
            "period_start": parse_timestamp(period.get("period_start"), issues),
            "period_end": parse_timestamp(period.get("period_end"), issues),
        }
        for frame in _list_of_records(_list_or_empty(period.get("consumption")), "timeframes"):
            timeframe_start = parse_timestamp(frame.get("timeframe_start"))
            if timeframe_start is None:
                raise RecordLayoutError("The API returned consumption without a timeframe_start")
            # Metrics arrive in no fixed order, so they are read by name
            reported = {}
            for item in _list_of_records(_list_or_empty(frame.get("metrics")), "metrics"):
                if not isinstance(item.get("metric_name"), str):
                    raise RecordLayoutError("The API returned a consumption metric without a name")
                reported[item["metric_name"]] = item.get("value")
            values = {
                **ids,
                **period_values,
                "timeframe_start": timeframe_start,
                "timeframe_end": parse_timestamp(frame.get("timeframe_end"), issues),
            }
            for metric in metrics:
                if metric in reported:
                    values[metric] = as_int(reported[metric], issues)
                else:
                    values[metric] = _omitted_metric_value(metric, degraded_sources)
            rows.append(_complete(table, values))
    return rows
