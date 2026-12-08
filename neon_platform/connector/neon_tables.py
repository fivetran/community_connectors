"""Tables and consumption metrics for the Neon Platform connector.

TABLE_CONFIG declares every destination table. PROJECT_METRICS and BRANCH_METRICS list the metric names the two
consumption history endpoints accept; each metric is one LONG column of the matching consumption tables.
"""

# Destination table names, used by schema() and by every upsert and delete
PROJECTS_TABLE = "projects"
BRANCHES_TABLE = "branches"
ENDPOINTS_TABLE = "endpoints"
OPERATIONS_TABLE = "operations"
PROJECT_CONSUMPTION_DAILY_TABLE = "project_consumption_daily"
BRANCH_CONSUMPTION_DAILY_TABLE = "branch_consumption_daily"
PROJECT_CONSUMPTION_HOURLY_TABLE = "project_consumption_hourly"
BRANCH_CONSUMPTION_HOURLY_TABLE = "branch_consumption_hourly"

# The two tables written only when sync_hourly_consumption is true
HOURLY_TABLES = (PROJECT_CONSUMPTION_HOURLY_TABLE, BRANCH_CONSUMPTION_HOURLY_TABLE)

# Metrics the branch-level consumption endpoint accepts. The API answers HTTP 200 with no usage at all when a
# request names a metric it does not know, so these names are never built from configuration.
BRANCH_METRICS = (
    "compute_unit_seconds",
    "root_branch_bytes_month",
    "child_branch_bytes_month",
    "instant_restore_bytes_month",
    "public_network_transfer_bytes",
    "private_network_transfer_bytes",
    "functions_active_capacity_microseconds",
    "functions_waiting_capacity_microseconds",
    "functions_invocations",
    "functions_egress_bytes",
    "ai_gateway_input_tokens",
    "ai_gateway_output_tokens",
    "ai_gateway_total_tokens",
    "ai_gateway_cached_input_tokens",
    "ai_gateway_cache_creation_tokens",
    "ai_gateway_reasoning_tokens",
    "object_storage_network_transfer_bytes",
)

# The project-level endpoint accepts every branch-level metric plus three that exist only per project
PROJECT_METRICS = BRANCH_METRICS + (
    "extra_branches_month",
    "snapshot_storage_bytes_month",
    "object_storage_bytes_month",
)

# A consumption response lists a source here when its read failed. Each source maps to the prefix of the metrics
# it supplies, so a metric missing from a degraded response is written as null instead of zero.
DEGRADED_SOURCE_METRIC_PREFIXES = {"ai_gateway": "ai_gateway_"}

# Columns every consumption table starts with, after its id columns. A billing period is the span one plan
# applied to; period_end is null on a row written while its period was open.
_PERIOD_COLUMNS = {
    "period_id": "STRING",
    "timeframe_start": "UTC_DATETIME",
    "timeframe_end": "UTC_DATETIME",
    "period_plan": "STRING",
    "period_start": "UTC_DATETIME",
    "period_end": "UTC_DATETIME",
}

_PROJECT_CONSUMPTION = {
    "primary_key": ["project_id", "period_id", "timeframe_start"],
    "columns": {
        "project_id": "STRING",
        **_PERIOD_COLUMNS,
        **{metric: "LONG" for metric in PROJECT_METRICS},
    },
}

_BRANCH_CONSUMPTION = {
    "primary_key": ["project_id", "branch_id", "period_id", "timeframe_start"],
    "columns": {
        "project_id": "STRING",
        "branch_id": "STRING",
        **_PERIOD_COLUMNS,
        **{metric: "LONG" for metric in BRANCH_METRICS},
    },
}

TABLE_CONFIG = {
    PROJECTS_TABLE: {
        "primary_key": ["id"],
        "columns": {
            "id": "STRING",
            "name": "STRING",
            "org_id": "STRING",
            "platform_id": "STRING",
            "region_id": "STRING",
            "pg_version": "LONG",
            "provisioner": "STRING",
            "creation_source": "STRING",
            "store_passwords": "BOOLEAN",
            "history_retention_seconds": "LONG",
            "branch_logical_size_limit_bytes": "LONG",
            "active_time_seconds": "LONG",
            "default_autoscaling_limit_min_cu": "DOUBLE",
            "default_autoscaling_limit_max_cu": "DOUBLE",
            "default_suspend_timeout_seconds": "LONG",
            "compute_last_active_at": "UTC_DATETIME",
            "maintenance_starts_at": "UTC_DATETIME",
            "created_at": "UTC_DATETIME",
            "updated_at": "UTC_DATETIME",
        },
    },
    BRANCHES_TABLE: {
        "primary_key": ["id"],
        "columns": {
            "id": "STRING",
            "project_id": "STRING",
            "parent_id": "STRING",
            "parent_lsn": "STRING",
            "parent_timestamp": "UTC_DATETIME",
            "name": "STRING",
            "current_state": "STRING",
            "pending_state": "STRING",
            "state_changed_at": "UTC_DATETIME",
            "logical_size": "LONG",
            "creation_source": "STRING",
            "created_by_name": "STRING",
            "init_source": "STRING",
            "is_default": "BOOLEAN",
            "protected": "BOOLEAN",
            "compute_time_seconds": "LONG",
            "active_time_seconds": "LONG",
            "written_data_bytes": "LONG",
            "data_transfer_bytes": "LONG",
            "ttl_interval_seconds": "LONG",
            "expires_at": "UTC_DATETIME",
            "last_reset_at": "UTC_DATETIME",
            "restore_status": "STRING",
            "restored_from": "STRING",
            "restored_as": "STRING",
            "deleted_at": "UTC_DATETIME",
            "recoverable_until": "UTC_DATETIME",
            "deletion_method": "STRING",
            "created_at": "UTC_DATETIME",
            "updated_at": "UTC_DATETIME",
        },
    },
    ENDPOINTS_TABLE: {
        "primary_key": ["id"],
        "columns": {
            "id": "STRING",
            "project_id": "STRING",
            "branch_id": "STRING",
            "name": "STRING",
            "endpoint_type": "STRING",
            "current_state": "STRING",
            "pending_state": "STRING",
            "autoscaling_limit_min_cu": "DOUBLE",
            "autoscaling_limit_max_cu": "DOUBLE",
            "suspend_timeout_seconds": "LONG",
            "region_id": "STRING",
            "provisioner": "STRING",
            "compute_release_version": "STRING",
            "disabled": "BOOLEAN",
            "passwordless_access": "BOOLEAN",
            "creation_source": "STRING",
            "last_active": "UTC_DATETIME",
            "started_at": "UTC_DATETIME",
            "suspended_at": "UTC_DATETIME",
            "created_at": "UTC_DATETIME",
            "updated_at": "UTC_DATETIME",
        },
    },
    OPERATIONS_TABLE: {
        "primary_key": ["id"],
        "columns": {
            "id": "STRING",
            "project_id": "STRING",
            "branch_id": "STRING",
            "endpoint_id": "STRING",
            "action": "STRING",
            "status": "STRING",
            "error": "STRING",
            "failures_count": "LONG",
            "total_duration_ms": "LONG",
            "retry_at": "UTC_DATETIME",
            "created_at": "UTC_DATETIME",
            "updated_at": "UTC_DATETIME",
        },
    },
    PROJECT_CONSUMPTION_DAILY_TABLE: _PROJECT_CONSUMPTION,
    BRANCH_CONSUMPTION_DAILY_TABLE: _BRANCH_CONSUMPTION,
    PROJECT_CONSUMPTION_HOURLY_TABLE: _PROJECT_CONSUMPTION,
    BRANCH_CONSUMPTION_HOURLY_TABLE: _BRANCH_CONSUMPTION,
}
