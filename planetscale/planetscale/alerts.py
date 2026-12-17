"""Customer-facing Fivetran warning and error alert helpers (parity with alerts.go and sync.go)."""

MAX_ALERT_ITEMS = 20


def join_limited(items: list) -> str:
    """
    Join alert items, capping at MAX_ALERT_ITEMS with a summary suffix.
    Args:
        items: list of formatted alert item strings.
    Returns:
        str: comma-separated string capped at MAX_ALERT_ITEMS entries.
    """
    if len(items) <= MAX_ALERT_ITEMS:
        return ", ".join(items)
    remaining = len(items) - MAX_ALERT_ITEMS
    return ", ".join(items[:MAX_ALERT_ITEMS]) + f" and {remaining} more"


class BinlogExpirationSet:
    """Deduplicates keyspace.table (shard s) entries for a single combined warning."""

    def __init__(self):
        """Initialize empty tracking collections for binlog expiration warnings."""
        self._seen = set()
        self._items = []

    def add(self, keyspace: str, table: str, shard: str):
        """
        Record a binlog expiration for a keyspace/table/shard combination.
        Args:
            keyspace: Vitess keyspace name.
            table: MySQL table name.
            shard: Vitess shard identifier.
        """
        item = f"{keyspace}.{table} (shard {shard})"
        if item in self._seen:
            return
        self._seen.add(item)
        self._items.append(item)

    def warning_message(self) -> str:
        """
        Build the combined binlog expiration warning message, or empty string if none.
        Returns:
            str: formatted warning text or empty string.
        """
        if not self._items:
            return ""
        tables = join_limited(self._items)
        return (
            "PlanetScale binary logs expired before Fivetran could read the latest changes "
            f"for the following table(s): {tables}. A historical re-sync of these tables was "
            "started automatically. No action is needed."
        )

    def pop_warning_message(self) -> str:
        """
        Return the combined warning message and reset the set.
        Returns:
            str: formatted warning text or empty string.
        """
        message = self.warning_message()
        self._seen.clear()
        self._items.clear()
        return message


def keyless_tables_warning_message(skipped_tables: list) -> str:
    """
    Build the customer-facing warning when tables without a primary key are skipped.
    Args:
        skipped_tables: sorted list of skipped table identifiers.
    Returns:
        str: formatted warning text or empty string.
    """
    if not skipped_tables:
        return ""
    summary = join_limited(skipped_tables)
    return (
        f"Skipped {len(skipped_tables)} table(s) without a primary key "
        f"(CDC updates and deletes require a primary key): {summary}"
    )


def stale_shards_warning_message(pruned_by_keyspace: dict) -> str:
    """
    Build the customer-facing warning sent when legacy stale shard entries are dropped.
    Args:
        pruned_by_keyspace: dict mapping keyspace name -> list of dropped shard names.
    Returns:
        str: formatted warning text or empty string.
    """
    if not pruned_by_keyspace:
        return ""
    items = []
    for keyspace in sorted(pruned_by_keyspace.keys()):
        shards = sorted(pruned_by_keyspace[keyspace])
        items.append(f"keyspace {keyspace}: {', '.join(shards)}")
    summary = join_limited(items)
    return (
        "PlanetScale removed stale shard references left in this connection's sync state "
        f"by an older connector version ({summary}). "
        "These references never contained data. No action or re-sync is needed."
    )


def is_binlogs_expiration_error(err) -> bool:
    """
    Return True if err indicates MySQL/PlanetScale purged required binary logs.
    Args:
        err: exception or error string returned by VStream.
    Returns:
        bool: True if error matches purged binary logs.
    """
    if err is None:
        return False
    return "Cannot replicate because the source purged required binary logs" in str(err)


def is_shard_not_found_in_vgtid_error(err) -> bool:
    """
    Return True if VStream rejected a shard stored in VGTID as missing from the keyspace.
    Args:
        err: exception or error string returned by VStream.
    Returns:
        bool: True if shard is missing after resharding.
    """
    if err is None:
        return False
    message = str(err)
    return "shard provided in VGTID" in message and "not found in the" in message


def is_vstream_schema_incompatibility_error(err) -> bool:
    """
    Return True if VStream failed to build a table replication plan due to a DDL change.
    Args:
        err: exception or error string returned by VStream.
    Returns:
        bool: True if VStream reported an incompatible schema change.
    """
    if err is None:
        return False
    message = str(err)
    if "Code: FAILED_PRECONDITION" not in message:
        return False
    if "failed to build table replication plan" not in message:
        return False
    return "cannot use column names in vstream filter" in message or (
        "column " in message and " not found in table " in message
    )


def resync_task_message(err, keyspace: str, table: str, shard: str) -> str:
    """
    Return customer-facing resync error text for unrecoverable read errors, or empty string.
    Args:
        err: exception raised while reading VStream.
        keyspace: Vitess keyspace name.
        table: MySQL table name.
        shard: Vitess shard identifier.
    Returns:
        str: customer-facing resync instruction or empty string.
    """
    if is_shard_not_found_in_vgtid_error(err):
        return (
            f'Re-sync required: shard "{shard}" no longer exists in PlanetScale keyspace '
            f'"{keyspace}" (for example after a reshard), so incremental replication cannot '
            "resume for the tables in this keyspace. To fix this, go to the connection's "
            'Settings tab in Fivetran and click "Resync all data".'
        )
    if is_vstream_schema_incompatibility_error(err):
        return (
            f'Re-sync required: a schema change on table "{table}" in PlanetScale keyspace '
            f'"{keyspace}" (for example a column added in the middle of the table, or a dropped '
            "or renamed column) prevents incremental replication from continuing. To fix this, "
            'go to the connection\'s Settings tab in Fivetran and click "Resync all data".'
        )
    return ""
