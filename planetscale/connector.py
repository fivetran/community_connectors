# Built using Connector SDK AI Plugin
# Plugin: fivetran-connector-sdk (antigravity) | Version: 2026.12.3.2
"""PlanetScale (Vitess VStream) source connector for Fivetran Connector SDK.

Parity port of github.com/planetscale/fivetran-source at commit
50b1a872091c9e1f1e74e599f3f92bcd1d1536a9.
See the Technical Reference documentation
(https://fivetran.com/docs/connector-sdk/technical-reference)
and the Best Practices documentation
(https://fivetran.com/docs/connector-sdk#connectordevelopmentbestpractices)
for details.
"""

# For reading configuration from a JSON file
import json

# For resolving the local configuration.json path during local debugging
import os

# Import required classes from fivetran_connector_sdk
from fivetran_connector_sdk import ConfigurationForm, Connector, Test, form_field

# For enabling Logs in your connector code
from fivetran_connector_sdk import Logging as log

# For supporting Data operations like Upsert(), Update(), Delete() and checkpoint()
from fivetran_connector_sdk import Operations as op

# For formatting customer-facing warning and resync error alerts
from planetscale.alerts import (
    BinlogExpirationSet,
    keyless_tables_warning_message,
    resync_task_message,
)

# For parsing and validating PlanetScale source configuration
from planetscale.config import PlanetScaleSource, source_from_configuration

# For converting Vitess VStream rows into Fivetran-typed Python records
from planetscale.converters import TableRowSerializer

# For discovering PlanetScale keyspaces, tables, columns, and shards over MySQL
from planetscale.mysql_client import MySQLClient

# For building Fivetran schema definitions and internal table metadata
from planetscale.schema_builder import FiveTranSchemaBuilder, SchemaMetadata

# For wire-compatible base64 protobuf TableCursor state management
from planetscale.state import (
    initialize_sync_state,
    serialized_cursor_to_table_cursor,
    table_cursor_has_progress,
    table_cursor_to_serialized_cursor,
)

# For constructing reset TableCursor protobufs during table-wide binlog-expiration recopy
from planetscale.proto import psdbconnect_v1alpha1_pb2

# For streaming incremental and historical rows via Vitess VStream gRPC
from planetscale.vstream_client import (
    BinlogExpirationError,
    VStreamClient,
    check_edge_reachable,
)


def validate_configuration(configuration: dict):
    """
    Validate the configuration dictionary to ensure it contains all required parameters.
    This function is called at the start of the update method to ensure that the connector
    has all necessary configuration values.
    Args:
        configuration: a dictionary that holds the configuration settings for the connector.
    Raises:
        ValueError: if any required configuration parameter is missing or malformed.
    """
    source = source_from_configuration(configuration)
    if source.starting_gtids:
        source.get_starting_gtids()


def configuration_form():
    """
    Define the setup form shown to users when configuring this PlanetScale connector in Fivetran.
    Matches the Partner SDK ConfigurationForm fields and check_connection test.
    Returns:
        ConfigurationForm: the completed setup form with fields and tests.
    """
    form = ConfigurationForm()

    form.add_field(
        form_field.TextField(
            name="host",
            label="Database host name",
            description="Hostname to connect to your PlanetScale database",
            field_type=form_field.TextField.plain_text,
            required=True,
        )
    )
    form.add_field(
        form_field.TextField(
            name="database",
            label="Database name",
            description="Name of your PlanetScale database",
            field_type=form_field.TextField.plain_text,
            required=True,
        )
    )
    form.add_field(
        form_field.TextField(
            name="username",
            label="Database username",
            description="Username to connect to your PlanetScale database",
            field_type=form_field.TextField.plain_text,
            required=True,
        )
    )
    form.add_field(
        form_field.TextField(
            name="password",
            label="Database password",
            description="Password to connect to your PlanetScale database",
            field_type=form_field.TextField.password,
            required=True,
        )
    )
    form.add_field(
        form_field.TextField(
            name="shards",
            label="Comma-separated list of shards to sync",
            field_type=form_field.TextField.plain_text,
            required=False,
        )
    )
    form.add_field(
        form_field.DropdownField(
            name="use_replica",
            label="Use Replica?",
            description=(
                "Only set to true if your PlanetScale branch has a replica. "
                "PlanetScale Development branches do not have replicas."
            ),
            fields=[
                form_field.DropdownFieldParam(value="true"),
                form_field.DropdownFieldParam(value="false"),
            ],
            required=False,
        )
    )
    form.add_field(
        form_field.DropdownField(
            name="treat_tiny_int_as_boolean",
            label="Treat tinyint(1) as boolean",
            description="Enable this setting to serialize tinyint(1) as boolean values",
            fields=[
                form_field.DropdownFieldParam(value="true"),
                form_field.DropdownFieldParam(value="false"),
            ],
            required=False,
        )
    )
    form.add_field(
        form_field.TextField(
            name="starting_gtids",
            label="JSON containing keyspace, shard, and starting GTIDs",
            description=(
                "Optional JSON mapping keyspace and shard names to starting GTIDs "
                '(e.g. {"keyspace": {"-": "MySQL56/..."}})'
            ),
            field_type=form_field.TextField.plain_text,
            required=False,
        )
    )

    form.add_test(label="Check connection", func=check_connection)
    return form


def check_connection(configuration: dict):
    """
    Validate PlanetScale edge reachability and MySQL connectivity.
    Registered under name 'check_connection' to match Partner SDK CheckConnectionTestName.
    Args:
        configuration: a dictionary that holds the configuration settings for the connector.
    Returns:
        TestResponse: Test.success() if reachable and authenticated, else Test.failure(reason).
    """
    test = Test()
    try:
        source = source_from_configuration(configuration)
        check_edge_reachable(source)
        with MySQLClient(source) as mysql_client:
            mysql_client.ping()
        return test.success()
    except Exception as exc:
        return test.failure(str(exc))


def _verify_connectivity(source: PlanetScaleSource, mysql_client: MySQLClient):
    """
    Verify edge reachability and MySQL ping before schema discovery or sync.
    Args:
        source: validated PlanetScaleSource configuration.
        mysql_client: open MySQLClient instance.
    """
    check_edge_reachable(source)
    mysql_client.ping()


def schema(configuration: dict):
    """
    Define the schema function which lets you configure the schema your connector delivers.
    Discovers PlanetScale keyspaces, tables, primary keys, and column types from MySQL metadata.
    See the technical reference documentation for more details on the schema function:
    https://fivetran.com/docs/connector-sdk/technical-reference/connector-sdk-methods#schema
    Args:
        configuration: a dictionary that holds the configuration settings for the connector.
    Returns:
        list: schema table definitions with schema, table, primary_key, and columns.
    """
    source = source_from_configuration(configuration)
    with MySQLClient(source) as mysql_client:
        _verify_connectivity(source, mysql_client)
        builder = FiveTranSchemaBuilder(treat_tiny_int_as_boolean=source.treat_tiny_int_as_boolean)
        mysql_client.build_schema(source, builder)
        return builder.build().sdk_schema


def _flush_binlog_warnings(binlog_expirations: BinlogExpirationSet):
    """
    Emit at most one combined Fivetran warning for all binlog expirations recorded so far.
    Args:
        binlog_expirations: collector of deduplicated binlog expiration events.
    """
    msg = binlog_expirations.pop_warning_message()
    if msg:
        op.warning(msg)


def _all_shards_have_no_progress(shard_states: dict) -> bool:
    """
    Return True when a table has at least one shard and none has durable cursor progress.
    Args:
        shard_states: mapping of shard name to serialized cursor dict.
    Returns:
        bool: True if a full initial truncate should be emitted before streaming.
    """
    if not shard_states:
        return False
    for serialized_cursor in shard_states.values():
        table_cursor = serialized_cursor_to_table_cursor(serialized_cursor)
        if table_cursor_has_progress(table_cursor):
            return False
    return True


def _build_row_callbacks(keyspace_name: str, table_name: str, serializer: TableRowSerializer):
    """
    Build insert, delete, and update callbacks with a compiled field-plan cache.
    Args:
        keyspace_name: Vitess keyspace (Fivetran schema) name.
        table_name: MySQL table name.
        serializer: TableRowSerializer configured for the table.
    Returns:
        tuple: (on_insert, on_delete, on_update) callback functions.
    """
    compiled_cache = {"fields": None, "plan": None}

    def _get_plan(fields):
        """Return a cached compiled field plan for the exact VStream field list object."""
        if compiled_cache["fields"] is not fields:
            compiled_cache["fields"] = fields
            compiled_cache["plan"] = serializer.compile_fields(fields)
        return compiled_cache["plan"]

    def _on_insert(fields, row):
        """Serialize a VStream insert row and emit an op.upsert operation."""
        record = serializer.serialize_insert(row, _get_plan(fields))
        # The 'upsert' operation is used to insert or update data in the destination table.
        # The first argument is the name of the destination table (with schema).
        # The second argument is a dictionary containing the record to be upserted.
        op.upsert(schema=keyspace_name, table=table_name, data=record)

    def _on_delete(fields, row):
        """Serialize a VStream delete row and emit an op.delete operation."""
        keys = serializer.serialize_delete(row, _get_plan(fields))
        op.delete(schema=keyspace_name, table=table_name, keys=keys)

    def _on_update(fields, before_row, after_row):
        """Serialize a VStream update row pair, handling PK changes via delete + upsert."""
        plan = _get_plan(fields)
        if serializer.primary_key_changed(before_row, after_row, plan):
            old_keys = serializer.serialize_delete(before_row, plan)
            op.delete(schema=keyspace_name, table=table_name, keys=old_keys)
            new_record = serializer.serialize_insert(after_row, plan)
            # The 'upsert' operation is used to insert or update data in the destination table.
            # The first argument is the name of the destination table (with schema).
            # The second argument is a dictionary containing the record to be upserted.
            op.upsert(schema=keyspace_name, table=table_name, data=new_record)
            return
        modified = serializer.serialize_update(before_row, after_row, plan)
        op.update(schema=keyspace_name, table=table_name, modified=modified)

    return _on_insert, _on_delete, _on_update


def _sync_shard(
    keyspace_name: str,
    table_name: str,
    state_key: str,
    shard_name: str,
    serialized_cursor: dict,
    table_info,
    callbacks: tuple,
    sync_state: dict,
    vstream_client: VStreamClient,
    binlog_expirations: BinlogExpirationSet,
) -> bool:
    """
    Stream a single Vitess shard for one table and checkpoint its cursor progress.
    Args:
        keyspace_name: Vitess keyspace name.
        table_name: MySQL table name.
        state_key: composite stream key in sync_state ("<keyspace>:<table>").
        shard_name: Vitess shard identifier.
        serialized_cursor: serialized TableCursor dict for this shard.
        table_info: TableSchemaInfo metadata for the table.
        callbacks: (on_insert, on_delete, on_update) row callback tuple.
        sync_state: mutable Fivetran sync state dictionary.
        vstream_client: active VStreamClient instance.
        binlog_expirations: collector for binlog expiration warnings.
    Returns:
        bool: True to continue syncing remaining shards/tables, False if op.error stopped sync.
    """
    on_insert, on_delete, on_update = callbacks
    table_cursor = serialized_cursor_to_table_cursor(serialized_cursor)
    stream_shards = sync_state["keyspaces"][keyspace_name]["streams"][state_key]["shards"]

    def _on_cursor(cursor):
        """Persist an intermediate VStream cursor update and emit a checkpoint."""
        stream_shards[shard_name] = table_cursor_to_serialized_cursor(cursor)
        # Save the progress by checkpointing the state. This is important for ensuring that
        # the sync process can resume from the correct position on next sync or interruptions.
        # You should checkpoint even if you are not using incremental sync, as it tells
        # Fivetran it is safe to write to destination.
        # For large datasets, checkpoint regularly (e.g., every N records) not only at the end.
        # Learn more about how and where to checkpoint by reading our best practices docs
        # (https://fivetran.com/docs/connector-sdk/best-practices)
        op.checkpoint(sync_state)

    try:
        updated_cursor = vstream_client.read(
            table_name=table_name,
            columns=table_info.columns,
            last_known_position=table_cursor,
            on_insert=on_insert,
            on_delete=on_delete,
            on_update=on_update,
            on_cursor=_on_cursor,
            on_info=log.info,
            on_warning=log.warning,
            on_warning_alert=op.warning,
            on_binlog_expiration=binlog_expirations.add,
        )
    except BinlogExpirationError:
        raise
    except Exception as exc:
        task_msg = resync_task_message(exc, keyspace_name, table_name, shard_name)
        if task_msg:
            # Save the progress by checkpointing the state. This is important for ensuring that
            # the sync process can resume from the correct position on next sync or interruptions.
            # You should checkpoint even if you are not using incremental sync, as it tells
            # Fivetran it is safe to write to destination.
            # For large datasets, checkpoint regularly (e.g., every N records) not only at the end.
            # Learn more about how and where to checkpoint by reading our best practices docs
            # (https://fivetran.com/docs/connector-sdk/best-practices)
            op.checkpoint(sync_state)
            log.error(f"raising re-sync task for {state_key}: {exc}")
            _flush_binlog_warnings(binlog_expirations)
            op.error(message=task_msg)
            return False
        raise RuntimeError(
            f"failed to download rows for table : {table_name} , error : {exc}"
        ) from exc

    if updated_cursor is not None:
        stream_shards[shard_name] = updated_cursor
        # Save the progress by checkpointing the state. This is important for ensuring that
        # the sync process can resume from the correct position on next sync or interruptions.
        # You should checkpoint even if you are not using incremental sync, as it tells
        # Fivetran it is safe to write to destination.
        # For large datasets, checkpoint regularly (e.g., every N records) not only at the end.
        # Learn more about how and where to checkpoint by reading our best practices docs
        # (https://fivetran.com/docs/connector-sdk/best-practices)
        op.checkpoint(sync_state)
    return True


def _select_active_shards(shard_states: dict, source: PlanetScaleSource) -> list:
    """
    Return the ordered list of (shard_name, serialized_cursor) pairs selected by source.shards.
    Unselected shard cursors remain untouched in sync_state for future resume.
    Args:
        shard_states: mapping of shard name -> serialized cursor dict.
        source: validated PlanetScaleSource configuration.
    Returns:
        list: (shard_name, serialized_cursor) tuples to stream in this sync.
    """
    configured = source.configured_shard_list()
    if not configured:
        return list(shard_states.items())
    return [(shard, shard_states[shard]) for shard in configured if shard in shard_states]


def _reset_table_shard_cursors(keyspace_name: str, shard_states: dict, active_shard_names: list):
    """
    Reset active shard cursors for a table to empty TableCursors before a full recopy.
    Args:
        keyspace_name: Vitess keyspace name.
        shard_states: mutable dict of shard cursors for the table stream.
        active_shard_names: list of shard names being resynced.
    """
    for shard_name in active_shard_names:
        empty_cursor = psdbconnect_v1alpha1_pb2.TableCursor(
            shard=shard_name,
            keyspace=keyspace_name,
            position="",
        )
        shard_states[shard_name] = table_cursor_to_serialized_cursor(empty_cursor)


def _sync_table(
    keyspace_name: str,
    table_name: str,
    source: PlanetScaleSource,
    schema_metadata: SchemaMetadata,
    sync_state: dict,
    vstream_client: VStreamClient,
    binlog_expirations: BinlogExpirationSet,
) -> bool:
    """
    Sync selected shards for a single PlanetScale table, truncating first on initial sync
    or coordinating a table-wide truncate + recopy of all active shards on binlog expiration.
    Args:
        keyspace_name: Vitess keyspace name.
        table_name: MySQL table name.
        source: validated PlanetScaleSource configuration.
        schema_metadata: discovered SchemaMetadata containing table schemas.
        sync_state: mutable Fivetran sync state dictionary.
        vstream_client: active VStreamClient instance.
        binlog_expirations: collector for binlog expiration warnings.
    Returns:
        bool: True to continue syncing remaining tables, False if op.error stopped sync.
    """
    state_key = f"{keyspace_name}:{table_name}"
    ks_streams = sync_state.get("keyspaces", {}).get(keyspace_name, {}).get("streams", {})
    if state_key not in ks_streams:
        raise RuntimeError(f"Unable to read state for stream {state_key}")

    shard_states = ks_streams[state_key].get("shards", {})
    active_shards = _select_active_shards(shard_states, source)
    table_info = schema_metadata.tables[(keyspace_name, table_name)]
    serializer = TableRowSerializer(table_info)
    callbacks = _build_row_callbacks(keyspace_name, table_name, serializer)

    # Emit truncate before any Read calls only when no stored shard (active or excluded)
    # has durable progress, so switching the shard filter never erases another shard's rows.
    if _all_shards_have_no_progress(shard_states):
        op.truncate(schema=keyspace_name, table=table_name)

    for recopy_attempt in range(2):
        try:
            for shard_name, serialized_cursor in active_shards:
                should_continue = _sync_shard(
                    keyspace_name=keyspace_name,
                    table_name=table_name,
                    state_key=state_key,
                    shard_name=shard_name,
                    serialized_cursor=serialized_cursor,
                    table_info=table_info,
                    callbacks=callbacks,
                    sync_state=sync_state,
                    vstream_client=vstream_client,
                    binlog_expirations=binlog_expirations,
                )
                if not should_continue:
                    return False
            return True
        except BinlogExpirationError as exc:
            if recopy_attempt > 0:
                raise RuntimeError(
                    f"failed to recover table {table_name} after binlog expiration: {exc}"
                ) from exc
            # Coordinate a table-wide truncate and reset ALL stored shard cursors (including
            # temporarily excluded shards) so re-enabling any shard later triggers a full copy.
            _reset_table_shard_cursors(keyspace_name, shard_states, list(shard_states.keys()))
            op.truncate(schema=keyspace_name, table=table_name)
            active_shards = _select_active_shards(shard_states, source)
    return True


def sync_database(
    source: PlanetScaleSource,
    schema_metadata: SchemaMetadata,
    shards: list,
    state: dict,
    vstream_client: VStreamClient,
):
    """
    Execute the full PlanetScale sync across all discovered keyspaces, tables, and shards.
    Parity with cmd/internal/server/handlers/sync.go Sync.Handle().
    Args:
        source: validated PlanetScaleSource configuration.
        schema_metadata: discovered SchemaMetadata containing table schemas and ENUM/SET maps.
        shards: list of discovered Vitess shard names for source.database.
        state: incoming Fivetran sync state dictionary.
        vstream_client: initialized VStreamClient for streaming VStream events.
    """
    if not shards:
        raise RuntimeError(f"No shards found for database '{source.database}'")

    keyless_warning = keyless_tables_warning_message(schema_metadata.skipped_keyless_tables)
    if keyless_warning:
        log.warning(keyless_warning)
        op.warning(keyless_warning)

    binlog_expirations = BinlogExpirationSet()

    try:
        sync_state = initialize_sync_state(
            incoming_state=state,
            source=source,
            shards=shards,
            keyspace_tables=schema_metadata.keyspace_tables,
            on_warning_log=log.warning,
            on_warning_alert=op.warning,
        )

        for keyspace_name, table_names in schema_metadata.keyspace_tables.items():
            for table_name in table_names:
                should_continue = _sync_table(
                    keyspace_name=keyspace_name,
                    table_name=table_name,
                    source=source,
                    schema_metadata=schema_metadata,
                    sync_state=sync_state,
                    vstream_client=vstream_client,
                    binlog_expirations=binlog_expirations,
                )
                if not should_continue:
                    return

        # Save the progress by checkpointing the state. This is important for ensuring that
        # the sync process can resume from the correct position on next sync or interruptions.
        # You should checkpoint even if you are not using incremental sync, as it tells
        # Fivetran it is safe to write to destination.
        # For large datasets, checkpoint regularly (e.g., every N records) not only at the end.
        # Learn more about how and where to checkpoint by reading our best practices docs
        # (https://fivetran.com/docs/connector-sdk/best-practices)
        op.checkpoint(sync_state)
    finally:
        # Send at most one combined Warning for any binlog expirations (no-op if already flushed).
        _flush_binlog_warnings(binlog_expirations)


def update(configuration: dict, state: dict):
    """
    Define the update function, which is a required function, and is called by Fivetran during
    each sync. Syncs PlanetScale database tables incrementally using Vitess VStream.
    See the technical reference documentation for more details on the update function:
    https://fivetran.com/docs/connector-sdk/technical-reference/connector-sdk-methods#update
    Args:
        configuration: A dictionary containing connection details.
        state: A dictionary containing state information from previous runs.
               The state dictionary is empty for the first sync or for any full re-sync.
    """
    log.warning("Example: Databases : PlanetScale")
    validate_configuration(configuration=configuration)
    source = source_from_configuration(configuration)

    with MySQLClient(source) as mysql_client:
        builder = FiveTranSchemaBuilder(treat_tiny_int_as_boolean=source.treat_tiny_int_as_boolean)
        mysql_client.build_schema(source, builder)
        schema_metadata = builder.build()

        shards = mysql_client.get_vitess_shards(source)
        if not shards:
            raise RuntimeError(f"No shards found for database '{source.database}'")
        _verify_connectivity(source, mysql_client)

        with VStreamClient(source=source, mysql_client=mysql_client) as vstream_client:
            sync_database(
                source=source,
                schema_metadata=schema_metadata,
                shards=shards,
                state=state,
                vstream_client=vstream_client,
            )


# Create the connector object using the update, schema, and configuration_form functions
connector = Connector(
    update=update,
    schema=schema,
    configuration_form=configuration_form,
)

# Check if the script is being run as the main module.
# This is Python's standard entry method allowing your script to be run directly from the
# command line or IDE 'run' button.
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
    config_path = os.path.join(os.path.dirname(os.path.abspath(__file__)), "configuration.json")
    with open(config_path, "r", encoding="utf-8") as f:
        configuration = json.load(f)

    # Test the connector locally
    connector.debug(configuration=configuration)
