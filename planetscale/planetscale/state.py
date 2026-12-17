"""Wire-compatible sync state and base64 protobuf TableCursor serialization."""

# For encoding and decoding Partner-SDK-compatible base64 protobuf TableCursor blobs
import base64

# For deep-copying incoming Fivetran sync state before normalization
import copy

# For handling malformed protobuf payloads during TableCursor deserialization
from google.protobuf.message import DecodeError

# For formatting the customer-facing warning when legacy stale shards are removed
from planetscale.alerts import stale_shards_warning_message

# For accessing PlanetScaleSource configuration and shard filtering helpers
from planetscale.config import PlanetScaleSource

# For constructing and parsing psdbconnect.v1alpha1.TableCursor protobuf messages
from planetscale.proto import psdbconnect_v1alpha1_pb2


def table_cursor_to_serialized_cursor(cursor: psdbconnect_v1alpha1_pb2.TableCursor) -> dict:
    """
    Serialize a psdbconnect.v1alpha1.TableCursor into Partner SDK JSON dict format.
    Args:
        cursor: TableCursor protobuf message.
    Returns:
        dict: {"cursor": "<base64-encoded protobuf>"}.
    """
    raw = cursor.SerializeToString()
    return {"cursor": base64.b64encode(raw).decode("ascii")}


def serialized_cursor_to_table_cursor(
    serialized: dict,
) -> psdbconnect_v1alpha1_pb2.TableCursor:
    """
    Deserialize a Partner SDK SerializedCursor JSON dict into a TableCursor protobuf.
    Args:
        serialized: dictionary containing a base64-encoded "cursor" string.
    Returns:
        TableCursor: decoded protobuf cursor message.
    """
    if not isinstance(serialized, dict) or "cursor" not in serialized:
        raise ValueError("invalid serialized cursor: missing 'cursor' key")
    cursor_b64 = serialized.get("cursor") or ""
    try:
        decoded = base64.b64decode(cursor_b64, validate=True)
    except Exception as exc:
        raise ValueError(f"unable to decode table cursor: {exc}") from exc

    table_cursor = psdbconnect_v1alpha1_pb2.TableCursor()
    try:
        table_cursor.ParseFromString(decoded)
    except DecodeError as exc:
        raise ValueError(f"unable to deserialize table cursor: {exc}") from exc
    return table_cursor


def set_binlog_expiration_error(serialized_cursor: dict, error_message: str) -> dict:
    """
    Attach BINLOG_EXPIRATION_ERROR metadata onto a serialized cursor dict.
    Args:
        serialized_cursor: mutable serialized cursor dictionary.
        error_message: binlog expiration diagnostic string.
    Returns:
        dict: updated serialized cursor dictionary.
    """
    serialized_cursor["error_code"] = "BINLOG_EXPIRATION_ERROR"
    serialized_cursor["error_message"] = error_message
    return serialized_cursor


def table_cursor_has_progress(table_cursor: psdbconnect_v1alpha1_pb2.TableCursor) -> bool:
    """
    Return True if the cursor holds either a GTID position or historical copy LastKnownPk.
    Args:
        table_cursor: TableCursor protobuf message or None.
    Returns:
        bool: True if durable progress has been recorded.
    """
    if table_cursor is None:
        return False
    return bool(table_cursor.position) or table_cursor.HasField("last_known_pk")


def table_cursor_made_progress(
    before: psdbconnect_v1alpha1_pb2.TableCursor,
    after: psdbconnect_v1alpha1_pb2.TableCursor,
) -> bool:
    """
    Return True if after advanced position or last_known_pk relative to before.
    Args:
        before: previous TableCursor or None.
        after: updated TableCursor or None.
    Returns:
        bool: True if cursor state advanced.
    """
    if after is None:
        return False
    if before is None:
        return table_cursor_has_progress(after)
    if before.position != after.position:
        return True
    before_has_pk = before.HasField("last_known_pk")
    after_has_pk = after.HasField("last_known_pk")
    if before_has_pk != after_has_pk:
        return True
    if before_has_pk and after_has_pk:
        return before.last_known_pk.SerializeToString() != after.last_known_pk.SerializeToString()
    return False


def clone_table_cursor(
    table_cursor: psdbconnect_v1alpha1_pb2.TableCursor,
) -> psdbconnect_v1alpha1_pb2.TableCursor:
    """
    Return a deep copy of a TableCursor protobuf.
    Args:
        table_cursor: TableCursor protobuf message or None.
    Returns:
        TableCursor | None: cloned protobuf message or None.
    """
    if table_cursor is None:
        return None
    cloned = psdbconnect_v1alpha1_pb2.TableCursor()
    cloned.CopyFrom(table_cursor)
    return cloned


def _prune_stale_shards(
    keyspace_name: str,
    state_key: str,
    stream_shards: dict,
    shard_set: set,
    pruned_shards: dict,
    on_warning_log=None,
):
    """
    Drop legacy invalid shard keys containing '/' that are not in the discovered shard set.
    Args:
        keyspace_name: Vitess keyspace name.
        state_key: stream key ("<keyspace>:<table>").
        stream_shards: mutable dict of shard cursors for the stream.
        shard_set: set of discovered valid shard names.
        pruned_shards: accumulator dict mapping keyspace -> list of pruned shard names.
        on_warning_log: optional logger callback for each dropped shard.
    """
    stale_keys = [
        shard_name
        for shard_name in list(stream_shards.keys())
        if "/" in shard_name and shard_name not in shard_set
    ]
    for stale_shard in stale_keys:
        if on_warning_log is not None:
            on_warning_log(
                f'dropping invalid shard "{stale_shard}" from state of stream '
                f"{state_key} (written by an older connector version)"
            )
        del stream_shards[stale_shard]
        pruned_list = pruned_shards.setdefault(keyspace_name, [])
        if stale_shard not in pruned_list:
            pruned_list.append(stale_shard)


def _ensure_target_shards(
    keyspace_name: str,
    stream_shards: dict,
    source: PlanetScaleSource,
    shards: list,
    shard_set: set,
):
    """
    Ensure every discovered target shard has an initialized cursor entry in stream_shards.
    Args:
        keyspace_name: Vitess keyspace name.
        stream_shards: mutable dict of shard cursors for the stream.
        source: PlanetScaleSource configuration.
        shards: list of discovered Vitess shard names.
        shard_set: set of discovered Vitess shard names.
    """
    target_shards = shards
    configured = source.configured_shard_list()
    if configured:
        for shard_name in configured:
            if shard_name not in shard_set:
                raise ValueError(f"shard {shard_name} does not exist on the source database")
        target_shards = configured

    for shard in target_shards:
        if shard not in stream_shards:
            stream_shards[shard] = table_cursor_to_serialized_cursor(
                psdbconnect_v1alpha1_pb2.TableCursor(
                    shard=shard,
                    keyspace=keyspace_name,
                    position="",
                )
            )


def _normalize_stream_state(
    ks_streams: dict,
    keyspace_name: str,
    table_name: str,
    source: PlanetScaleSource,
    shards: list,
    shard_set: set,
    pruned_shards: dict,
    on_warning_log=None,
):
    """
    Initialize or normalize a single table stream state entry inside a keyspace.
    Args:
        ks_streams: mutable dict of stream states for the keyspace.
        keyspace_name: Vitess keyspace name.
        table_name: MySQL table name.
        source: PlanetScaleSource configuration.
        shards: list of discovered Vitess shard names.
        shard_set: set of discovered Vitess shard names.
        pruned_shards: accumulator dict mapping keyspace -> pruned shard names.
        on_warning_log: optional warning log callback.
    """
    state_key = f"{keyspace_name}:{table_name}"
    if state_key not in ks_streams:
        ks_streams[state_key] = source.get_initial_state(keyspace_name, shards)

    stream_state = ks_streams[state_key]
    if not isinstance(stream_state, dict) or not isinstance(stream_state.get("shards"), dict):
        stream_state = source.get_initial_state(keyspace_name, shards)
        ks_streams[state_key] = stream_state

    stream_shards = stream_state["shards"]
    _prune_stale_shards(
        keyspace_name=keyspace_name,
        state_key=state_key,
        stream_shards=stream_shards,
        shard_set=shard_set,
        pruned_shards=pruned_shards,
        on_warning_log=on_warning_log,
    )
    _ensure_target_shards(
        keyspace_name=keyspace_name,
        stream_shards=stream_shards,
        source=source,
        shards=shards,
        shard_set=shard_set,
    )


def _prune_undiscovered_streams(
    sync_state: dict,
    keyspace_tables: dict,
    on_warning_log=None,
):
    """
    Remove saved keyspaces and table streams that are no longer present in discovery.
    Ensures a table that is dropped and later recreated with the same name starts fresh
    with an initial truncate and historical copy.
    Args:
        sync_state: mutable Fivetran sync state dictionary.
        keyspace_tables: mapping of discovered keyspace name -> list of table names.
        on_warning_log: optional warning/info log callback.
    """
    keyspaces = sync_state["keyspaces"]
    for stale_ks in [ks for ks in list(keyspaces.keys()) if ks not in keyspace_tables]:
        if on_warning_log is not None:
            on_warning_log(f'dropping saved state for undiscovered keyspace "{stale_ks}"')
        del keyspaces[stale_ks]

    for keyspace_name, tables in keyspace_tables.items():
        ks_state = keyspaces.get(keyspace_name)
        if not isinstance(ks_state, dict) or not isinstance(ks_state.get("streams"), dict):
            continue
        expected_keys = {f"{keyspace_name}:{table_name}" for table_name in tables}
        streams = ks_state["streams"]
        for stale_stream in [sk for sk in list(streams.keys()) if sk not in expected_keys]:
            if on_warning_log is not None:
                on_warning_log(f'dropping saved state for undiscovered stream "{stale_stream}"')
            del streams[stale_stream]


def initialize_sync_state(
    incoming_state: dict,
    source: PlanetScaleSource,
    shards: list,
    keyspace_tables: dict,
    on_warning_log=None,
    on_warning_alert=None,
) -> dict:
    """
    Prepare and normalize Partner-SDK-compatible SyncState for the current sync.
    Parity with cmd/internal/server/types.go StateFromRequest:
    - Preserves existing keyspace -> stream -> shard cursors for discovered tables.
    - Prunes streams for tables or keyspaces absent from discovery so recreated tables
      start with a clean truncate and copy.
    - Initializes missing streams via source.get_initial_state().
    - Drops legacy invalid shards containing '/' not in discovered shards and emits
      one combined warning alert for all pruned shards.
    - Fills in any missing discovered shards with an empty TableCursor.
    Args:
        incoming_state: incoming Fivetran state dict.
        source: validated PlanetScaleSource configuration.
        shards: list of discovered Vitess shard names.
        keyspace_tables: mapping of keyspace name -> list of table names.
        on_warning_log: optional callback for logging dropped stale shards/streams.
        on_warning_alert: optional callback for emitting customer-facing warnings.
    Returns:
        dict: normalized wire-compatible sync state dictionary.
    """
    sync_state = copy.deepcopy(incoming_state) if isinstance(incoming_state, dict) else {}
    if "keyspaces" not in sync_state or not isinstance(sync_state["keyspaces"], dict):
        if sync_state and on_warning_log is not None:
            on_warning_log(
                "Saved state is from an incompatible connector format; starting a fresh sync"
            )
        sync_state = {"keyspaces": {}}

    _prune_undiscovered_streams(sync_state, keyspace_tables, on_warning_log=on_warning_log)

    pruned_shards = {}
    shard_set = set(shards)

    for keyspace_name, tables in keyspace_tables.items():
        ks_state = sync_state["keyspaces"].get(keyspace_name)
        if not isinstance(ks_state, dict):
            ks_state = {"streams": {}}
        if "streams" not in ks_state or not isinstance(ks_state["streams"], dict):
            ks_state["streams"] = {}

        for table_name in tables:
            _normalize_stream_state(
                ks_streams=ks_state["streams"],
                keyspace_name=keyspace_name,
                table_name=table_name,
                source=source,
                shards=shards,
                shard_set=shard_set,
                pruned_shards=pruned_shards,
                on_warning_log=on_warning_log,
            )

        sync_state["keyspaces"][keyspace_name] = ks_state

    warning_msg = stale_shards_warning_message(pruned_shards)
    if warning_msg and on_warning_alert is not None:
        on_warning_alert(warning_msg)

    return sync_state
