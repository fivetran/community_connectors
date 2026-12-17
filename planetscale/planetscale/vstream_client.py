"""Vitess VStream gRPC client and streaming sync loop (parity with lib/connect_client.go)."""

# For base64-encoding HTTP Basic gRPC credentials and recorded VStream chunks
import base64

# For monotonic checkpoint timers and exponential backoff sleeps
import time

# For TLS gRPC communication with PlanetScale's Vitess VStream endpoint
import grpc

# For catching specific MySQL errors during optional column-filter refreshes
import pymysql

# For HTTPS reachability checks against the PlanetScale host
import requests

# For classifying binlog-expiration and VStream schema-incompatibility errors
from planetscale.alerts import (
    is_binlogs_expiration_error,
    is_vstream_schema_incompatibility_error,
)

# For typed PlanetScale connection settings
from planetscale.config import PlanetScaleSource

# For compiled Vitess VStream and psdbconnect protobuf/gRPC definitions
from planetscale.proto import (
    binlogdata_pb2,
    psdbconnect_v1alpha1_pb2,
    query_pb2,
    topodata_pb2,
    vtgate_pb2,
    vtgateservice_pb2_grpc,
)

# For @action record-and-replay hooks without production overhead
from planetscale.replay_support import action, is_record_or_replay, is_replaying

# For cloning, comparing, and serializing wire-compatible TableCursor protobufs
from planetscale.state import (
    clone_table_cursor,
    table_cursor_has_progress,
    table_cursor_made_progress,
    table_cursor_to_serialized_cursor,
)

DEFAULT_CURSOR_CHECKPOINT_ROWS = 1000
DEFAULT_CURSOR_CHECKPOINT_INTERVAL_SECONDS = 600.0  # 10 minutes
DEFAULT_MAX_CONSECUTIVE_SYNC_TIMEOUTS = 5
DEFAULT_INITIAL_READ_DURATION_SECONDS = 60.0
DEFAULT_MAX_READ_DURATION_SECONDS = 3600.0
DEFAULT_TIMEOUT_MULTIPLIER = 2.8
DEFAULT_INITIAL_BACKOFF_SECONDS = 10.0
DEFAULT_MAX_BACKOFF_SECONDS = 300.0
DEFAULT_LATEST_CURSOR_TIMEOUT_SECONDS = 45.0
MAX_PEEK_RETRIES = 4
PEEK_RETRY_BASE_SECONDS = 2.0
TRANSIENT_GRPC_CODES = {
    grpc.StatusCode.UNAVAILABLE,
    grpc.StatusCode.RESOURCE_EXHAUSTED,
}


class BinlogExpirationError(RuntimeError):
    """Raised when PlanetScale purged required binary logs for a shard's saved position."""

    def __init__(self, keyspace: str, table: str, shard: str, message: str):
        """
        Initialize a BinlogExpirationError with coordinates of the expired stream.
        Args:
            keyspace: Vitess keyspace name.
            table: MySQL table name.
            shard: Vitess shard identifier.
            message: Original error text from PlanetScale.
        """
        super().__init__(keyspace, table, shard, message)
        self.keyspace = keyspace
        self.table = table
        self.shard = shard
        self.message = message

    def __str__(self):
        """Return a readable binlog expiration diagnostic string."""
        return self.message


class _PrematureStreamEOFError(RuntimeError):
    """Raised when the VStream RPC closes cleanly before copy completion or target VGTID."""

    def __init__(self, message: str):
        """
        Initialize a _PrematureStreamEOFError with diagnostic text.
        Args:
            message: Description of the premature stream close.
        """
        super().__init__(message)


class _VStreamFieldList(list):
    """List of query.Field entries carrying FieldEvent.enum_set_string_values metadata."""

    def __init__(self, fields, enum_set_string_values: bool = False):
        """
        Initialize the field list with its FieldEvent enum_set_string_values flag.
        Args:
            fields: Iterable of query_pb2.Field messages.
            enum_set_string_values: True when ENUM/SET cells arrive as literal strings.
        """
        super().__init__(fields)
        self.enum_set_string_values = bool(enum_set_string_values)


class _ReplayedRpcError(grpc.RpcError):
    """Lightweight grpc.RpcError reconstructed from a recorded/replayed rpc_error chunk."""

    def __init__(self, code_name: str, details: str):
        """
        Initialize a synthetic RpcError with gRPC status code name and details.
        Args:
            code_name: grpc.StatusCode enum member name.
            details: Human-readable gRPC error message.
        """
        super().__init__(code_name, details)
        self._code = getattr(grpc.StatusCode, code_name, grpc.StatusCode.UNKNOWN)
        self._details = details

    def code(self):
        """Return the gRPC status code."""
        return self._code

    def details(self):
        """Return the gRPC error details string."""
        return self._details

    def __str__(self):
        """Format the replayed gRPC error as a readable string."""
        return f"RpcError(code={self._code.name}, details={self._details})"


@action(
    "check_edge_reachable",
    match=lambda source, timeout_seconds=2.0: {
        "host": source.host,
        "database": source.database,
    },
)
def check_edge_reachable(source: PlanetScaleSource, timeout_seconds: float = 2.0) -> bool:
    """
    Check HTTPS reachability to the PlanetScale host (parity with checkEdgePassword).
    Args:
        source: Validated PlanetScaleSource configuration.
        timeout_seconds: HTTP request timeout in seconds.
    Returns:
        bool: True if the PlanetScale edge host is reachable over HTTPS.
    """
    try:
        with requests.get(f"https://{source.host}", timeout=timeout_seconds):
            pass
    except requests.RequestException as exc:
        raise RuntimeError(
            f'The database "{source.database}", hosted at "{source.host}", '
            f"is inaccessible from this process: {exc}"
        ) from exc
    return True


def build_basic_auth_metadata(username: str, password: str) -> list:
    """
    Build gRPC metadata matching planetscale/psdb/auth.NewBasicAuth.
    Args:
        username: PlanetScale database username.
        password: PlanetScale database password.
    Returns:
        list: Single-entry gRPC metadata tuple list.
    """
    token = base64.b64encode(f"{username}:{password}".encode("utf-8")).decode("ascii")
    return [("authorization", f"Basic {token}")]


def grpc_target_address(host: str) -> str:
    """
    Append default TLS port :443 when host does not include an explicit port.
    Args:
        host: Hostname or host:port string.
    Returns:
        str: Normalized host:port target address.
    """
    if ":" in host:
        return host
    return f"{host}:443"


def quote_vstream_identifier(identifier: str) -> str:
    """
    Backtick-quote a MySQL table or column identifier for VStream filter SQL.
    Args:
        identifier: Raw identifier name.
    Returns:
        str: Backtick-quoted SQL identifier.
    """
    return "`" + identifier.replace("`", "``") + "`"


def join_vstream_columns(columns: list) -> str:
    """
    Format column list for VStream SELECT filter, falling back to '*' when empty.
    Args:
        columns: List of column names to project.
    Returns:
        str: Comma-separated quoted column list or '*'.
    """
    if not columns:
        return "*"
    quoted = [quote_vstream_identifier(c.strip()) for c in columns if c and c.strip()]
    return ",".join(quoted) if quoted else "*"


def normalize_vstream_table_name(table_name: str) -> str:
    """
    Strip optional '<keyspace>.' prefix from a VStream event table name.
    Args:
        table_name: Raw VStream table name.
    Returns:
        str: Unqualified table name.
    """
    if "." in table_name:
        return table_name.rsplit(".", 1)[1]
    return table_name


def build_vstream_request(
    table_name: str,
    columns: list,
    tc: psdbconnect_v1alpha1_pb2.TableCursor,
    tablet_type: int,
) -> vtgate_pb2.VStreamRequest:
    """
    Build a Vitess VStreamRequest matching lib/connect_client.go buildVStreamRequest.
    Args:
        table_name: Table name to stream.
        columns: Selected column names (empty selects '*').
        tc: Starting TableCursor containing keyspace, shard, position, and optional last_known_pk.
        tablet_type: Vitess topodata_pb2 tablet type enum value.
    Returns:
        vtgate_pb2.VStreamRequest: Constructed VStream request protobuf.
    """
    shard_gtid = binlogdata_pb2.ShardGtid(
        keyspace=tc.keyspace,
        shard=tc.shard,
        gtid=tc.position,
    )
    if tc.HasField("last_known_pk"):
        shard_gtid.table_p_ks.append(
            binlogdata_pb2.TableLastPK(
                table_name=table_name,
                lastpk=tc.last_known_pk,
            )
        )

    cols_sql = join_vstream_columns(columns)
    table_sql = quote_vstream_identifier(table_name)
    return vtgate_pb2.VStreamRequest(
        tablet_type=tablet_type,
        vgtid=binlogdata_pb2.VGtid(shard_gtids=[shard_gtid]),
        filter=binlogdata_pb2.Filter(
            rules=[
                binlogdata_pb2.Rule(
                    match=table_name,
                    filter=f"SELECT {cols_sql} FROM {table_sql}",
                )
            ]
        ),
        flags=vtgate_pb2.VStreamFlags(
            minimize_skew=True,
            cells="planetscale_operator_default",
        ),
    )


def _last_known_pk_for_table(table_pks, table_name: str):
    """
    Extract the QueryResult lastpk for table_name from a ShardGtid.table_p_ks list.
    Args:
        table_pks: Repeated TableLastPK entries.
        table_name: Unqualified table name to match.
    Returns:
        query_pb2.QueryResult or None: Matching LastKnownPk if present.
    """
    for table_pk in table_pks:
        if normalize_vstream_table_name(table_pk.table_name) == table_name:
            if table_pk.HasField("lastpk"):
                return table_pk.lastpk
    return None


def _validate_last_known_pk_fields(last_pk: query_pb2.QueryResult, table_name: str):
    """
    Ensure a non-empty LastKnownPk carries field metadata required for resume.
    Args:
        last_pk: QueryResult representing the last copied primary key.
        table_name: Table name for error context.
    """
    if last_pk is not None and len(last_pk.fields) == 0:
        raise RuntimeError(
            f"VStream copy cursor for table {table_name} is missing LastKnownPk field metadata"
        )


def _table_cursor_from_vgtid(
    cursor: psdbconnect_v1alpha1_pb2.TableCursor,
    vgtid: binlogdata_pb2.VGtid,
    table_name: str,
    is_copy_in_progress: bool = False,
) -> tuple:
    """
    Advance a TableCursor from a VStream VGTID event for the matching keyspace and shard.
    During an initial copy, a snapshot VGTID without a resumable LastKnownPk is tracked in
    latest_position without overwriting cursor.position so an early timeout restarts the copy
    cleanly instead of skipping rows.
    Args:
        cursor: Current TableCursor.
        vgtid: Incoming VGtid protobuf from a VEvent.
        table_name: Table name for matching TableLastPK entries.
        is_copy_in_progress: True while the table's initial copy has not yet completed.
    Returns:
        tuple: (updated_cursor, announced_gtid_or_empty_str).
    """
    if vgtid is None:
        return cursor, ""
    for shard_gtid in vgtid.shard_gtids:
        if shard_gtid.keyspace != cursor.keyspace or shard_gtid.shard != cursor.shard:
            continue
        announced_gtid = shard_gtid.gtid or ""
        last_pk = _last_known_pk_for_table(shard_gtid.table_p_ks, table_name)
        if is_copy_in_progress and last_pk is None:
            return cursor, announced_gtid
        next_cursor = clone_table_cursor(cursor)
        if announced_gtid:
            next_cursor.position = announced_gtid
        if last_pk is not None:
            _validate_last_known_pk_fields(last_pk, table_name)
            next_cursor.last_known_pk.CopyFrom(last_pk)
        else:
            next_cursor.ClearField("last_known_pk")
        return next_cursor, announced_gtid
    return cursor, ""


def _table_cursor_from_last_pk(
    cursor: psdbconnect_v1alpha1_pb2.TableCursor,
    event: binlogdata_pb2.LastPKEvent,
    table_name: str,
    latest_position: str = "",
    is_copy_in_progress: bool = True,
) -> tuple:
    """
    Advance or clear LastKnownPk on a TableCursor from a VStream LASTPK event.
    Args:
        cursor: Current TableCursor.
        event: Incoming LastPKEvent protobuf.
        table_name: Table name to match.
        latest_position: Newest VGTID position announced on the stream.
        is_copy_in_progress: Current copy-in-progress flag.
    Returns:
        tuple: (updated_cursor, next_is_copy_in_progress).
    """
    if event is None or not event.HasField("table_last_p_k"):
        return cursor, is_copy_in_progress
    if normalize_vstream_table_name(event.table_last_p_k.table_name) != table_name:
        return cursor, is_copy_in_progress
    next_cursor = clone_table_cursor(cursor)
    if event.completed:
        if latest_position and not next_cursor.position:
            next_cursor.position = latest_position
        next_cursor.ClearField("last_known_pk")
        return next_cursor, False
    if event.table_last_p_k.HasField("lastpk"):
        last_pk = event.table_last_p_k.lastpk
        if len(last_pk.rows) == 0:
            return cursor, is_copy_in_progress
        _validate_last_known_pk_fields(last_pk, table_name)
        if latest_position and not next_cursor.position:
            next_cursor.position = latest_position
        next_cursor.last_known_pk.CopyFrom(last_pk)
        return next_cursor, True
    return cursor, is_copy_in_progress


def vgtid_position_for_shard(events, keyspace: str, shard: str) -> str:
    """
    Return the first non-empty GTID for (keyspace, shard) from a list of VEvents.
    Args:
        events: Iterable of binlogdata_pb2.VEvent messages.
        keyspace: Target keyspace name.
        shard: Target shard name.
    Returns:
        str: Matching GTID string, or empty string if absent.
    """
    for event in events:
        if event.type != binlogdata_pb2.VGTID:
            continue
        for shard_gtid in event.vgtid.shard_gtids:
            if shard_gtid.keyspace == keyspace and shard_gtid.shard == shard and shard_gtid.gtid:
                return shard_gtid.gtid
    return ""


def _should_checkpoint_cursor(
    tc: psdbconnect_v1alpha1_pb2.TableCursor,
    records_since_checkpoint: int,
    last_checkpoint_mono: float,
    checkpoint_rows: int,
    checkpoint_interval: float,
) -> bool:
    """
    Decide whether to emit a periodic checkpoint during historical copy or committed CDC.
    Args:
        tc: Safe resumable TableCursor (either LastKnownPk or committed CDC GTID).
        records_since_checkpoint: Records processed since the last checkpoint.
        last_checkpoint_mono: Monotonic timestamp of the previous checkpoint.
        checkpoint_rows: Row threshold before checkpointing.
        checkpoint_interval: Elapsed seconds threshold before checkpointing.
    Returns:
        bool: True if a periodic checkpoint should be emitted.
    """
    if not table_cursor_has_progress(tc) or records_since_checkpoint == 0:
        return False
    if checkpoint_rows > 0 and records_since_checkpoint >= checkpoint_rows:
        return True
    elapsed = time.monotonic() - last_checkpoint_mono
    if checkpoint_interval > 0 and elapsed >= checkpoint_interval:
        return True
    return False


def _has_partial_json(change: binlogdata_pb2.RowChange) -> bool:
    """
    Return True when a VStream RowChange carries a partial JSON patch expression.
    Args:
        change: Incoming binlogdata_pb2.RowChange.
    Returns:
        bool: True if any JSON column uses partial JSON logging.
    """
    return change.HasField("json_partial_values") and any(change.json_partial_values.cols)


def _is_partial_row_image(change: binlogdata_pb2.RowChange) -> bool:
    """
    Return True when a VStream RowChange after-image omits columns via data_columns bitmap.
    Args:
        change: Incoming binlogdata_pb2.RowChange.
    Returns:
        bool: True if any column bit in data_columns is unset.
    """
    if not change.HasField("data_columns"):
        return False
    bitmap = change.data_columns
    for col_idx in range(bitmap.count):
        byte_idx = col_idx // 8
        byte_val = bitmap.cols[byte_idx] if byte_idx < len(bitmap.cols) else 0
        if not (byte_val >> (col_idx % 8)) & 1:
            return True
    return False


def _validate_row_change(table_name: str, change: binlogdata_pb2.RowChange):
    """
    Reject partial JSON values and partial row images before mutating the destination.
    Args:
        table_name: Target table name for diagnostics.
        change: Incoming binlogdata_pb2.RowChange.
    Raises:
        RuntimeError: if the change contains partial JSON or a partial row image.
    """
    if _has_partial_json(change):
        raise RuntimeError(
            f"Table '{table_name}' sent an update with a partial JSON value, which this "
            "connector cannot apply. The sync stops instead of writing an incomplete JSON value."
        )
    if change.HasField("after") and _is_partial_row_image(change):
        raise RuntimeError(
            f"Table '{table_name}' sent an update with a partial row image, which this "
            "connector cannot apply because omitted columns would overwrite destination values "
            "with NULL. The source must log full row images."
        )


def _is_transaction_end(event_type: int) -> bool:
    """
    Return True when a VStream event type marks the end of a source transaction.
    Args:
        event_type: binlogdata_pb2.VEventType integer value.
    Returns:
        bool: True for COMMIT, DDL, or OTHER events.
    """
    return event_type in (binlogdata_pb2.COMMIT, binlogdata_pb2.DDL, binlogdata_pb2.OTHER)


def _handle_row_event(
    table_name: str,
    row_event: binlogdata_pb2.RowEvent,
    fields_by_table: dict,
    on_insert,
    on_delete,
    on_update,
) -> int:
    """
    Dispatch each RowChange in a VStream ROW event to insert, delete, or update callbacks.
    Args:
        table_name: Expected unqualified table name.
        row_event: Incoming binlogdata_pb2.RowEvent.
        fields_by_table: Cached FIELD definitions keyed by raw and normalized table name.
        on_insert: Callback for insert rows.
        on_delete: Callback for delete rows.
        on_update: Callback for update rows.
    Returns:
        int: Number of row changes processed.
    """
    if normalize_vstream_table_name(row_event.table_name) != table_name:
        return 0
    fields = fields_by_table.get(row_event.table_name) or fields_by_table.get(
        normalize_vstream_table_name(row_event.table_name)
    )
    if not fields:
        raise RuntimeError(f"missing VStream fields for table {row_event.table_name}")

    processed = 0
    for change in row_event.row_changes:
        _validate_row_change(table_name, change)
        has_after = change.HasField("after")
        has_before = change.HasField("before")
        if has_after and not has_before:
            if on_insert is not None:
                on_insert(fields, change.after)
            processed += 1
        elif has_before and not has_after:
            if on_delete is not None:
                on_delete(fields, change.before)
            processed += 1
        elif has_before and has_after:
            if on_update is not None:
                on_update(fields, change.before, change.after)
            processed += 1
    return processed


def _handle_vstream_event(
    table_name: str,
    tc: psdbconnect_v1alpha1_pb2.TableCursor,
    latest_position: str,
    is_copy_in_progress: bool,
    event: binlogdata_pb2.VEvent,
    fields_by_table: dict,
    on_insert,
    on_delete,
    on_update,
):
    """
    Apply a single VEvent and return updated cursor and copy-tracking state.
    Args:
        table_name: Target unqualified table name.
        tc: Current TableCursor.
        latest_position: Newest VGTID position announced on the stream.
        is_copy_in_progress: True while the table's initial copy has not yet completed.
        event: Incoming binlogdata_pb2.VEvent.
        fields_by_table: Mutable cache of table FIELD metadata.
        on_insert: Callback for inserts.
        on_delete: Callback for deletes.
        on_update: Callback for updates.
    Returns:
        tuple: (next_cursor, next_latest_pos, next_is_copy, record_count, copy_completed).
    """
    ev_type = event.type
    if ev_type == binlogdata_pb2.FIELD and event.HasField("field_event"):
        raw_name = event.field_event.table_name
        fields = _VStreamFieldList(
            event.field_event.fields,
            enum_set_string_values=event.field_event.enum_set_string_values,
        )
        fields_by_table[raw_name] = fields
        fields_by_table[normalize_vstream_table_name(raw_name)] = fields
        return tc, latest_position, is_copy_in_progress, 0, False

    if ev_type == binlogdata_pb2.ROW and event.HasField("row_event"):
        count = _handle_row_event(
            table_name, event.row_event, fields_by_table, on_insert, on_delete, on_update
        )
        return tc, latest_position, is_copy_in_progress, count, False

    if ev_type == binlogdata_pb2.VGTID:
        next_tc, announced = _table_cursor_from_vgtid(
            tc, event.vgtid, table_name, is_copy_in_progress=is_copy_in_progress
        )
        return next_tc, announced or latest_position, is_copy_in_progress, 0, False

    if ev_type == binlogdata_pb2.LASTPK:
        next_tc, next_copy = _table_cursor_from_last_pk(
            tc,
            event.last_p_k_event,
            table_name,
            latest_position=latest_position,
            is_copy_in_progress=is_copy_in_progress,
        )
        return next_tc, latest_position, next_copy, 0, False

    if ev_type == binlogdata_pb2.COPY_COMPLETED:
        next_tc = clone_table_cursor(tc)
        if latest_position:
            next_tc.position = latest_position
        next_tc.ClearField("last_known_pk")
        return next_tc, latest_position, False, 0, True

    return tc, latest_position, is_copy_in_progress, 0, False


def _is_deadline_exceeded(err: Exception) -> bool:
    """
    Return True when err is a gRPC DEADLINE_EXCEEDED RpcError.
    Args:
        err: Exception returned by _sync_once.
    Returns:
        bool: True if gRPC deadline exceeded.
    """
    return isinstance(err, grpc.RpcError) and err.code() == grpc.StatusCode.DEADLINE_EXCEEDED


def _is_retryable_stream_error(err: Exception) -> bool:
    """
    Return True when err is a retryable transient gRPC error or premature VStream EOF.
    Args:
        err: Exception returned by _sync_once.
    Returns:
        bool: True if error is transient and worth retrying with backoff.
    """
    if isinstance(err, _PrematureStreamEOFError):
        return True
    return isinstance(err, grpc.RpcError) and err.code() in TRANSIENT_GRPC_CODES


def _match_vstream_chunk(
    self,
    stream_iter,
    keyspace,
    table_name,
    shard,
    position,
    has_last_pk,
    tablet_type,
    attempt,
    seq,
):
    """Build the @action replay match key for a single recorded VStream chunk."""
    return {
        "keyspace": keyspace,
        "table": table_name,
        "shard": shard,
        "position": position,
        "has_last_pk": has_last_pk,
        "tablet_type": int(tablet_type),
        "attempt": attempt,
        "seq": seq,
    }


class VStreamClient:
    """Streams Vitess VStream events over a reusable TLS gRPC channel with Basic auth."""

    def __init__(
        self,
        source: PlanetScaleSource,
        mysql_client=None,
        vstream_fn=None,
        cursor_checkpoint_rows: int = DEFAULT_CURSOR_CHECKPOINT_ROWS,
        cursor_checkpoint_interval: float = DEFAULT_CURSOR_CHECKPOINT_INTERVAL_SECONDS,
        max_consecutive_sync_timeouts: int = DEFAULT_MAX_CONSECUTIVE_SYNC_TIMEOUTS,
        initial_read_duration: float = DEFAULT_INITIAL_READ_DURATION_SECONDS,
        max_read_duration: float = DEFAULT_MAX_READ_DURATION_SECONDS,
        initial_backoff: float = DEFAULT_INITIAL_BACKOFF_SECONDS,
        max_backoff: float = DEFAULT_MAX_BACKOFF_SECONDS,
        latest_cursor_timeout: float = DEFAULT_LATEST_CURSOR_TIMEOUT_SECONDS,
        sleep_fn=None,
    ):
        """
        Initialize a reusable PlanetScale Vitess VStream gRPC client.
        Args:
            source: Validated PlanetScaleSource configuration.
            mysql_client: Optional MySQLClient used for column filtering.
            vstream_fn: Optional VStream stream factory override for tests.
            cursor_checkpoint_rows: Row cadence for mid-copy LastKnownPk checkpoints.
            cursor_checkpoint_interval: Time cadence (seconds) for mid-copy checkpoints.
            max_consecutive_sync_timeouts: Max consecutive no-progress timeouts before stopping.
            initial_read_duration: Initial per-pass VStream timeout in seconds.
            max_read_duration: Maximum per-pass VStream timeout in seconds.
            initial_backoff: Initial backoff delay in seconds after a no-progress timeout.
            max_backoff: Maximum backoff delay in seconds.
            latest_cursor_timeout: Timeout in seconds for peeking the current stop VGTID.
            sleep_fn: Optional sleep callable override for tests.
        """
        self.source = source
        self.mysql_client = mysql_client
        self._vstream_fn = vstream_fn
        self.cursor_checkpoint_rows = cursor_checkpoint_rows
        self.cursor_checkpoint_interval = cursor_checkpoint_interval
        self.max_consecutive_sync_timeouts = max_consecutive_sync_timeouts
        self.initial_read_duration = initial_read_duration
        self.max_read_duration = max_read_duration
        self.initial_backoff = initial_backoff
        self.max_backoff = max_backoff
        self.latest_cursor_timeout = latest_cursor_timeout
        self._sleep = sleep_fn or time.sleep
        self._channel = None
        self._stub = None
        self._metadata = build_basic_auth_metadata(source.username, source.password)

    def __enter__(self):
        """Enter context manager returning self."""
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        """Close the reusable gRPC channel on context exit."""
        self.close()
        return False

    def close(self):
        """Close the reusable gRPC channel."""
        if self._channel is not None:
            self._channel.close()
            self._channel = None
            self._stub = None

    def _get_stub(self) -> vtgateservice_pb2_grpc.VitessStub:
        """
        Create or return the cached TLS gRPC VitessStub.
        Returns:
            vtgateservice_pb2_grpc.VitessStub: Reusable VStream stub.
        """
        if self._stub is None:
            target = grpc_target_address(self.source.host)
            options = [
                ("grpc.max_receive_message_length", -1),
                ("grpc.max_send_message_length", -1),
                ("grpc.keepalive_time_ms", 30000),
                ("grpc.keepalive_timeout_ms", 10000),
                ("grpc.keepalive_permit_without_calls", 1),
            ]
            self._channel = grpc.secure_channel(
                target,
                grpc.ssl_channel_credentials(),
                options=options,
            )
            self._stub = vtgateservice_pb2_grpc.VitessStub(self._channel)
        return self._stub

    def _open_vstream(self, request: vtgate_pb2.VStreamRequest, timeout: float):
        """
        Open a VStream server-streaming RPC using the configured stub or test factory.
        Args:
            request: VStreamRequest protobuf.
            timeout: Per-RPC timeout in seconds.
        Returns:
            Iterable: Server-streaming VStreamResponse iterator.
        """
        if self._vstream_fn is not None:
            return self._vstream_fn(request, timeout)
        stub = self._get_stub()
        return stub.VStream(request, timeout=timeout, metadata=self._metadata)

    def _filter_existing_columns(
        self, keyspace: str, table_name: str, columns: list, on_info=None, preamble: str = ""
    ) -> list:
        """
        Intersect requested columns with live MySQL columns, logging fallback on MySQL errors.
        Args:
            keyspace: Vitess keyspace name.
            table_name: Table name within keyspace.
            columns: Requested column names.
            on_info: Optional info logging callback.
            preamble: Log message prefix.
        Returns:
            list: Filtered column names.
        """
        if self.mysql_client is None:
            return list(columns)
        try:
            discovered = self.mysql_client.get_keyspace_table_columns(keyspace, table_name)
        except pymysql.MySQLError as exc:
            if on_info:
                on_info(
                    f"{preamble}Couldn't fetch existing columns, falling back to requested "
                    f"columns: {exc}"
                )
            return list(columns)
        col_set = {col.name for col in discovered}
        return [c for c in columns if c in col_set]

    def _peek_once(self, shard: str, keyspace: str, table_name: str, tablet_type: int) -> str:
        """
        Perform a single VStream peek at Position='current' to read the latest shard GTID.
        Args:
            shard: Target shard name.
            keyspace: Target keyspace name.
            table_name: Target table name.
            tablet_type: Vitess tablet type enum.
        Returns:
            str: Latest non-empty GTID string.
        """
        request = build_vstream_request(
            table_name=table_name,
            columns=[],
            tc=psdbconnect_v1alpha1_pb2.TableCursor(
                shard=shard,
                keyspace=keyspace,
                position="current",
            ),
            tablet_type=tablet_type,
        )
        stream = self._open_vstream(request, timeout=self.latest_cursor_timeout)
        try:
            for response in stream:
                position = vgtid_position_for_shard(response.events, keyspace, shard)
                if position:
                    return position
            raise RuntimeError("VStream ended before returning current VGTID position")
        finally:
            cancel = getattr(stream, "cancel", None)
            if callable(cancel):
                cancel()

    @action(
        "vstream_get_latest_cursor",
        match=lambda self, shard, keyspace, table_name, tablet_type: {
            "keyspace": keyspace,
            "shard": shard,
            "table": table_name,
            "tablet_type": int(tablet_type),
        },
    )
    def get_latest_cursor_position(
        self,
        shard: str,
        keyspace: str,
        table_name: str,
        tablet_type: int,
    ) -> str:
        """
        Peek VStream at Position='current' with retry backoff on transient gRPC errors.
        Args:
            shard: Target shard name.
            keyspace: Target keyspace name.
            table_name: Target table name.
            tablet_type: Vitess tablet type enum.
        Returns:
            str: Latest stopping VGTID for this sync pass.
        """
        for attempt in range(MAX_PEEK_RETRIES):
            try:
                return self._peek_once(shard, keyspace, table_name, tablet_type)
            except grpc.RpcError as exc:
                if exc.code() not in TRANSIENT_GRPC_CODES or attempt == MAX_PEEK_RETRIES - 1:
                    raise
                delay = min(self.max_backoff, PEEK_RETRY_BASE_SECONDS * (2**attempt))
                self._sleep(delay)
        raise RuntimeError("Unable to peek latest VStream cursor position")

    @action("vstream_next_chunk", match=_match_vstream_chunk)
    def _next_vstream_chunk(
        self,
        stream_iter,
        keyspace: str,
        table_name: str,
        shard: str,
        position: str,
        has_last_pk: bool,
        tablet_type: int,
        attempt: int,
        seq: int,
    ) -> dict:
        """
        Read one VStreamResponse chunk as a JSON-serializable envelope (record/replay only).
        Args:
            stream_iter: Live VStream iterator (None during replay).
            keyspace: Vitess keyspace name.
            table_name: Table name being streamed.
            shard: Shard name being streamed.
            position: Starting GTID for this pass.
            has_last_pk: Whether this pass started with a LastKnownPk.
            tablet_type: Vitess tablet type enum.
            attempt: 1-based pass attempt counter.
            seq: 0-based chunk sequence index within this pass.
        Returns:
            dict: Envelope with kind 'response', 'eof', or 'rpc_error'.
        """
        try:
            response = next(stream_iter)
            return {
                "kind": "response",
                "payload_b64": base64.b64encode(response.SerializeToString()).decode("ascii"),
            }
        except StopIteration:
            return {"kind": "eof"}
        except grpc.RpcError as exc:
            code = exc.code()
            code_name = code.name if hasattr(code, "name") else str(code)
            details = exc.details() if callable(getattr(exc, "details", None)) else str(exc)
            return {"kind": "rpc_error", "code": code_name, "details": details}

    def _handle_non_timeout_error(
        self,
        err: Exception,
        table_name: str,
        current_position: psdbconnect_v1alpha1_pb2.TableCursor,
        preamble: str,
        on_warning,
        on_binlog_expiration,
    ):
        """
        Classify non-timeout VStream errors: raise BinlogExpirationError or permanent error.
        Args:
            err: Error raised by _sync_once.
            table_name: Target table name.
            current_position: TableCursor for this shard.
            preamble: Log message prefix.
            on_warning: Optional warning log callback.
            on_binlog_expiration: Optional callback recording expired (keyspace, table, shard).
        Raises:
            BinlogExpirationError: when binary logs expired and a table-wide truncate+recopy
                is required.
            RuntimeError: on unrecoverable VStream schema incompatibility.
            Exception: re-raises any other permanent error immediately.
        """
        if on_warning:
            on_warning(f"{preamble}Got error [{err}] after non-timeout error")

        if is_binlogs_expiration_error(err):
            if on_warning:
                on_warning(
                    f"{preamble}Binlogs have expired; requesting table-wide truncate and recopy"
                )
            if on_binlog_expiration:
                on_binlog_expiration(current_position.keyspace, table_name, current_position.shard)
            raise BinlogExpirationError(
                current_position.keyspace, table_name, current_position.shard, str(err)
            ) from err

        if is_vstream_schema_incompatibility_error(err):
            raise RuntimeError(
                f"PlanetScale VStream cannot continue incremental replication for table "
                f"{table_name} after a schema change; run a Fivetran historical re-sync "
                f"for this connection to recover: {err}"
            ) from err

        raise err

    def _handle_transient_stream_error(
        self,
        err: Exception,
        made_progress: bool,
        consecutive_transient: int,
        backoff_duration: float,
        preamble: str,
        on_warning,
    ) -> tuple:
        """
        Retry transient gRPC streaming errors (UNAVAILABLE/RESOURCE_EXHAUSTED) with backoff.
        Args:
            err: Transient grpc.RpcError from _sync_once.
            made_progress: Whether the saved cursor advanced before the drop.
            consecutive_transient: Consecutive no-progress transient errors so far.
            backoff_duration: Current backoff sleep duration in seconds.
            preamble: Log prefix.
            on_warning: Optional warning logger.
        Returns:
            tuple: (next_consecutive_transient, next_backoff_duration).
        Raises:
            Exception: re-raises err once consecutive no-progress attempts are exhausted.
        """
        if made_progress:
            next_count = 0
            sleep_for = self.initial_backoff
        else:
            next_count = consecutive_transient + 1
            sleep_for = backoff_duration
            if next_count >= self.max_consecutive_sync_timeouts:
                if on_warning:
                    on_warning(
                        f"{preamble}Transient VStream error persisted for {next_count} "
                        f"consecutive attempts without progress: {err}"
                    )
                raise err

        if on_warning:
            on_warning(
                f"{preamble}Transient VStream error [{err}]; retrying in {sleep_for}s "
                f"(attempt {next_count}/{self.max_consecutive_sync_timeouts})"
            )
        self._sleep(sleep_for)
        return next_count, min(sleep_for * 2.0, self.max_backoff)

    def _handle_timeout(
        self,
        table_name: str,
        made_progress: bool,
        consecutive_timeouts: int,
        read_duration: float,
        backoff_duration: float,
        preamble: str,
        on_info,
        on_warning,
        on_warning_alert,
    ):
        """
        Update adaptive timeout and exponential backoff state after a DEADLINE_EXCEEDED error.
        Args:
            table_name: Target table name.
            made_progress: Whether cursor advanced before timeout.
            consecutive_timeouts: Current count of consecutive no-progress timeouts.
            read_duration: Current per-pass timeout in seconds.
            backoff_duration: Current backoff sleep in seconds.
            preamble: Log prefix.
            on_info: Optional info logger.
            on_warning: Optional warning logger.
            on_warning_alert: Optional Fivetran warning alert emitter.
        Returns:
            tuple: (should_stop, next_consecutive_timeouts, next_read_duration, next_backoff).
        """
        next_read = min(read_duration * DEFAULT_TIMEOUT_MULTIPLIER, self.max_read_duration)

        if made_progress:
            if on_info:
                on_info(
                    f"{preamble}Timeout occurred after cursor progress; resetting "
                    f"no-progress timeout counter (was {consecutive_timeouts})"
                )
                on_info(f"{preamble}Increased read timeout to: {next_read}s")
            return False, 0, next_read, self.initial_backoff

        next_timeouts = consecutive_timeouts + 1
        if on_info:
            on_info(
                f"{preamble}Timeout occurred without cursor progress "
                f"({next_timeouts}/{self.max_consecutive_sync_timeouts} "
                "consecutive no-progress timeouts)"
            )

        if next_timeouts >= self.max_consecutive_sync_timeouts:
            warning_message = (
                f"Timeout occurred while reading table {table_name} after "
                f"{next_timeouts} consecutive attempts without cursor progress. "
                "Stopping sync."
            )
            if on_warning_alert:
                on_warning_alert(warning_message)
            elif on_warning:
                on_warning(warning_message)
            return True, next_timeouts, next_read, backoff_duration

        if on_info:
            on_info(f"{preamble}Applying backoff delay: {backoff_duration}s")
        self._sleep(backoff_duration)
        next_backoff = min(backoff_duration * 2.0, self.max_backoff)
        if on_info:
            on_info(f"{preamble}Increased read timeout to: {next_read}s")
        return False, next_timeouts, next_read, next_backoff

    def read(
        self,
        table_name: str,
        columns: list,
        last_known_position: psdbconnect_v1alpha1_pb2.TableCursor,
        on_insert,
        on_delete,
        on_update,
        on_cursor,
        on_info=None,
        on_warning=None,
        on_warning_alert=None,
        on_binlog_expiration=None,
    ) -> dict:
        """
        Stream rows from a single table/shard until caught up to the latest VGTID.
        Args:
            table_name: Unqualified table name to sync.
            columns: Column names to project.
            last_known_position: Starting TableCursor protobuf.
            on_insert: Callback invoked for insert rows.
            on_delete: Callback invoked for delete rows.
            on_update: Callback invoked for update rows.
            on_cursor: Callback invoked to checkpoint cursor progress.
            on_info: Optional info logging callback.
            on_warning: Optional warning logging callback.
            on_warning_alert: Optional Fivetran warning alert callback.
            on_binlog_expiration: Optional callback recording binlog expirations.
        Returns:
            dict or None: Updated SerializedCursor dict, or None if no progress was observed.
        """
        tablet_type = topodata_pb2.REPLICA if self.source.use_replica else topodata_pb2.PRIMARY
        tablet_label = "replica" if self.source.use_replica else "primary"
        current_position = clone_table_cursor(last_known_position)
        current_serialized_cursor = None

        read_duration = self.initial_read_duration
        preamble = (
            f"[{current_position.keyspace}:{table_name} shard:{current_position.shard} "
            f"tabletType:{tablet_label}] "
        )
        consecutive_timeouts = 0
        consecutive_transient = 0
        backoff_duration = self.initial_backoff
        attempt = 0

        existing_columns = self._filter_existing_columns(
            current_position.keyspace, table_name, columns, on_info=on_info, preamble=preamble
        )
        if on_info:
            on_info(f"{preamble}Filtering with columns {','.join(existing_columns)}")
            on_info(f"{preamble}Using read timeout: {read_duration}s")

        latest_cursor_position = None
        while True:
            attempt += 1
            if latest_cursor_position is None:
                latest_cursor_position = self._peek_stop_position(
                    current_position, table_name, tablet_type, preamble, on_info
                )
            has_pk = current_position.HasField("last_known_pk")
            if not has_pk and latest_cursor_position == current_position.position:
                if on_info:
                    on_info(preamble + "no new rows found, exiting")
                return table_cursor_to_serialized_cursor(current_position)

            previous_position = clone_table_cursor(current_position)
            current_position, err = self._sync_once(
                table_name=table_name,
                columns=existing_columns,
                tc=current_position,
                stop_position=latest_cursor_position,
                tablet_type=tablet_type,
                read_duration=read_duration,
                on_insert=on_insert,
                on_delete=on_delete,
                on_update=on_update,
                on_cursor=on_cursor,
                on_info=on_info,
                preamble=preamble,
                attempt=attempt,
            )

            made_progress = table_cursor_made_progress(previous_position, current_position)
            if table_cursor_has_progress(current_position):
                current_serialized_cursor = table_cursor_to_serialized_cursor(current_position)

            if err is None:
                if on_info:
                    on_info(f"{preamble}Finished reading all rows for table [{table_name}]")
                return current_serialized_cursor

            # Persist committed progress made before a timeout or transient drop so retries
            # resume cleanly even if the process is interrupted during backoff.
            has_durable_progress = made_progress and table_cursor_has_progress(current_position)
            if has_durable_progress and on_cursor is not None:
                on_cursor(current_position)

            if _is_retryable_stream_error(err):
                consecutive_transient, backoff_duration = self._handle_transient_stream_error(
                    err,
                    made_progress,
                    consecutive_transient,
                    backoff_duration,
                    preamble,
                    on_warning,
                )
                continue

            if not _is_deadline_exceeded(err):
                self._handle_non_timeout_error(
                    err, table_name, current_position, preamble, on_warning, on_binlog_expiration
                )

            should_stop, consecutive_timeouts, read_duration, backoff_duration = (
                self._handle_timeout(
                    table_name,
                    made_progress,
                    consecutive_timeouts,
                    read_duration,
                    backoff_duration,
                    preamble,
                    on_info,
                    on_warning,
                    on_warning_alert,
                )
            )
            if should_stop:
                return current_serialized_cursor

    def _peek_stop_position(
        self,
        current_position: psdbconnect_v1alpha1_pb2.TableCursor,
        table_name: str,
        tablet_type: int,
        preamble: str,
        on_info,
    ) -> str:
        """
        Peek and return the latest VGTID stopping position for the current pass.
        Args:
            current_position: Current TableCursor.
            table_name: Target table name.
            tablet_type: Vitess tablet type enum.
            preamble: Log prefix.
            on_info: Optional info logging callback.
        Returns:
            str: Latest VGTID string.
        """
        if on_info:
            on_info(preamble + "peeking to see if there's any new rows")
        try:
            return self.get_latest_cursor_position(
                shard=current_position.shard,
                keyspace=current_position.keyspace,
                table_name=table_name,
                tablet_type=tablet_type,
            )
        except Exception as exc:
            raise RuntimeError(f"Unable to get latest cursor position: {exc}") from exc

    def _iter_vstream_responses(
        self,
        stream,
        keyspace: str,
        table_name: str,
        shard: str,
        start_position: str,
        start_has_last_pk: bool,
        tablet_type: int,
        attempt: int,
    ):
        """
        Yield VStreamResponse messages directly in production, or via @action in record/replay.
        Args:
            stream: Live VStream response stream (None during replay).
            keyspace: Vitess keyspace name.
            table_name: Table name being streamed.
            shard: Shard name being streamed.
            start_position: Starting GTID for this pass.
            start_has_last_pk: Whether this pass started with LastKnownPk.
            tablet_type: Vitess tablet type enum.
            attempt: 1-based pass attempt counter.
        Yields:
            vtgate_pb2.VStreamResponse: Individual VStream response frames.
        """
        if not is_record_or_replay():
            yield from stream
            return

        stream_iter = iter(stream) if stream is not None else None
        seq = 0
        while True:
            chunk = self._next_vstream_chunk(
                stream_iter,
                keyspace,
                table_name,
                shard,
                start_position,
                start_has_last_pk,
                tablet_type,
                attempt,
                seq,
            )
            seq += 1
            kind = chunk.get("kind")
            if kind == "eof":
                return
            if kind == "rpc_error":
                raise _ReplayedRpcError(chunk.get("code", "UNKNOWN"), chunk.get("details", ""))
            if kind == "response":
                resp = vtgate_pb2.VStreamResponse()
                resp.ParseFromString(base64.b64decode(chunk["payload_b64"]))
                yield resp
            else:
                raise RuntimeError(f"Unknown recorded VStream chunk kind: {kind!r}")

    def _maybe_checkpoint_pass(self, pass_state: dict, on_cursor):
        """
        Emit a periodic checkpoint using the latest safe committed/copy cursor when thresholds fire.
        Args:
            pass_state: Mutable per-pass state dictionary.
            on_cursor: Optional checkpoint callback.
        """
        if on_cursor is None:
            return
        candidate = pass_state["committed_cursor"]
        if not table_cursor_made_progress(pass_state["last_checkpointed_cursor"], candidate):
            return
        should_ckpt = _should_checkpoint_cursor(
            candidate,
            pass_state["records_since_checkpoint"],
            pass_state["last_checkpoint_mono"],
            self.cursor_checkpoint_rows,
            self.cursor_checkpoint_interval,
        )
        if should_ckpt:
            on_cursor(candidate)
            pass_state["last_checkpointed_cursor"] = clone_table_cursor(candidate)
            pass_state["records_since_checkpoint"] = 0
            pass_state["last_checkpoint_mono"] = time.monotonic()

    def _apply_vstream_response(
        self,
        table_name: str,
        tc: psdbconnect_v1alpha1_pb2.TableCursor,
        response: vtgate_pb2.VStreamResponse,
        stop_position: str,
        pass_state: dict,
        fields_by_table: dict,
        on_insert,
        on_delete,
        on_update,
        on_cursor,
    ) -> tuple:
        """
        Apply all events in one VStreamResponse, checkpoint if due, and detect pass completion.
        Args:
            table_name: Target table name.
            tc: Current TableCursor.
            response: Incoming vtgate_pb2.VStreamResponse.
            stop_position: Target stop VGTID for this pass.
            pass_state: Mutable dict holding latest_position, is_copy_in_progress,
                committed_cursor, last_checkpointed_cursor, watch_for_vgtid_change,
                is_target_complete, records_since_checkpoint, and last_checkpoint_mono.
            fields_by_table: Mutable cache of table FIELD metadata.
            on_insert: Callback for insert rows.
            on_delete: Callback for delete rows.
            on_update: Callback for update rows.
            on_cursor: Callback for checkpointing cursor progress.
        Returns:
            tuple: (updated_cursor, done).
        """
        copy_completed = False
        latest_position = pass_state["latest_position"]
        is_copy = pass_state["is_copy_in_progress"]
        watch = pass_state["watch_for_vgtid_change"]
        target_done = pass_state["is_target_complete"]

        for event in response.events:
            tc, latest_position, is_copy, ev_records, ev_copy_done = _handle_vstream_event(
                table_name,
                tc,
                latest_position,
                is_copy,
                event,
                fields_by_table,
                on_insert,
                on_delete,
                on_update,
            )
            pass_state["records_since_checkpoint"] += ev_records
            copy_completed = copy_completed or ev_copy_done
            watch = watch or (latest_position == stop_position)
            is_tx_end = _is_transaction_end(event.type)
            if is_tx_end and watch:
                target_done = True
            if is_copy and tc.HasField("last_known_pk"):
                pass_state["committed_cursor"] = clone_table_cursor(tc)
            elif (not is_copy) and is_tx_end and tc.position:
                pass_state["committed_cursor"] = clone_table_cursor(tc)

        pass_state["latest_position"] = latest_position
        pass_state["is_copy_in_progress"] = is_copy
        pass_state["watch_for_vgtid_change"] = watch
        pass_state["is_target_complete"] = target_done

        not_copying = (not is_copy) and (not tc.HasField("last_known_pk"))
        moved_past_stop = watch and tc.position != stop_position
        reached_stop = not_copying and (target_done or moved_past_stop)
        if copy_completed or reached_stop:
            pass_state["committed_cursor"] = clone_table_cursor(tc)
            if on_cursor is not None:
                on_cursor(tc)
                pass_state["last_checkpointed_cursor"] = clone_table_cursor(tc)
            return tc, True

        self._maybe_checkpoint_pass(pass_state, on_cursor)
        return tc, False

    def _sync_once(
        self,
        table_name: str,
        columns: list,
        tc: psdbconnect_v1alpha1_pb2.TableCursor,
        stop_position: str,
        tablet_type: int,
        read_duration: float,
        on_insert,
        on_delete,
        on_update,
        on_cursor,
        on_info,
        preamble: str,
        attempt: int = 1,
    ):
        """
        Execute a single VStream RPC up to read_duration or stop_position.
        Args:
            table_name: Target unqualified table name.
            columns: Columns to project in the VStream filter.
            tc: Starting TableCursor.
            stop_position: Target stop VGTID for this pass.
            tablet_type: Vitess tablet type enum.
            read_duration: Per-RPC timeout in seconds.
            on_insert: Callback for insert rows.
            on_delete: Callback for delete rows.
            on_update: Callback for update rows.
            on_cursor: Callback for checkpointing cursor progress.
            on_info: Optional info logger.
            preamble: Log prefix.
            attempt: 1-based pass attempt counter.
        Returns:
            tuple: (updated_cursor, error_or_None). None error means stream finished cleanly.
        """
        sync_start_cursor = clone_table_cursor(tc)
        if on_info:
            on_info(
                f"{preamble}Syncing with cursor position: [{tc.position}], "
                f"using last known PK: {tc.HasField('last_known_pk')}, "
                f"stop cursor is: [{stop_position}]"
            )

        stream = None
        if not is_replaying():
            request = build_vstream_request(table_name, columns, tc, tablet_type)
            try:
                stream = self._open_vstream(request, timeout=read_duration)
            except Exception as exc:
                return tc, exc

        pass_state = {
            "latest_position": tc.position,
            "is_copy_in_progress": (not tc.position) or tc.HasField("last_known_pk"),
            "committed_cursor": clone_table_cursor(tc),
            "last_checkpointed_cursor": clone_table_cursor(tc),
            "watch_for_vgtid_change": False,
            "is_target_complete": False,
            "records_since_checkpoint": 0,
            "last_checkpoint_mono": time.monotonic(),
        }
        fields_by_table = {}

        try:
            responses = self._iter_vstream_responses(
                stream=stream,
                keyspace=sync_start_cursor.keyspace,
                table_name=table_name,
                shard=sync_start_cursor.shard,
                start_position=sync_start_cursor.position,
                start_has_last_pk=sync_start_cursor.HasField("last_known_pk"),
                tablet_type=tablet_type,
                attempt=attempt,
            )
            for response in responses:
                tc, done = self._apply_vstream_response(
                    table_name=table_name,
                    tc=tc,
                    response=response,
                    stop_position=stop_position,
                    pass_state=pass_state,
                    fields_by_table=fields_by_table,
                    on_insert=on_insert,
                    on_delete=on_delete,
                    on_update=on_update,
                    on_cursor=on_cursor,
                )
                if done:
                    return tc, None

            return pass_state["committed_cursor"], _PrematureStreamEOFError(
                f"VStream for table '{table_name}' ended before copy completed or target "
                "position was reached"
            )
        except grpc.RpcError as exc:
            return pass_state["committed_cursor"], exc
        except Exception as exc:
            # Roll back cursor on serialization/event error (parity with connect_client.go)
            return sync_start_cursor, exc
        finally:
            cancel = getattr(stream, "cancel", None)
            if callable(cancel):
                cancel()
