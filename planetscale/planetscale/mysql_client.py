"""MySQL metadata and discovery client for PlanetScale/Vitess (parity with lib/mysql_client.go)."""

# For TLS context setup when connecting to PlanetScale over port 3306
import ssl

# For exponential backoff delays on transient MySQL errors
import time

# For connecting to PlanetScale/Vitess over the MySQL wire protocol
import pymysql

# For reading PlanetScale connection settings and TLS toggle
from planetscale.config import PlanetScaleSource, use_secure_connection

# For record-and-replay @action instrumentation on discovery queries
from planetscale.replay_support import action

# For building the Fivetran schema representation from discovered metadata
from planetscale.schema_builder import FiveTranSchemaBuilder, MysqlColumn

FETCH_BATCH_SIZE = 1000
MAX_MYSQL_RETRIES = 4
RETRY_BASE_SECONDS = 2.0
RETRY_MAX_SECONDS = 60.0
# Retryable MySQL codes: too many connections, cannot connect, gone away, lost connection
TRANSIENT_MYSQL_CODES = {1040, 2003, 2006, 2013}


def shards_for_keyspace(keyspace: str, shard_names: list) -> list:
    """
    Extract shard names belonging to exact keyspace from '<keyspace>/<shard>' rows.
    Args:
        keyspace: Target Vitess keyspace name.
        shard_names: Raw shard strings returned by SHOW VITESS_SHARDS.
    Returns:
        list: Shard names belonging solely to keyspace.
    """
    shards = []
    for name in shard_names:
        if "/" not in name:
            continue
        ks, shard = name.split("/", 1)
        if ks == keyspace:
            shards.append(shard)
    return shards


def _split_host_port(host: str, default_port: int = 3306):
    """
    Split an optional ':port' suffix from a host string.
    Args:
        host: Hostname or host:port string.
        default_port: Port returned when no explicit port is present.
    Returns:
        tuple: (hostname, port) pair.
    """
    if ":" in host:
        hostname, port_str = host.rsplit(":", 1)
        try:
            return hostname, int(port_str)
        except ValueError:
            return host, default_port
    return host, default_port


def _escape_mysql_like_literal(value: str) -> str:
    """
    Escape backslashes and double quotes for SHOW ... LIKE literals.
    Args:
        value: Raw identifier substring.
    Returns:
        str: Escaped string safe inside double quotes.
    """
    return value.replace("\\", "\\\\").replace('"', '\\"')


def _quote_mysql_identifier(identifier: str) -> str:
    """
    Backtick-quote a MySQL schema or table identifier.
    Args:
        identifier: Raw identifier name.
    Returns:
        str: Backtick-quoted identifier.
    """
    return "`" + identifier.replace("`", "``") + "`"


def _is_transient_mysql_error(exc: Exception) -> bool:
    """
    Return True if a PyMySQL exception is transient and safe to retry.
    Args:
        exc: Exception raised by PyMySQL.
    Returns:
        bool: True for transient connection/server errors.
    """
    if isinstance(exc, pymysql.OperationalError) and exc.args:
        return exc.args[0] in TRANSIENT_MYSQL_CODES
    return isinstance(exc, (TimeoutError, ConnectionError))


def _fetch_batched(cursor, batch_size: int = FETCH_BATCH_SIZE) -> list:
    """
    Read rows from a cursor in fixed-size batches using fetchmany().
    Args:
        cursor: Executed PyMySQL cursor.
        batch_size: Maximum rows to fetch per round trip.
    Returns:
        list: Collected metadata rows.
    """
    rows = []
    while True:
        batch = cursor.fetchmany(batch_size)
        if not batch:
            break
        rows.extend(batch)
    return rows


class MySQLClient:
    """PyMySQL client implementing Vitess schema, shard, and health discovery.

    The underlying TCP/TLS connection is opened lazily on the first live query so
    `fivetran debug --replay` answers every @action call from fixtures with zero
    network I/O.
    """

    def __init__(
        self,
        source: PlanetScaleSource,
        connect_timeout: int = 10,
        read_timeout: int = 60,
        sleep_fn=None,
    ):
        """
        Initialize a lazy PlanetScale MySQL discovery client.
        Args:
            source: Validated PlanetScaleSource configuration.
            connect_timeout: TCP/TLS connection timeout in seconds.
            read_timeout: Per-query read timeout in seconds.
            sleep_fn: Optional sleep callable override for tests.
        """
        self.source = source
        self._connect_timeout = connect_timeout
        self._read_timeout = read_timeout
        self._sleep = sleep_fn or time.sleep
        self._conn = None

    def _open_connection(self):
        """
        Open a single TLS PyMySQL connection to PlanetScale.
        Returns:
            pymysql.connections.Connection: Connected MySQL client.
        """
        hostname, port = _split_host_port(self.source.host, default_port=3306)
        secure = use_secure_connection()

        if secure:
            database = f"{self.source.database}@primary"
            ssl_ctx = ssl.create_default_context()
        else:
            database = self.source.database
            ssl_ctx = ssl.create_default_context()
            ssl_ctx.check_hostname = False
            ssl_ctx.verify_mode = ssl.CERT_NONE

        return pymysql.connect(
            host=hostname,
            port=port,
            user=self.source.username,
            password=self.source.password,
            database=database,
            ssl=ssl_ctx,
            connect_timeout=self._connect_timeout,
            read_timeout=self._read_timeout,
            charset="utf8mb4",
            autocommit=True,
        )

    def _ensure_connected(self):
        """
        Return an open MySQL connection, retrying transient connection failures with backoff.
        Returns:
            pymysql.connections.Connection: Open MySQL connection.
        """
        if self._conn is not None and self._conn.open:
            return self._conn

        for attempt in range(MAX_MYSQL_RETRIES):
            try:
                self._conn = self._open_connection()
                return self._conn
            except (pymysql.MySQLError, OSError) as exc:
                if not _is_transient_mysql_error(exc) or attempt == MAX_MYSQL_RETRIES - 1:
                    raise
                delay = min(RETRY_MAX_SECONDS, RETRY_BASE_SECONDS * (2**attempt))
                self._sleep(delay)

        raise RuntimeError("Unable to establish PlanetScale MySQL connection")

    def _query_rows(self, sql: str, params=None) -> list:
        """
        Execute a read-only metadata query with transient error retry and batched fetchmany().
        Args:
            sql: SQL statement to execute.
            params: Optional query bind parameters.
        Returns:
            list: Result rows fetched in batches.
        """
        for attempt in range(MAX_MYSQL_RETRIES):
            try:
                conn = self._ensure_connected()
                with conn.cursor() as cursor:
                    cursor.execute(sql, params)
                    return _fetch_batched(cursor)
            except (pymysql.MySQLError, OSError) as exc:
                self.close()
                if not _is_transient_mysql_error(exc) or attempt == MAX_MYSQL_RETRIES - 1:
                    raise
                delay = min(RETRY_MAX_SECONDS, RETRY_BASE_SECONDS * (2**attempt))
                self._sleep(delay)
        return []

    def __enter__(self):
        """Enter context manager returning self."""
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        """Close the MySQL connection on context exit."""
        self.close()
        return False

    def close(self):
        """Close the underlying MySQL connection if open."""
        if self._conn is not None and self._conn.open:
            self._conn.close()
        self._conn = None

    @action(
        "mysql_ping",
        match=lambda self: {"host": self.source.host, "database": self.source.database},
    )
    def ping(self) -> bool:
        """
        Verify MySQL connectivity (parity with PingContext).
        Returns:
            bool: True when ping succeeds.
        """
        conn = self._ensure_connected()
        conn.ping(reconnect=False)
        return True

    @action(
        "mysql_get_keyspaces",
        match=lambda self, source=None: {"database": (source or self.source).database},
    )
    def get_keyspaces(self, source: PlanetScaleSource = None) -> list:
        """
        Return Vitess keyspaces matching the configured database name.
        Args:
            source: Optional PlanetScaleSource override.
        Returns:
            list: Discovered keyspace names.
        """
        psc = source or self.source
        pattern = _escape_mysql_like_literal(psc.database)
        query = f'show vitess_keyspaces like "%{pattern}%";'
        prefix = f"{psc.database}/"
        rows = self._query_rows(query)
        keyspaces = []
        for row in rows:
            name = str(row[0])
            if name.startswith(prefix):
                name = name[len(prefix) :]
            keyspaces.append(name)
        return keyspaces

    @action(
        "mysql_get_table_names",
        match=lambda self, keyspace_name: {"keyspace": keyspace_name},
    )
    def get_keyspace_table_names(self, keyspace_name: str) -> list:
        """
        Return all base table names in a keyspace, excluding SQL views.
        Args:
            keyspace_name: Vitess keyspace name.
        Returns:
            list: Base table names in the keyspace.
        """
        quoted = _quote_mysql_identifier(keyspace_name)
        rows = self._query_rows(f"show full tables from {quoted};")
        return [str(row[0]) for row in rows if len(row) < 2 or str(row[1]).upper() == "BASE TABLE"]

    @action(
        "mysql_get_table_columns",
        match=lambda self, keyspace_name, table_name: {
            "keyspace": keyspace_name,
            "table": table_name,
        },
    )
    def _fetch_table_columns_raw(self, keyspace_name: str, table_name: str) -> list:
        """
        Fetch raw column tuples from information_schema.columns for record-and-replay.
        Args:
            keyspace_name: Vitess keyspace name.
            table_name: Table name within keyspace_name.
        Returns:
            list: List of [name, column_type, is_primary_key] entries.
        """
        sql = (
            "select column_name, column_type, column_key "
            "from information_schema.columns "
            "where table_name=%s AND table_schema=%s;"
        )
        rows = self._query_rows(sql, (table_name, keyspace_name))
        return [
            [str(name), str(col_type), str(col_key).upper() == "PRI"]
            for name, col_type, col_key in rows
        ]

    def get_keyspace_table_columns(self, keyspace_name: str, table_name: str) -> list:
        """
        Return ordered MysqlColumn metadata for a keyspace table from information_schema.
        Args:
            keyspace_name: Vitess keyspace name.
            table_name: Table name within keyspace_name.
        Returns:
            list: List of MysqlColumn instances.
        """
        raw_columns = self._fetch_table_columns_raw(keyspace_name, table_name)
        return [
            MysqlColumn(name=name, column_type=col_type, is_primary_key=is_pk)
            for name, col_type, is_pk in raw_columns
        ]

    @action(
        "mysql_get_vitess_shards",
        match=lambda self, source=None: {"database": (source or self.source).database},
    )
    def get_vitess_shards(self, source: PlanetScaleSource = None) -> list:
        """
        Return exact shard names for source.database using SHOW VITESS_SHARDS.
        Args:
            source: Optional PlanetScaleSource override.
        Returns:
            list: Shard names belonging to source.database.
        """
        psc = source or self.source
        pattern = _escape_mysql_like_literal(psc.database)
        query = f'show vitess_shards like "{pattern}/%";'
        rows = self._query_rows(query)
        return shards_for_keyspace(psc.database, [str(row[0]) for row in rows])

    def build_schema(self, source: PlanetScaleSource, schema_builder: FiveTranSchemaBuilder):
        """
        Populate schema_builder across all keyspaces, tables, and columns.
        Args:
            source: PlanetScaleSource configuration.
            schema_builder: FiveTranSchemaBuilder accumulator.
        """
        keyspaces = self.get_keyspaces(source)
        for keyspace_name in keyspaces:
            schema_builder.on_keyspace(keyspace_name)
            table_names = self.get_keyspace_table_names(keyspace_name)
            for table_name in table_names:
                included = schema_builder.on_table(keyspace_name, table_name)
                if not included:
                    continue
                columns = self.get_keyspace_table_columns(keyspace_name, table_name)
                schema_builder.on_columns(keyspace_name, table_name, columns)
