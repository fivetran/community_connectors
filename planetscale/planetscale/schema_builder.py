"""MySQL schema discovery, table filtering, and Fivetran type mapping."""

# For defining structured metadata containers
from dataclasses import dataclass, field

# For matching Vitess internal table names and parsing MySQL DECIMAL/ENUM declarations
import re

GC_TABLE_NAME_RE = re.compile(r"_[0-9a-zA-Z]{8}_[0-9a-zA-Z]{4}_[0-9a-zA-Z]{4}_.*|_vt_.*")
VREPL_TABLE_NAME_RE = re.compile(r"\b_(\w+|\d+)_\d+_vrepl\b")
DECIMAL_NUMBERS_RE = re.compile(r"[-]?\d[\d,]*")

__ENUM_ESCAPE_MAP = {
    "n": "\n",
    "r": "\r",
    "t": "\t",
    "b": "\b",
    "0": "\x00",
    "Z": "\x1a",
    "\\": "\\",
    "'": "'",
    '"': '"',
}

__PREFIX_TYPE_RULES = (
    (("bit",), "LONG"),
    (("varbinary", "binary"), "BINARY"),
    (("smallint",), "INT"),
    (("bigint",), "LONG"),
    (("double", "float"), "DOUBLE"),
    (("timestamp",), "UTC_DATETIME"),
    (("time",), "STRING"),
    (("datetime",), "NAIVE_DATETIME"),
    (("year",), "INT"),
    (("varchar", "text", "enum", "char"), "STRING"),
    (
        (
            "set",
            "geometry",
            "geomcollection",
            "geometrycollection",
            "multipoint",
            "multipolygon",
            "polygon",
            "point",
            "linestring",
            "multilinestring",
        ),
        "JSON",
    ),
)

__EXACT_TYPE_MAP = {
    "date": "NAIVE_DATE",
    "json": "JSON",
    "tinytext": "STRING",
    "mediumtext": "STRING",
    "mediumint": "INT",
    "longtext": "STRING",
    "binary": "BINARY",
    "blob": "BINARY",
    "longblob": "BINARY",
    "mediumblob": "BINARY",
    "tinyblob": "BINARY",
    "bit": "BOOLEAN",
    "time": "STRING",
}

__MAX_UINT32 = 0xFFFFFFFF


@dataclass
class MysqlColumn:
    """Column metadata discovered from information_schema.columns."""

    name: str
    column_type: str
    is_primary_key: bool


@dataclass
class ValueMap:
    """Mapping metadata for MySQL ENUM and SET columns."""

    column_type: str  # "enum" or "set"
    values: list


@dataclass
class TableSchemaInfo:
    """Internal schema metadata for a single table in a keyspace."""

    keyspace: str
    table: str
    columns: list = field(default_factory=list)
    primary_keys: list = field(default_factory=list)
    fivetran_types: dict = field(default_factory=dict)
    base_types: dict = field(default_factory=dict)
    enums_and_sets: dict = field(default_factory=dict)


@dataclass
class SchemaMetadata:
    """Complete discovered schema in both CSDK schema() format and internal serializer metadata."""

    sdk_schema: list
    keyspace_tables: dict
    tables: dict
    skipped_keyless_tables: list = field(default_factory=list)


def is_excluded_table(table_name: str) -> bool:
    """
    Return True if table_name is a Vitess GC or VReplication internal table.
    Args:
        table_name: MySQL table name.
    Returns:
        bool: True if the table should be filtered out.
    """
    return bool(GC_TABLE_NAME_RE.search(table_name) or VREPL_TABLE_NAME_RE.search(table_name))


def is_enum_or_set(mysql_type: str) -> bool:
    """
    Return True if a MySQL column_type declaration is ENUM(...) or SET(...).
    Args:
        mysql_type: MySQL column type string.
    Returns:
        bool: True if ENUM or SET.
    """
    lowered = mysql_type.lower()
    return lowered.startswith("enum") or lowered.startswith("set")


def _enum_or_set_type_and_raw_values(mysql_type: str):
    """
    Extract the ('enum' or 'set') kind and inner parenthesized token list from a MySQL type.
    Args:
        mysql_type: MySQL column type string.
    Returns:
        tuple: (col_type, raw_values, ok).
    """
    lowered = mysql_type.strip().lower()
    if lowered.startswith("enum"):
        col_type = "enum"
    elif lowered.startswith("set"):
        col_type = "set"
    else:
        return "", "", False

    begin = mysql_type.find("(")
    end = mysql_type.rfind(")")
    if begin == -1 or end <= begin:
        return col_type, "", False
    return col_type, mysql_type[begin + 1 : end], True


def _skip_whitespace(text: str, index: int) -> int:
    """
    Advance index past ASCII whitespace characters in text.
    Args:
        text: input string.
        index: starting character index.
    Returns:
        int: index of the first non-whitespace character or len(text).
    """
    length = len(text)
    while index < length and text[index] in (" ", "\t", "\r", "\n"):
        index += 1
    return index


def _read_quoted_token(raw_values: str, start_index: int) -> tuple:
    """
    Read a single quoted ENUM/SET token starting at start_index.
    Args:
        raw_values: inner parenthesized ENUM/SET value list.
        start_index: index of the opening quote character.
    Returns:
        tuple: (decoded_token, next_index).
    """
    quote = raw_values[start_index]
    if quote not in ("'", '"'):
        raise ValueError(f"unexpected character {quote!r} at position {start_index}")

    chars = []
    index = start_index + 1
    length = len(raw_values)
    while index < length:
        ch = raw_values[index]
        if ch == "\\" and index + 1 < length:
            nxt = raw_values[index + 1]
            chars.append(__ENUM_ESCAPE_MAP.get(nxt, nxt))
            index += 2
        elif ch == quote:
            if index + 1 < length and raw_values[index + 1] == quote:
                chars.append(quote)
                index += 2
            else:
                return "".join(chars), index + 1
        else:
            chars.append(ch)
            index += 1

    raise ValueError("unterminated quote in enum/set definition")


def _parse_enum_or_set_tokens(raw_values: str) -> list:
    """
    Parse MySQL ENUM/SET quoted token list handling commas, doubled quotes, and backslashes.
    Args:
        raw_values: inner parenthesized ENUM/SET value list.
    Returns:
        list: decoded string token list.
    """
    tokens = []
    length = len(raw_values)
    index = 0

    while index < length:
        index = _skip_whitespace(raw_values, index)
        if index >= length:
            break

        token, index = _read_quoted_token(raw_values, index)
        tokens.append(token)

        index = _skip_whitespace(raw_values, index)
        if index < length:
            if raw_values[index] != ",":
                raise ValueError(f"expected ',' at position {index}, got {raw_values[index]!r}")
            index += 1

    return tokens


def parse_enum_or_set_values(mysql_type: str) -> ValueMap:
    """
    Parse ENUM('a','b') or SET('a','b') into a ValueMap.
    Args:
        mysql_type: MySQL column type string.
    Returns:
        ValueMap: parsed ENUM or SET value metadata.
    """
    col_type, raw_values, ok = _enum_or_set_type_and_raw_values(mysql_type)
    if ok:
        try:
            values = _parse_enum_or_set_tokens(raw_values)
            return ValueMap(column_type=col_type, values=values)
        except ValueError:
            pass

    # Fallback matching schema_builder.go
    match = re.search(r"\((.+)\)", mysql_type)
    values = []
    if match:
        for item in match.group(1).split(","):
            values.append(item.strip("'"))
    return ValueMap(column_type=col_type, values=values)


def _parse_uint32_or_default(raw_number: str, default: int) -> int:
    """
    Parse an integer within uint32 range, returning default on error or overflow.
    Args:
        raw_number: decimal string to parse.
        default: fallback integer value.
    Returns:
        int: parsed integer or default.
    """
    try:
        parsed = int(raw_number)
        if 0 <= parsed <= __MAX_UINT32:
            return parsed
    except ValueError:
        pass
    return default


def get_decimal_params(mysql_type: str) -> dict:
    """
    Parse MySQL DECIMAL(M,D) into Connector SDK decimal column definition dict.
    Args:
        mysql_type: MySQL DECIMAL type string.
    Returns:
        dict: {"type": "DECIMAL", "precision": M, "scale": D}.
    """
    precision = 10
    scale = 0

    remainder = mysql_type.upper().replace("DECIMAL", "", 1)
    matches = DECIMAL_NUMBERS_RE.findall(remainder)
    if not matches:
        return {"type": "DECIMAL", "precision": precision, "scale": scale}

    parts = matches[0].split(",")
    if len(parts) > 1:
        scale = _parse_uint32_or_default(parts[1], scale)
    precision = _parse_uint32_or_default(parts[0], precision)

    return {"type": "DECIMAL", "precision": precision, "scale": scale}


def get_fivetran_data_type(mysql_type: str, treat_tiny_int_as_boolean: bool):
    """
    Map a MySQL column_type string to the exact Fivetran Connector SDK type definition.
    Returns either a Fivetran DataType string (e.g. "INT", "LONG", "STRING") or,
    for DECIMAL columns, {"type": "DECIMAL", "precision": M, "scale": D}.
    Parity with getFivetranDataType in schema_builder.go.
    Args:
        mysql_type: MySQL column_type declaration from information_schema.columns.
        treat_tiny_int_as_boolean: whether tinyint(1) maps to BOOLEAN instead of INT.
    Returns:
        str | dict: Fivetran Connector SDK column type definition.
    """
    mtype = mysql_type.lower()

    if mtype.startswith("tinyint"):
        if treat_tiny_int_as_boolean and mtype == "tinyint(1)":
            return "BOOLEAN"
        return "INT"

    if mtype.startswith("int"):
        return "LONG" if "unsigned" in mtype else "INT"

    if mtype.startswith("decimal"):
        return get_decimal_params(mtype)

    for prefixes, fivetran_type in __PREFIX_TYPE_RULES:
        if mtype.startswith(prefixes):
            return fivetran_type

    return __EXACT_TYPE_MAP.get(mtype, "STRING")


class FiveTranSchemaBuilder:
    """Builds CSDK schema() output and internal table metadata from MySQL discovery."""

    def __init__(self, treat_tiny_int_as_boolean: bool = False):
        """
        Initialize the schema builder.
        Args:
            treat_tiny_int_as_boolean: whether tinyint(1) columns map to BOOLEAN.
        """
        self.treat_tiny_int_as_boolean = treat_tiny_int_as_boolean
        self._keyspaces = {}

    def on_keyspace(self, keyspace_name: str):
        """
        Register a discovered Vitess keyspace (Fivetran schema).
        Args:
            keyspace_name: Vitess keyspace name.
        """
        if keyspace_name not in self._keyspaces:
            self._keyspaces[keyspace_name] = {}

    def on_table(self, keyspace_name: str, table_name: str) -> bool:
        """
        Register a table unless it is a Vitess GC or _vrepl internal table.
        Args:
            keyspace_name: Vitess keyspace name.
            table_name: MySQL table name.
        Returns:
            bool: True if the table was included, False if filtered out.
        """
        if is_excluded_table(table_name):
            return False
        self._get_or_create_table(keyspace_name, table_name)
        return True

    def _get_or_create_table(self, keyspace_name: str, table_name: str) -> TableSchemaInfo:
        """
        Return existing TableSchemaInfo for (keyspace_name, table_name) or create it.
        Args:
            keyspace_name: Vitess keyspace name.
            table_name: MySQL table name.
        Returns:
            TableSchemaInfo: mutable schema record for the table.
        """
        if keyspace_name not in self._keyspaces:
            self._keyspaces[keyspace_name] = {}
        ks_tables = self._keyspaces[keyspace_name]
        if table_name not in ks_tables:
            ks_tables[table_name] = TableSchemaInfo(keyspace=keyspace_name, table=table_name)
        return ks_tables[table_name]

    def on_columns(self, keyspace_name: str, table_name: str, columns: list):
        """
        Attach discovered MysqlColumn entries to a table.
        Args:
            keyspace_name: Vitess keyspace name.
            table_name: MySQL table name.
            columns: list of MysqlColumn entries in ordinal order.
        """
        if is_excluded_table(table_name):
            return
        table_info = self._get_or_create_table(keyspace_name, table_name)
        for col in columns:
            ft_type = get_fivetran_data_type(col.column_type, self.treat_tiny_int_as_boolean)
            base_type = ft_type["type"] if isinstance(ft_type, dict) else ft_type

            table_info.columns.append(col.name)
            table_info.fivetran_types[col.name] = ft_type
            table_info.base_types[col.name] = base_type
            if col.is_primary_key:
                table_info.primary_keys.append(col.name)

            if is_enum_or_set(col.column_type):
                table_info.enums_and_sets[col.name] = parse_enum_or_set_values(col.column_type)

    def build(self) -> SchemaMetadata:
        """
        Finalize and return SchemaMetadata containing both CSDK schema and serializer info.
        Tables without a primary key are excluded because CDC deletes and updates require a
        stable primary key identity.
        Returns:
            SchemaMetadata: finalized schema representation.
        """
        sdk_schema = []
        keyspace_tables = {}
        tables = {}
        skipped_keyless = []

        for keyspace_name, ks_tables in self._keyspaces.items():
            included_tables = []
            for table_name, table_info in ks_tables.items():
                if not table_info.primary_keys:
                    skipped_keyless.append(f"{keyspace_name}.{table_name}")
                    continue
                included_tables.append(table_name)
                tables[(keyspace_name, table_name)] = table_info
                sdk_schema.append(
                    {
                        "schema": keyspace_name,
                        "table": table_name,
                        "primary_key": list(table_info.primary_keys),
                        "columns": dict(table_info.fivetran_types),
                    }
                )
            keyspace_tables[keyspace_name] = included_tables

        return SchemaMetadata(
            sdk_schema=sdk_schema,
            keyspace_tables=keyspace_tables,
            tables=tables,
            skipped_keyless_tables=sorted(skipped_keyless),
        )
