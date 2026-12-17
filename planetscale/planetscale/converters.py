"""Vitess row decoding, MySQL->Fivetran value conversion, WKB->GeoJSON, and UTF-8 cleaning.

Parity with:
- cmd/internal/server/handlers/fivetran_value_converters.go
- cmd/internal/server/handlers/schema_aware_serializer.go
- cmd/internal/server/handlers/utf8_cleaner.go
"""

# For parsing JSON column payloads
import json

# For decoding MySQL Well-Known Binary (WKB) geometry structures
import struct

# For converting MySQL DATE, DATETIME, and TIMESTAMP values
from datetime import datetime, timezone

# For mapping MySQL character set IDs announced by VStream to Python encodings
import pymysql.charset

# For Vitess query.Row and query.Type constants
from planetscale.proto import query_pb2

# For per-table column types, primary keys, and ENUM/SET metadata
from planetscale.schema_builder import TableSchemaInfo

_INT32_MIN = -(2**31)
_INT32_MAX = (2**31) - 1
_INT64_MIN = -(2**63)
_INT64_MAX = (2**63) - 1
_FLOAT32_MAX = 3.4028234663852886e38
_EPOCH_UTC = datetime(1970, 1, 1, tzinfo=timezone.utc)
_ISINTEGRAL = query_pb2.ISINTEGRAL
_TYPE_GEOMETRY = query_pb2.GEOMETRY
_BINARY_CHARSET_ID = 63
_CHARSET_ID_MASK = 0xFFFF


def decode_field_text(raw, charset_id: int = 0, field_name: str = "") -> str:
    """
    Decode raw VStream cell bytes using the MySQL character set ID announced on query.Field.
    Args:
        raw: Bytes, memoryview, or str cell payload.
        charset_id: MySQL collation/charset ID reported by query.Field.charset.
        field_name: Column name for error diagnostics.
    Returns:
        str: Decoded Unicode string.
    Raises:
        RuntimeError: if charset_id is unsupported or raw bytes are invalid in that charset.
    """
    if isinstance(raw, str):
        return raw
    data = raw.tobytes() if isinstance(raw, memoryview) else bytes(raw)
    masked_id = (charset_id or 0) & _CHARSET_ID_MASK
    if masked_id in (0, _BINARY_CHARSET_ID):
        encoding = "utf-8"
    else:
        try:
            encoding = pymysql.charset.charset_by_id(masked_id).encoding
        except KeyError as exc:
            raise RuntimeError(
                f"Column '{field_name}' uses character set id {masked_id}, "
                "which this connector does not support"
            ) from exc
    try:
        return data.decode(encoding)
    except (UnicodeDecodeError, LookupError) as exc:
        raise RuntimeError(
            f"A value in column '{field_name}' is not valid in its character set "
            f"(id {masked_id}, {encoding})"
        ) from exc


def clean_string_value(raw) -> str:
    """Ensure bytes or str is valid UTF-8, with ISO-8859-1 fallback (utf8_cleaner.go parity)."""
    if isinstance(raw, memoryview):
        raw = raw.tobytes()
    if isinstance(raw, (bytes, bytearray)):
        try:
            return raw.decode("utf-8")
        except UnicodeDecodeError:
            # Latin-1 (ISO-8859-1) maps every byte 0x00..0xFF cleanly to valid Unicode/UTF-8.
            return raw.decode("latin-1")
    if isinstance(raw, str):
        try:
            raw.encode("utf-8")
            return raw
        except UnicodeEncodeError:
            return raw.encode("utf-8", errors="replace").decode("utf-8")
    return str(raw)


def bit_bytes_to_int64(raw) -> int:
    """Convert big-endian MySQL BIT(n) bytes into signed int64 (parity with bitBytesToInt64)."""
    if isinstance(raw, memoryview):
        raw = raw.tobytes()
    length = len(raw)
    if length > 8:
        raise ValueError(f"failed to serialize Type_BIT: value uses {length} bytes")
    val = int.from_bytes(raw, byteorder="big", signed=False)
    if val > _INT64_MAX:
        raise ValueError(f"failed to serialize Type_BIT: value {val} overflows int64")
    return val


def _read_wkb_coords(buf: memoryview, offset: int, endian: str, dims: int, count: int):
    """Unpack count WKB coordinate tuples of dims IEEE-754 doubles from buf at offset."""
    fmt = f"{endian}{dims * count}d"
    byte_len = 8 * dims * count
    if offset + byte_len > len(buf):
        raise ValueError("unexpected EOF reading WKB coordinates")
    vals = struct.unpack_from(fmt, buf, offset)
    offset += byte_len
    if count == 1:
        return list(vals[:dims]), offset
    coords = [list(vals[i : i + dims]) for i in range(0, len(vals), dims)]
    return coords, offset


def _decode_wkb_type_and_dims(raw_type: int):
    """
    Decode WKB/EWKB geometry type code, coordinate dimensionality, and SRID presence.
    Args:
        raw_type: Unsigned 32-bit WKB geometry type header value.
    Returns:
        tuple: (geom_type, dims, has_srid).
    """
    has_srid = bool(raw_type & 0x20000000)
    has_z = bool(raw_type & 0x80000000)
    has_m = bool(raw_type & 0x40000000)
    geom_type = raw_type & 0x1FFFFFFF

    if geom_type >= 3000:
        geom_type -= 3000
        has_z = True
        has_m = True
    elif geom_type >= 2000:
        geom_type -= 2000
        has_m = True
    elif geom_type >= 1000:
        geom_type -= 1000
        has_z = True

    dims = 2 + (1 if has_z else 0) + (1 if has_m else 0)
    return geom_type, dims, has_srid


def _parse_wkb_polygon(buf: memoryview, offset: int, endian: str, dims: int):
    """
    Parse a WKB Polygon payload into a GeoJSON Polygon dict.
    Args:
        buf: Memoryview over WKB bytes.
        offset: Byte offset pointing to ring count.
        endian: Struct endian prefix ('<' or '>').
        dims: Number of coordinate dimensions (2, 3, or 4).
    Returns:
        tuple: (geojson_dict, new_offset).
    """
    num_rings = struct.unpack_from(f"{endian}I", buf, offset)[0]
    offset += 4
    rings = []
    for _ in range(num_rings):
        num_points = struct.unpack_from(f"{endian}I", buf, offset)[0]
        offset += 4
        ring, offset = _read_wkb_coords(buf, offset, endian, dims, num_points)
        if num_points == 1:
            ring = [ring]
        rings.append(ring)
    return {"type": "Polygon", "coordinates": rings}, offset


def _parse_wkb_multi(buf: memoryview, offset: int, endian: str, geom_type: int):
    """
    Parse MultiPoint, MultiLineString, MultiPolygon, or GeometryCollection WKB payloads.
    Args:
        buf: Memoryview over WKB bytes.
        offset: Byte offset pointing to child geometry count.
        endian: Struct endian prefix ('<' or '>').
        geom_type: OGC geometry type code (4, 5, 6, or 7).
    Returns:
        tuple: (geojson_dict, new_offset).
    """
    num_geoms = struct.unpack_from(f"{endian}I", buf, offset)[0]
    offset += 4
    if geom_type == 7:
        geometries = []
        for _ in range(num_geoms):
            sub, offset = _parse_wkb_geometry(buf, offset)
            geometries.append(sub)
        return {"type": "GeometryCollection", "geometries": geometries}, offset

    type_names = {4: "MultiPoint", 5: "MultiLineString", 6: "MultiPolygon"}
    coords = []
    for _ in range(num_geoms):
        sub, offset = _parse_wkb_geometry(buf, offset)
        coords.append(sub["coordinates"])
    return {"type": type_names[geom_type], "coordinates": coords}, offset


def _parse_wkb_geometry(buf: memoryview, offset: int):
    """
    Parse an OGC/EWKB geometry starting at offset into a GeoJSON dictionary.
    Args:
        buf: Memoryview over WKB bytes.
        offset: Starting byte offset.
    Returns:
        tuple: (geojson_dict, next_offset).
    """
    if offset + 5 > len(buf):
        raise ValueError("unexpected EOF reading WKB header")
    byte_order = buf[offset]
    offset += 1
    if byte_order == 1:
        endian = "<"
    elif byte_order == 0:
        endian = ">"
    else:
        raise ValueError(f"invalid WKB byte order: {byte_order}")

    raw_type = struct.unpack_from(f"{endian}I", buf, offset)[0]
    offset += 4
    geom_type, dims, has_srid = _decode_wkb_type_and_dims(raw_type)
    if has_srid:
        offset += 4

    if geom_type == 1:
        coords, offset = _read_wkb_coords(buf, offset, endian, dims, 1)
        return {"type": "Point", "coordinates": coords}, offset
    if geom_type == 2:
        num_points = struct.unpack_from(f"{endian}I", buf, offset)[0]
        offset += 4
        coords, offset = _read_wkb_coords(buf, offset, endian, dims, num_points)
        line_coords = [coords] if num_points == 1 else coords
        return {"type": "LineString", "coordinates": line_coords}, offset
    if geom_type == 3:
        return _parse_wkb_polygon(buf, offset, endian, dims)
    if geom_type in (4, 5, 6, 7):
        return _parse_wkb_multi(buf, offset, endian, geom_type)
    raise ValueError(f"unsupported WKB geometry type: {geom_type}")


def wkb_to_geojson(raw) -> dict:
    """Decode MySQL internal GEOMETRY bytes (4-byte SRID + WKB) to a GeoJSON dict."""
    buf = memoryview(raw) if not isinstance(raw, memoryview) else raw
    if len(buf) < 9:
        raise ValueError(f"invalid Geometry value: too short ({len(buf)} bytes)")
    # Skip MySQL's 4-byte little-endian SRID prefix (parity with fivetran_value_converters.go)
    geom, _ = _parse_wkb_geometry(buf, 4)
    return geom


def _convert_string(
    raw: memoryview, sql_type: int, charset_id: int = 0, field_name: str = ""
) -> str:
    """Convert raw Vitess cell bytes into a Unicode string using the announced MySQL charset."""
    return decode_field_text(raw, charset_id=charset_id, field_name=field_name)


def _convert_boolean(
    raw: memoryview, sql_type: int, charset_id: int = 0, field_name: str = ""
) -> bool:
    """Convert raw Vitess cell bytes into a Python bool."""
    text = decode_field_text(raw, charset_id=charset_id, field_name=field_name).strip()
    lower = text.lower()
    if lower in ("1", "true", "t"):
        return True
    if lower in ("0", "false", "f"):
        return False
    try:
        return int(text) != 0
    except ValueError as exc:
        raise ValueError(f"failed to serialize DataType_BOOLEAN: {text!r}") from exc


def _convert_short(
    raw: memoryview, sql_type: int, charset_id: int = 0, field_name: str = ""
) -> int:
    """Convert raw Vitess cell bytes into a signed 32-bit integer for SHORT columns."""
    text = decode_field_text(raw, charset_id=charset_id, field_name=field_name)
    try:
        val = int(text)
    except ValueError as exc:
        raise ValueError(f"failed to serialize DataType_SHORT: {text!r}") from exc
    if val > _INT32_MAX or val < _INT32_MIN:
        raise ValueError(f"Int32 value will overflow: {val}")
    return val


def _convert_int(raw: memoryview, sql_type: int, charset_id: int = 0, field_name: str = "") -> int:
    """Convert raw Vitess cell bytes into a signed 32-bit integer for INT columns."""
    text = decode_field_text(raw, charset_id=charset_id, field_name=field_name)
    try:
        val = int(text)
    except ValueError as exc:
        raise ValueError(f"failed to serialize DataType_INT: {text!r}") from exc
    if val > _INT32_MAX or val < _INT32_MIN:
        raise ValueError(f"Int32 value will overflow: {val}")
    return val


def _convert_long(
    raw: memoryview, sql_type: int, charset_id: int = 0, field_name: str = ""
) -> int:
    """Convert raw Vitess integral or BIT cell bytes into a signed 64-bit integer."""
    if (sql_type & _ISINTEGRAL) != 0:
        text = decode_field_text(raw, charset_id=charset_id, field_name=field_name)
        try:
            val = int(text)
        except ValueError as exc:
            raise ValueError(f"failed to serialize DataType_LONG: {text!r}") from exc
        if val > _INT64_MAX or val < _INT64_MIN:
            raise ValueError(f"Int64 value will overflow: {val}")
        return val
    return bit_bytes_to_int64(raw)


def _convert_decimal(
    raw: memoryview, sql_type: int, charset_id: int = 0, field_name: str = ""
) -> str:
    """Convert raw Vitess DECIMAL cell bytes into a decimal string."""
    return decode_field_text(raw, charset_id=charset_id, field_name=field_name)


def _convert_float(
    raw: memoryview, sql_type: int, charset_id: int = 0, field_name: str = ""
) -> float:
    """Convert raw Vitess cell bytes into a 32-bit bounded float."""
    text = decode_field_text(raw, charset_id=charset_id, field_name=field_name)
    try:
        val = float(text)
    except ValueError as exc:
        raise ValueError(f"failed to serialize DataType_FLOAT: {text!r}") from exc
    if val > _FLOAT32_MAX:
        raise ValueError(f"Float32 value will overflow: {val}")
    return val


def _convert_double(
    raw: memoryview, sql_type: int, charset_id: int = 0, field_name: str = ""
) -> float:
    """Convert raw Vitess cell bytes into an IEEE-754 double."""
    text = decode_field_text(raw, charset_id=charset_id, field_name=field_name)
    try:
        return float(text)
    except ValueError as exc:
        raise ValueError(f"failed to serialize DataType_DOUBLE: {text!r}") from exc


def _convert_naive_date(
    raw: memoryview, sql_type: int, charset_id: int = 0, field_name: str = ""
) -> str:
    """Validate and return a MySQL YYYY-MM-DD date string."""
    text = decode_field_text(raw, charset_id=charset_id, field_name=field_name)
    try:
        datetime.strptime(text, "%Y-%m-%d")
    except ValueError as exc:
        raise ValueError(f"failed to serialize DataType_NAIVE_DATE: {text!r}") from exc
    return text


def _convert_naive_datetime(
    raw: memoryview, sql_type: int, charset_id: int = 0, field_name: str = ""
) -> str:
    """Validate and return a MySQL naive datetime string."""
    text = decode_field_text(raw, charset_id=charset_id, field_name=field_name)
    fmt = "%Y-%m-%d %H:%M:%S.%f" if "." in text else "%Y-%m-%d %H:%M:%S"
    try:
        datetime.strptime(text, fmt)
    except ValueError as exc:
        raise ValueError(f"failed to serialize DataType_NAIVE_DATETIME: {text!r}") from exc
    return text


def _convert_utc_datetime(
    raw: memoryview, sql_type: int, charset_id: int = 0, field_name: str = ""
) -> datetime:
    """Parse a MySQL TIMESTAMP cell into a timezone-aware UTC datetime."""
    text = decode_field_text(raw, charset_id=charset_id, field_name=field_name)
    if "0000-00-0" in text:
        return _EPOCH_UTC
    fmt = "%Y-%m-%d %H:%M:%S.%f" if "." in text else "%Y-%m-%d %H:%M:%S"
    try:
        dt = datetime.strptime(text, fmt)
    except ValueError as exc:
        raise ValueError(f"failed to serialize DataType_UTC_DATETIME: {text!r}") from exc
    return dt.replace(tzinfo=timezone.utc)


def _convert_binary(
    raw: memoryview, sql_type: int, charset_id: int = 0, field_name: str = ""
) -> bytes:
    """Return raw binary bytes for BLOB/BINARY/VARBINARY columns."""
    return raw.tobytes() if isinstance(raw, memoryview) else bytes(raw)


def _convert_json(raw: memoryview, sql_type: int, charset_id: int = 0, field_name: str = ""):
    """Parse a MySQL JSON or WKB GEOMETRY cell into a Python object for CSDK JSON."""
    if sql_type == _TYPE_GEOMETRY:
        return wkb_to_geojson(raw)

    # Empty strings are not valid JSON per RFC 8259; convert to NULL for BigQuery compatibility.
    text = decode_field_text(raw, charset_id=charset_id, field_name=field_name)
    if text == "":
        return None
    try:
        return json.loads(text)
    except json.JSONDecodeError:
        # Preserve non-standard payloads cleanly (CSDK _coerce_json will JSON-encode the string).
        return text


_CONVERTERS = {
    "STRING": _convert_string,
    "BOOLEAN": _convert_boolean,
    "SHORT": _convert_short,
    "INT": _convert_int,
    "LONG": _convert_long,
    "DECIMAL": _convert_decimal,
    "FLOAT": _convert_float,
    "DOUBLE": _convert_double,
    "NAIVE_DATE": _convert_naive_date,
    "NAIVE_DATETIME": _convert_naive_datetime,
    "UTC_DATETIME": _convert_utc_datetime,
    "BINARY": _convert_binary,
    "JSON": _convert_json,
}


def get_converter(data_type: str):
    """Return the converter callable for a Fivetran DataType string."""
    converter = _CONVERTERS.get(data_type)
    if converter is None:
        raise ValueError(f"don't know how to convert type {data_type}")
    return converter


def get_enum_converter(enum_values: list, string_values: bool = False):
    """Return a converter for a MySQL ENUM column (handles replication index & copy string)."""
    num_values = len(enum_values)

    def _convert_enum(
        raw: memoryview, sql_type: int, charset_id: int = 0, field_name: str = ""
    ) -> str:
        """Convert a MySQL ENUM 1-based replication index or literal copy string."""
        parsed = decode_field_text(raw, charset_id=charset_id, field_name=field_name)
        if string_values:
            return parsed
        try:
            index = int(parsed)
        except ValueError:
            return parsed
        if index == 0:
            return ""
        if 1 <= index <= num_values:
            return clean_string_value(enum_values[index - 1])
        return parsed

    return _convert_enum


def get_set_converter(set_values: list, string_values: bool = False):
    """Return a converter for a MySQL SET column (handles uint64 bitmask & copy string)."""
    num_values = len(set_values)

    def _convert_set(
        raw: memoryview, sql_type: int, charset_id: int = 0, field_name: str = ""
    ) -> str:
        """Convert a MySQL SET uint64 bitmask or comma-separated copy string."""
        parsed = decode_field_text(raw, charset_id=charset_id, field_name=field_name)
        if string_values:
            return parsed
        try:
            mask = int(parsed)
            if mask < 0 or mask > 0xFFFFFFFFFFFFFFFF:
                raise ValueError("out of uint64 range")
        except ValueError:
            return parsed

        mapped = []
        idx = 0
        while mask > 0:
            if mask & 1:
                if idx >= num_values:
                    raise ValueError(
                        f"failed to serialize Type_SET: bit {idx + 1} has no mapped value"
                    )
                mapped.append(set_values[idx])
            mask >>= 1
            idx += 1

        if not mapped:
            return ""
        return clean_string_value(",".join(mapped))

    return _convert_set


def _slice_row_cells(row: query_pb2.Row, expected_len: int):
    """Return list of memoryview slices (or None for SQL NULL) for each field in a Vitess Row."""
    lengths = row.lengths
    if len(lengths) != expected_len:
        raise ValueError(
            f"row value count {len(lengths)} does not match column count {expected_len}"
        )
    buf = memoryview(row.values)
    cells = []
    offset = 0
    for length in lengths:
        if length < 0:
            cells.append(None)
        else:
            end = offset + length
            cells.append(buf[offset:end])
            offset = end
    return cells


class TableRowSerializer:
    """Pre-compiled, zero-lookup hot-path serializer for a single PlanetScale table."""

    def __init__(self, table_info: TableSchemaInfo):
        """Pre-bind column converter callables for all columns in table_info."""
        self.table_info = table_info
        self.primary_keys = set(table_info.primary_keys)
        self._column_writers = {}
        self._string_enum_set_writers = {}

        for col_name in table_info.columns:
            enum_or_set = table_info.enums_and_sets.get(col_name)
            if enum_or_set is not None and enum_or_set.column_type == "enum":
                self._column_writers[col_name] = get_enum_converter(enum_or_set.values)
                self._string_enum_set_writers[col_name] = get_enum_converter(
                    enum_or_set.values, string_values=True
                )
            elif enum_or_set is not None and enum_or_set.column_type == "set":
                self._column_writers[col_name] = get_set_converter(enum_or_set.values)
                self._string_enum_set_writers[col_name] = get_set_converter(
                    enum_or_set.values, string_values=True
                )
            else:
                base_type = table_info.base_types[col_name]
                self._column_writers[col_name] = get_converter(base_type)

    def compile_fields(self, fields: list, enum_set_string_values: bool = None) -> list:
        """Compile Vitess query.Field metadata into a flat execution plan for row serialization.

        Returns list of tuples: (col_index, col_name, sql_type, charset_id, writer_fn, is_pk).
        """
        if enum_set_string_values is None:
            enum_set_string_values = bool(getattr(fields, "enum_set_string_values", False))
        plan = []
        writers = self._column_writers
        str_writers = self._string_enum_set_writers
        pks = self.primary_keys
        for idx, field in enumerate(fields):
            col_name = field.name
            writer = str_writers.get(col_name) if enum_set_string_values else None
            if writer is None:
                writer = writers.get(col_name)
            if writer is None:
                raise ValueError(f"no column writer available for {col_name}")
            charset_id = getattr(field, "charset", 0) or 0
            plan.append((idx, col_name, field.type, charset_id, writer, col_name in pks))
        return plan

    def serialize_insert(self, row: query_pb2.Row, compiled_fields: list) -> dict:
        """Serialize a VStream insert/copy row (all columns)."""
        cells = _slice_row_cells(row, len(compiled_fields))
        record = {}
        for idx, col_name, sql_type, charset_id, writer, _ in compiled_fields:
            cell = cells[idx]
            record[col_name] = (
                None if cell is None else writer(cell, sql_type, charset_id, col_name)
            )
        return record

    def serialize_delete(self, row: query_pb2.Row, compiled_fields: list) -> dict:
        """Serialize a VStream delete row (primary keys only; schema_aware_serializer parity)."""
        cells = _slice_row_cells(row, len(compiled_fields))
        record = {}
        for idx, col_name, sql_type, charset_id, writer, is_pk in compiled_fields:
            if not is_pk:
                continue
            cell = cells[idx]
            record[col_name] = (
                None if cell is None else writer(cell, sql_type, charset_id, col_name)
            )
        return record

    def primary_key_changed(
        self,
        before_row: query_pb2.Row,
        after_row: query_pb2.Row,
        compiled_fields: list,
    ) -> bool:
        """
        Return True if any primary key column changed raw bytes between before_row and after_row.
        Args:
            before_row: VStream before-image query.Row.
            after_row: VStream after-image query.Row.
            compiled_fields: Pre-compiled field plan from compile_fields().
        Returns:
            bool: True when any primary key column value differs.
        """
        n = len(compiled_fields)
        before_cells = _slice_row_cells(before_row, n)
        after_cells = _slice_row_cells(after_row, n)
        for idx, _, _, _, _, is_pk in compiled_fields:
            if not is_pk:
                continue
            if before_cells[idx] != after_cells[idx]:
                return True
        return False

    def serialize_update(
        self,
        before_row: query_pb2.Row,
        after_row: query_pb2.Row,
        compiled_fields: list,
    ) -> dict:
        """Serialize a VStream update row (primary keys + columns whose raw bytes changed)."""
        n = len(compiled_fields)
        before_cells = _slice_row_cells(before_row, n)
        after_cells = _slice_row_cells(after_row, n)
        record = {}
        for idx, col_name, sql_type, charset_id, writer, is_pk in compiled_fields:
            after_cell = after_cells[idx]
            if not is_pk:
                before_cell = before_cells[idx]
                if before_cell is None and after_cell is None:
                    continue
                both_present = before_cell is not None and after_cell is not None
                if both_present and before_cell == after_cell:
                    continue
            record[col_name] = (
                None if after_cell is None else writer(after_cell, sql_type, charset_id, col_name)
            )
        return record
