"""Configuration parsing and initial sync state helpers for PlanetScale."""

# For parsing starting_gtids JSON configuration values
import json

# For reading the optional PS_END_TO_END_TEST_RUN environment variable
import os

# For structured PlanetScale source configuration
from dataclasses import dataclass

# For creating wire-compatible initial TableCursor protobufs
from planetscale.proto import psdbconnect_v1alpha1_pb2

PLACEHOLDER_PREFIX = "<"
PLACEHOLDER_SUFFIX = ">"


def _is_placeholder(value: str) -> bool:
    """Return True if value looks like an unedited '<...>' template placeholder."""
    stripped = value.strip()
    if len(stripped) < 2:
        return False
    has_prefix = stripped.startswith(PLACEHOLDER_PREFIX)
    return has_prefix and stripped.endswith(PLACEHOLDER_SUFFIX)


@dataclass
class PlanetScaleSource:
    """Configured PlanetScale database source settings."""

    host: str
    database: str
    username: str
    password: str
    shards: str = ""
    treat_tiny_int_as_boolean: bool = False
    use_replica: bool = False
    starting_gtids: str = ""

    def get_starting_gtids(self) -> dict:
        """Parse starting_gtids JSON mapping keyspace -> shard -> GTID."""
        if not self.starting_gtids:
            return {}
        try:
            parsed = json.loads(self.starting_gtids)
        except json.JSONDecodeError as exc:
            raise ValueError(
                f"could not unmarshal starting gtids from string '{self.starting_gtids}'"
            ) from exc
        if not isinstance(parsed, dict):
            raise ValueError(
                f"could not unmarshal starting gtids from string '{self.starting_gtids}'"
            )
        return parsed

    def configured_shard_list(self) -> list:
        """
        Return the deduplicated list of configured shard names, or empty list if unfiltered.
        Returns:
            list: Configured shard names in order.
        """
        if not self.shards:
            return []
        result = []
        for raw_shard in self.shards.split(","):
            shard = raw_shard.strip()
            if shard and shard not in result:
                result.append(shard)
        return result

    def get_initial_state(self, keyspace_or_database: str, shards: list) -> dict:
        """Return initial wire-compatible ShardStates dict for all target shards."""
        # For serializing initial TableCursor protobufs into wire-compatible state dicts
        from planetscale.state import table_cursor_to_serialized_cursor

        target_shards = list(shards)

        configured_shards = self.configured_shard_list()
        if configured_shards:
            found_shards = set(shards)
            for configured in configured_shards:
                if configured not in found_shards:
                    raise ValueError(f"shard {configured} does not exist on the source database")
            target_shards = configured_shards

        starting_gtids = {}
        if self.starting_gtids:
            starting_gtids = self.get_starting_gtids()

        shard_cursors = {}
        for shard in target_shards:
            position = ""
            ks_gtids = starting_gtids.get(keyspace_or_database)
            if isinstance(ks_gtids, dict) and shard in ks_gtids:
                position = str(ks_gtids[shard])

            cursor = psdbconnect_v1alpha1_pb2.TableCursor(
                shard=shard,
                keyspace=keyspace_or_database,
                position=position,
            )
            shard_cursors[shard] = table_cursor_to_serialized_cursor(cursor)

        return {"shards": shard_cursors}


def use_secure_connection() -> bool:
    """Return False only when PS_END_TO_END_TEST_RUN disables TLS verification."""
    e2e = os.environ.get("PS_END_TO_END_TEST_RUN", "")
    if e2e in ("yes", "y", "true", "1"):
        return False
    return True


def parse_bool(value, field_name: str) -> bool:
    """Parse a string/bool configuration value matching Go strconv.ParseBool."""
    if isinstance(value, bool):
        return value
    if value is None:
        return False
    text = str(value).strip()
    if text == "":
        return False
    if text in ("1", "t", "T", "true", "TRUE", "True"):
        return True
    if text in ("0", "f", "F", "false", "FALSE", "False"):
        return False
    raise ValueError(f"{field_name} is not a boolean")


def _optional_text(configuration: dict, key: str) -> str:
    """Return a stripped optional string value, or empty string for missing/placeholder values."""
    raw = str(configuration.get(key) or "").strip()
    return "" if _is_placeholder(raw) else raw


def _optional_bool(configuration: dict, key: str) -> bool:
    """Parse an optional boolean configuration key, treating empty/placeholder as False."""
    raw = _optional_text(configuration, key)
    return parse_bool(raw, key) if raw else False


def _validate_required_fields(configuration: dict, include_password: bool):
    """Validate that required configuration keys are present, valid, and not placeholders."""
    required_fields = [
        ("username", "username not found in configuration"),
        ("database", "database not found in configuration"),
        ("host", "hostname not found in configuration"),
    ]
    if include_password:
        required_fields.insert(1, ("password", "password not found in configuration"))

    for key, error_message in required_fields:
        raw_val = configuration.get(key)
        if raw_val is None or str(raw_val).strip() == "":
            raise ValueError(error_message)
        if _is_placeholder(str(raw_val)):
            raise ValueError(f"configuration value for '{key}' is still a placeholder")

    host_val = str(configuration["host"]).strip()
    if "://" in host_val or "/" in host_val or ":" in host_val:
        raise ValueError(
            "configuration value for 'host' must be a bare host name such as "
            "aws.connect.psdb.cloud without a scheme, port, or path"
        )

    legacy_tables = _optional_text(configuration, "tables")
    if legacy_tables:
        raise ValueError(
            "configuration key 'tables' is not supported in this version; remove 'tables' from "
            "configuration.json and use Fivetran schema/table selection instead"
        )


def source_from_configuration(configuration: dict) -> PlanetScaleSource:
    """Validate and construct a PlanetScaleSource from a flat CSDK config dict."""
    # For detecting SDK regression replay mode where password fields are stripped
    from planetscale.replay_support import is_replaying

    if not isinstance(configuration, dict):
        raise ValueError("configuration must be a dictionary")

    # Note: `fivetran debug --replay` strips Password fields from record_data/configuration.json,
    # so `password` is absent during replay while still required in all live/production runs.
    _validate_required_fields(configuration, include_password=not is_replaying())

    return PlanetScaleSource(
        host=str(configuration["host"]).strip(),
        database=str(configuration["database"]).strip(),
        username=str(configuration["username"]),
        password=str(configuration.get("password") or ""),
        shards=_optional_text(configuration, "shards"),
        treat_tiny_int_as_boolean=_optional_bool(configuration, "treat_tiny_int_as_boolean"),
        use_replica=_optional_bool(configuration, "use_replica"),
        starting_gtids=_optional_text(configuration, "starting_gtids"),
    )
