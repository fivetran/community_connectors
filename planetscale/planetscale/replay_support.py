"""Helpers for Fivetran Connector SDK @action record-and-replay state checks."""

# For decorating source I/O reads so `fivetran debug --record` and `--replay` can capture them
from fivetran_connector_sdk import action


def is_recording() -> bool:
    """
    Return True only when running locally under `fivetran debug --record`.
    Returns:
        bool: True when SDK regression recording is active.
    """
    try:
        # For inspecting the CLI regression recorder flag when available locally
        from fivetran_connector_sdk_cli.regression_test import decorator_helper

        return bool(getattr(decorator_helper, "_recording", False))
    except ImportError:
        return False


def is_replaying() -> bool:
    """
    Return True only when running locally under `fivetran debug --replay`.
    Returns:
        bool: True when SDK regression replay is active.
    """
    try:
        # For inspecting the CLI regression replayer flag when available locally
        from fivetran_connector_sdk_cli.regression_test import decorator_helper

        return bool(getattr(decorator_helper, "_replaying", False))
    except ImportError:
        return False


def is_record_or_replay() -> bool:
    """
    Return True when either local regression recording or replaying is active.
    Returns:
        bool: True when either recording or replaying is active.
    """
    return is_recording() or is_replaying()


__all__ = ["action", "is_recording", "is_replaying", "is_record_or_replay"]
