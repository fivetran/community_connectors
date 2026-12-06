"""Billing charges: Vercel's FOCUS cost rows, one request and one checkpoint per day.

Vercel bills in days that start at midnight in Los Angeles, so the days are counted in that time zone. The first
sync starts billing_history_days before today. Each later sync reads again the last billing_lookback_days days (at
most billing_history_days), because the charges of a recent day can still change. Every sync reads through two
days after today, because the API already returns rows dated then.

The endpoint has no project filter, so this table always covers the whole team, whatever project_ids holds. It
answers HTTP 404 to a token that cannot read billing; that is raised as an access error, never read as a day
without charges.
"""

# For counting billing days
from datetime import date, datetime, timedelta, timezone

# For the billing day boundary, midnight in Los Angeles in winter and in summer
from zoneinfo import ZoneInfo

# The paced, retrying client for the Vercel REST API
import vercel_client

# For enabling Logs in your connector code
from fivetran_connector_sdk import Logging as log

# For reporting skipped days on the Fivetran dashboard
from fivetran_connector_sdk import Operations as op

# The state key and the checkpoint
from sync_state import BILLING_STATE, save_state, upsert_row

# Destination table name
from vercel_tables import BILLING_CHARGE_TABLE

# Row building
from transforms import RowIssues, build_billing_charge_row

BILLING_TIME_ZONE = ZoneInfo("America/Los_Angeles")
# The API returns rows dated up to this many days after today
DAYS_AFTER_TODAY = 2
# The oldest day a sync asks for, in days before the UTC date: the one year the endpoint answers. Also the
# largest billing_history_days.
OLDEST_DAY = 365


def billing_today(now: datetime) -> date:
    """
    Tell which billing day a moment falls in.

    Args:
        now: an aware datetime

    Returns:
        The calendar date in Los Angeles
    """
    return now.astimezone(BILLING_TIME_ZONE).date()


def _saved_day(value):
    """
    Read the saved first day of the next read.

    Args:
        value: the saved text, or anything else when nothing usable is saved

    Returns:
        The date, or None
    """
    if not isinstance(value, str):
        return None
    try:
        return date.fromisoformat(value)
    except ValueError:
        return None


def oldest_billing_day(now: datetime) -> date:
    """
    Tell the oldest day a sync asks for.

    Args:
        now: the time the sync started

    Returns:
        OLDEST_DAY days before the UTC date
    """
    return now.astimezone(timezone.utc).date() - timedelta(days=OLDEST_DAY)


def billing_days(settings: dict, state: dict, now: datetime) -> list:
    """
    List the days this sync reads.

    Args:
        settings: the parsed configuration
        state: the sync state
        now: the time the sync started

    Returns:
        Every day from the first to read through two days after today, oldest first
    """
    today = billing_today(now)
    last = today + timedelta(days=DAYS_AFTER_TODAY)
    saved = _saved_day(state[BILLING_STATE].get("resume_from"))
    if saved is None:
        first = today - timedelta(days=settings["billing_history_days"])
    else:
        # The lookback never reaches before the history the first sync read
        lookback = min(settings["billing_lookback_days"], settings["billing_history_days"])
        first = min(saved, today - timedelta(days=lookback))
    # The endpoint answers one year back, counted from the UTC date, which is a day ahead of Los Angeles in the
    # evening there. A sync after a long pause starts at the oldest day it serves.
    first = max(first, oldest_billing_day(now))
    return [first + timedelta(days=n) for n in range((last - first).days + 1)]


def sync_billing(client, settings: dict, state: dict, now: datetime, issues: RowIssues, counts):
    """
    Read and write the charges of each day, checkpointing after each one.

    Args:
        client: the paced session
        settings: the parsed configuration
        state: the sync state, checkpointed after every day
        now: the time the sync started
        issues: counts of values the sync could not use
        counts: rows written per table, updated in place
    """
    saved = _saved_day(state[BILLING_STATE].get("resume_from"))
    oldest = oldest_billing_day(now)
    if saved is not None and saved < oldest:
        message = (
            f"Billing charges from {saved.isoformat()} to {(oldest - timedelta(days=1)).isoformat()} were not "
            f"read: the last sync stopped there, and the endpoint answers no day older than {OLDEST_DAY} days."
        )
        log.warning(message)
        op.warning(message)
    for day in billing_days(settings, state, now):
        next_day = day + timedelta(days=1)
        for raw in vercel_client.fetch_billing_charges(
            client, day.isoformat(), next_day.isoformat()
        ):
            upsert_row(BILLING_CHARGE_TABLE, build_billing_charge_row(raw, issues), counts)
        state[BILLING_STATE]["resume_from"] = next_day.isoformat()
        save_state(state, issues)
