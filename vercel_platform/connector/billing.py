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
from datetime import date, datetime, timedelta

# For the billing day boundary, midnight in Los Angeles in winter and in summer
from zoneinfo import ZoneInfo

# The paced, retrying client for the Vercel REST API
import vercel_client

# For supporting Data operations like upsert(), update(), delete() and checkpoint()
from fivetran_connector_sdk import Operations as op

# The state key and the checkpoint
from sync_state import BILLING_STATE, save_state

# Destination table name
from vercel_tables import BILLING_CHARGE_TABLE

# Row building
from transforms import RowIssues, build_billing_charge_row

BILLING_TIME_ZONE = ZoneInfo("America/Los_Angeles")
# The API returns rows dated up to this many days after today
DAYS_AFTER_TODAY = 2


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
    for day in billing_days(settings, state, now):
        next_day = day + timedelta(days=1)
        for raw in vercel_client.fetch_billing_charges(
            client, day.isoformat(), next_day.isoformat()
        ):
            # The 'upsert' operation is used to insert or update data in the destination table.
            # The first argument is the name of the destination table.
            # The second argument is a dictionary containing the record to be upserted.
            op.upsert(table=BILLING_CHARGE_TABLE, data=build_billing_charge_row(raw, issues))
            counts[BILLING_CHARGE_TABLE] = counts.get(BILLING_CHARGE_TABLE, 0) + 1
        state[BILLING_STATE]["resume_from"] = next_day.isoformat()
        save_state(state, issues)
