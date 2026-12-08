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

# For a digest of each billing row, to tell two different rows under one key apart
import hashlib

# For writing a row as text before its digest is taken
import json

# For the billing day boundary, midnight in Los Angeles in winter and in summer
from zoneinfo import ZoneInfo

# The paced, retrying client for the Vercel REST API
import vercel_client

# The state key and the checkpoint
from sync_state import BILLING_STATE, save_state, upsert_row

# Destination table name
from vercel_tables import BILLING_CHARGE_TABLE

# Row building
from transforms import RowIssues, build_billing_charge_row

BILLING_TIME_ZONE = ZoneInfo("America/Los_Angeles")
# The API returns rows dated up to this many days after today
DAYS_AFTER_TODAY = 2
# The largest billing_history_days, one year
MAX_HISTORY_DAYS = 365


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


def _first_day(settings: dict, state: dict, now: datetime) -> date:
    """
    Tell the first day this sync reads.

    Args:
        settings: the parsed configuration
        state: the sync state
        now: the time billing starts

    Returns:
        billing_history_days before today on the first sync; otherwise the earlier of the saved day and the
        lookback start
    """
    today = billing_today(now)
    saved = _saved_day(state[BILLING_STATE].get("resume_from"))
    if saved is None:
        return today - timedelta(days=settings["billing_history_days"])
    # The lookback never reaches before the history the first sync read
    lookback = min(settings["billing_lookback_days"], settings["billing_history_days"])
    return min(saved, today - timedelta(days=lookback))


def billing_days(settings: dict, state: dict, now: datetime) -> list:
    """
    List the days this sync reads.

    Args:
        settings: the parsed configuration
        state: the sync state
        now: the time billing starts

    Returns:
        Every day from the first to read through two days after today, oldest first
    """
    last = billing_today(now) + timedelta(days=DAYS_AFTER_TODAY)
    first = _first_day(settings, state, now)
    return [first + timedelta(days=n) for n in range((last - first).days + 1)]


def sync_billing(client, settings: dict, state: dict, now: datetime, issues: RowIssues, counts):
    """
    Read and write the charges of each day, checkpointing after each one.

    Args:
        client: the paced session
        settings: the parsed configuration
        state: the sync state, checkpointed after every day
        now: the time billing starts
        issues: counts of values the sync could not use
        counts: rows written per table, updated in place
    """
    for day in billing_days(settings, state, now):
        next_day = day + timedelta(days=1)
        # A SHA-256 digest of each row of this day by charge_id. Two different rows under one key would leave only
        # the second in the destination, so that is reported. Only the digests are kept, never the rows.
        day_digests = {}
        for raw in vercel_client.fetch_billing_charges(
            client, day.isoformat(), next_day.isoformat()
        ):
            row = build_billing_charge_row(raw, issues)
            # -0.0 and 0.0 are one value, so both are written as 0.0 before the digest is taken
            values = {k: 0.0 if isinstance(v, float) and v == 0 else v for k, v in row.items()}
            digest = hashlib.sha256(json.dumps(values, sort_keys=True).encode("utf-8")).digest()
            earlier = day_digests.get(row["charge_id"])
            if earlier is not None and earlier != digest:
                issues.charges_repeated += 1
            day_digests[row["charge_id"]] = digest
            upsert_row(BILLING_CHARGE_TABLE, row, counts)
        state[BILLING_STATE]["resume_from"] = next_day.isoformat()
        save_state(state, issues)
