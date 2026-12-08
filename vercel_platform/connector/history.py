"""Deployments and events: read newest first, in a window that ends at the newest record already synced.

Each read covers one window. Its position is checkpointed after every page, and the saved newest time advances
only after the window's last page, so a sync that stops midway continues from the next page of the same window.
With project_ids set, each configured project is read with its own window, whether or not it is still in the
project list, so the history of a deleted project is still read.

Deployments have no update time, and their state changes after they are created, so each window starts
deployment_lookback_hours before the newest deployment already synced and those deployments are written again.
Events do not change, so their window starts at the newest event already synced.
"""

# For formatting event times as the ISO 8601 text the events endpoint requires
from datetime import datetime, timezone

# The paced, retrying client for the Vercel REST API
import vercel_client

# The state keys and the checkpoint
from sync_state import DEPLOYMENTS_STATE, EVENTS_STATE, save_state, upsert_row

# Destination table names
from vercel_tables import DEPLOYMENT_TABLE, EVENT_TABLE

# Row building, and the error for a record that cannot be keyed or placed in time
from transforms import (
    RecordLayoutError,
    RowIssues,
    build_deployment_row,
    build_event_row,
    creation_ms,
)

__MILLISECONDS_PER_HOUR = 3_600_000
__MILLISECONDS_PER_DAY = 86_400_000
# The scope key of a window that covers every project of the team
ALL_PROJECTS = "*"


def iso_milliseconds(milliseconds: int) -> str:
    """
    Format a Unix time in milliseconds as ISO 8601 UTC text with milliseconds.

    Args:
        milliseconds: the time

    Returns:
        Text such as 2026-01-15T08:30:00.123Z
    """
    moment = datetime.fromtimestamp(milliseconds / 1000, tz=timezone.utc)
    return moment.strftime("%Y-%m-%dT%H:%M:%S.") + f"{milliseconds % 1000:03d}Z"


def scopes(settings: dict) -> list:
    """
    List the windows a history table is read in.

    Args:
        settings: the parsed configuration

    Returns:
        The configured project ids, or the single scope that covers the whole team
    """
    return list(settings["project_ids"]) or [ALL_PROJECTS]


def _entry(state: dict, section: str, scope: str) -> dict:
    """
    Read the saved position of one scope of a history table.

    Args:
        state: the sync state
        section: DEPLOYMENTS_STATE or EVENTS_STATE
        scope: a project id or ALL_PROJECTS

    Returns:
        The dictionary held in the state, created when it is missing
    """
    if not isinstance(state[section].get(scope), dict):
        state[section][scope] = {}
    return state[section][scope]


def sync_deployments(client, settings: dict, state: dict, now_ms: int, issues: RowIssues, counts):
    """
    Read every scope's deployment window and write the deployments in it.

    Args:
        client: the paced session
        settings: the parsed configuration
        state: the sync state, checkpointed after every page
        now_ms: the time the sync started, in Unix milliseconds
        issues: counts of values the sync could not use
        counts: rows written per table, updated in place

    Raises:
        RecordLayoutError: if a deployment has no id, or a first window's deployments have no usable creation
            time
        VercelApiError: if a page cannot be read, other than a 404 for a configured project
    """
    for scope in scopes(settings):
        entry = _entry(state, DEPLOYMENTS_STATE, scope)
        window = entry.get("window")
        if not isinstance(window, dict) or not isinstance(window.get("since"), int):
            newest = entry.get("newest")
            if isinstance(newest, int) and newest > 0:
                since = newest - settings["deployment_lookback_hours"] * __MILLISECONDS_PER_HOUR
            else:
                since = now_ms - settings["deployment_history_days"] * __MILLISECONDS_PER_DAY
                newest = 0
            window = {
                "since": since,
                "until": None,
                "newest": newest,
            }
            entry["window"] = window
        project_id = None if scope == ALL_PROJECTS else scope
        rows_read = 0
        # The deployments of the page before, which the next page can return again. Kept only for this run:
        # a sync that resumes later writes them again, so a deployment whose state changed in between gets
        # its newer state.
        previous_page_ids = set()
        # Cursors this run has followed in the window; one the API returns again fails the sync, not a loop
        followed = set()
        while True:
            try:
                rows, next_until = vercel_client.fetch_deployments_page(
                    client, window["since"], window["until"], project_id
                )
            except vercel_client.VercelNotFoundError:
                if project_id is None:
                    raise
                # The endpoint answers 404 for a project the team no longer has, or an ID that is wrong. The
                # project's events are still read. The window is kept with its start and read again from its
                # newest end: pages are newest first, so saving the newest time read so far would skip the older
                # pages not yet read, and rebuilding the window from the clock would move its start forward.
                issues.deployment_projects_not_found += 1
                window["until"] = None
                save_state(state, issues)
                break
            created = [creation_ms(raw, "created", "createdAt") for raw in rows]
            rows_read += len(rows)
            for raw, created_at in zip(rows, created):
                # A creation time after the sync started never becomes the saved position, so one bad
                # value cannot stop later deployments from being read
                if created_at is not None:
                    window["newest"] = max(window["newest"], min(created_at, now_ms))
                # A page starts with the deployments of the previous page edge's millisecond again
                if isinstance(raw.get("uid"), str) and raw["uid"] in previous_page_ids:
                    continue
                upsert_row(DEPLOYMENT_TABLE, build_deployment_row(raw, issues, created_at), counts)
            if next_until is None:
                if rows_read and not window["newest"]:
                    # A first window whose deployments have no usable time means the API changed how it
                    # sends them; carrying on would read the whole history window again on every sync. A
                    # window that starts from a saved position, or resumes one with a usable time, never
                    # fails here.
                    raise RecordLayoutError(
                        "The API returned deployments without a usable created time"
                    )
                # A window that found no deployment leaves the position unset, so the next sync reads
                # deployment_history_days back again instead of from the start of Unix time
                if window["newest"]:
                    entry["newest"] = window["newest"]
                entry.pop("window")
                save_state(state, issues)
                break
            if next_until is vercel_client.UNCLEAR_END:
                # The window may go on past this page. It is kept with its start and read again from its newest
                # end by the next sync, so nothing this one could not reach is skipped and the saved newest time
                # does not move until the window completes.
                issues.reads_ended_unconfirmed += 1
                window["until"] = None
                save_state(state, issues)
                break
            vercel_client.check_new_cursor(
                followed,
                next_until,
                "deployments" if project_id is None else f"deployments of project {project_id}",
            )
            window["until"] = next_until
            # The next page can repeat only deployments of this page, those of the edge's millisecond
            previous_page_ids = {raw["uid"] for raw in rows if isinstance(raw.get("uid"), str)}
            save_state(state, issues)


def sync_events(client, settings: dict, state: dict, now_ms: int, issues: RowIssues, counts):
    """
    Read every scope's event window and write the events in it.

    The endpoint sends no cursor. Each next page is requested with until one millisecond after the oldest event of
    the page before, so events that share that millisecond are read again on the next page, and the ones already
    written are skipped by id.

    Args:
        client: the paced session
        settings: the parsed configuration
        state: the sync state, checkpointed after every page
        now_ms: the time the sync started, in Unix milliseconds
        issues: counts of values the sync could not use
        counts: rows written per table, updated in place

    Raises:
        VercelApiError: if a page cannot be read, or a full page of events all share one millisecond, which no
            until value can page past
        RecordLayoutError: if an event has no id, a full page has no usable createdAt, or a first window's
            events have none
    """
    for scope in scopes(settings):
        entry = _entry(state, EVENTS_STATE, scope)
        window = entry.get("window")
        if not isinstance(window, dict) or not isinstance(window.get("boundary_ids"), list):
            newest = entry.get("newest")
            window = {
                "since": (
                    iso_milliseconds(newest) if isinstance(newest, int) and newest > 0 else None
                ),
                "until": None,
                "boundary_ids": [],
                "newest": newest if isinstance(newest, int) and newest > 0 else 0,
            }
            entry["window"] = window
        project_id = None if scope == ALL_PROJECTS else scope
        limit = vercel_client.EVENT_PAGE_SIZE
        rows_read = 0
        while True:
            until = None if window["until"] is None else iso_milliseconds(window["until"])
            rows = vercel_client.fetch_events_page(
                client, window["since"], until, project_id, limit
            )
            created = [creation_ms(raw, "createdAt") for raw in rows]
            usable = [created_at for created_at in created if created_at is not None]
            full = len(rows) >= limit
            if full and not usable:
                raise RecordLayoutError(
                    "The API returned a full page of events without a usable createdAt to page past"
                )
            if full and len(set(usable)) == 1:
                # until cannot move past this millisecond, so the same page is read again with the largest
                # limit the endpoint accepts, which reaches past the millisecond unless it holds more events
                if limit >= vercel_client.EVENT_MAX_PAGE_SIZE:
                    raise vercel_client.VercelApiError(
                        f"events: {len(rows)} events share one millisecond or have no usable createdAt, so "
                        "the rest cannot be paged past"
                    )
                limit = vercel_client.EVENT_MAX_PAGE_SIZE
                continue
            rows_read += len(rows)
            for raw, created_at in zip(rows, created):
                if created_at is not None:
                    window["newest"] = max(window["newest"], min(created_at, now_ms))
                if raw.get("id") in window["boundary_ids"]:
                    continue
                upsert_row(
                    EVENT_TABLE,
                    build_event_row(raw, settings["include_event_text"], issues, created_at),
                    counts,
                )
            if not full:
                if rows_read and not window["newest"]:
                    # A first window whose events have no usable time means the API changed how it sends
                    # them; carrying on would read the whole event history again on every sync
                    raise RecordLayoutError("The API returned events without a usable createdAt")
                if window["newest"]:
                    entry["newest"] = window["newest"]
                entry.pop("window")
                save_state(state, issues)
                break
            oldest = min(usable)
            limit = vercel_client.EVENT_PAGE_SIZE
            window["until"] = oldest + 1
            window["boundary_ids"] = [
                raw.get("id") for raw, created_at in zip(rows, created) if created_at == oldest
            ]
            save_state(state, issues)
