"""Unit tests for the Grades.com connector, with mocked HTTP responses (no network, no API key).

Run from the connector folder:  python -m pytest tests -v
"""

import sys
from datetime import date
from pathlib import Path
from unittest.mock import patch

import pytest
import requests

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import connector as grades  # noqa: E402

COMPANY_A = "924b265a-d5eb-4c8a-a88b-753a5aaba92a"
COMPANY_B = "7e2d9a41-3c6b-4f08-9d15-b8a0c4e6f213"
CONFIGURATION = {
    "api_key": "test-key-not-real",
    "start_date": "<OPTIONAL_FIRST_REVIEW_DATE_YYYY_MM_DD>",
    "lookback_days": "<OPTIONAL_LOOKBACK_DAYS_DEFAULT_30>",
}
TODAY = date(2026, 12, 24)


class FakeResponse:
    """A minimal stand-in for requests.Response."""

    def __init__(self, status_code=200, body=None, headers=None):
        self.status_code = status_code
        self._body = body
        self.headers = headers or {}
        self.text = "" if body is None else str(body)

    def json(self):
        if self._body is None:
            raise ValueError("no JSON")
        return self._body


class FakeSession:
    """Serves queued responses per URL path and records every request."""

    def __init__(self, routes):
        self.routes = {path: list(responses) for path, responses in routes.items()}
        self.calls = []

    def get(self, url, params=None, timeout=None, allow_redirects=True):
        path = url.replace("https://app.grades.com/api/v1", "")
        self.calls.append((path, dict(params or {})))
        queue = self.routes.get(path)
        if queue is None:
            raise AssertionError(f"unexpected request to {path}")
        response = queue.pop(0) if len(queue) > 1 else queue[0]
        if isinstance(response, Exception):
            raise response
        return response


def review(uuid, published_at, rating=5):
    return {
        "uuid": uuid,
        "source_name": "Google",
        "rating": rating,
        "author": "Jane D.",
        "text": "Great visit.",
        "published_at": published_at,
        "response_text": None,
        "needs_reply": True,
        "removed_at": None,
    }


def stats_body():
    return {
        "data": {
            "from": "2026-12-01",
            "to": "2026-12-24",
            "timezone": "America/New_York",
            "total": 3,
            "average_rating": 4.7,
            "responded": 2,
            "unanswered": 1,
            "by_rating": {"1": 0, "2": 0, "3": 0, "4": 1, "5": 2, "unrated": 0},
            "by_platform": [{"platform": "google", "name": "Google", "count": 3}],
        }
    }


@pytest.fixture
def operations():
    """Replace the SDK operations, logger and sleeps so the tests run without the tester and without waiting."""
    with patch.object(grades, "op") as mocked_op, patch.object(grades, "log"), patch.object(
        grades.time, "sleep"
    ) as sleep:
        mocked_op.sleep = sleep
        yield mocked_op


def upserts(mocked_op, table):
    return [
        c.kwargs["data"] for c in mocked_op.upsert.call_args_list if c.kwargs["table"] == table
    ]


def test_schema_tables_and_primary_keys():
    tables = {t["table"]: t["primary_key"] for t in grades.schema({})}
    assert tables == {
        "company": ["uuid"],
        "review": ["uuid"],
        "review_stats": ["company_uuid", "period_start"],
    }


@pytest.mark.parametrize(
    "configuration, message",
    [
        ({}, "api_key"),
        ({"api_key": "<YOUR_GRADES_API_KEY>"}, "api_key"),
        ({"api_key": "has space"}, "not a valid"),
        ({"api_key": "k", "start_date": "12/01/2026"}, "start_date"),
        ({"api_key": "k", "lookback_days": "-1"}, "lookback_days"),
        ({"api_key": "k", "lookback_days": "9999"}, "lookback_days"),
    ],
)
def test_validate_configuration_rejects_bad_values(configuration, message):
    with pytest.raises(ValueError, match=message):
        grades.validate_configuration(configuration)


def test_validate_configuration_accepts_placeholders_for_optional_values():
    grades.validate_configuration(CONFIGURATION)
    grades.validate_configuration(
        {"api_key": "k", "start_date": "2024-01-01", "lookback_days": "7"}
    )


def test_first_sync_pages_reviews_and_checkpoints_cursor(operations):
    session = FakeSession(
        {
            "/companies": [
                FakeResponse(
                    body={"data": [{"uuid": COMPANY_A, "name": "Acme Dental"}], "meta": {}}
                )
            ],
            f"/companies/{COMPANY_A}/reviews": [
                FakeResponse(
                    body={
                        "data": [
                            review("r1", "2026-11-01T10:00:00Z"),
                            review("r2", "2026-11-05T10:00:00Z"),
                        ],
                        "meta": {"next_cursor": "page2"},
                    }
                ),
                FakeResponse(
                    body={
                        "data": [review("r3", "2026-12-02T08:30:00.000000Z")],
                        "meta": {"next_cursor": None},
                    }
                ),
            ],
            f"/companies/{COMPANY_A}/stats/period": [FakeResponse(body=stats_body())],
        }
    )
    state = {}
    with patch.object(grades, "create_session", return_value=session), patch.object(
        grades, "get_today", return_value=TODAY
    ):
        grades.update(CONFIGURATION, state)

    companies = upserts(operations, "company")
    assert companies == [{"uuid": COMPANY_A, "name": "Acme Dental"}]

    reviews = upserts(operations, "review")
    assert [r["uuid"] for r in reviews] == ["r1", "r2", "r3"]
    assert all(r["company_uuid"] == COMPANY_A for r in reviews)

    review_calls = [params for path, params in session.calls if path.endswith("/reviews")]
    assert review_calls[0] == {"sort": "oldest", "include_removed": "true", "limit": 100}
    assert review_calls[1]["cursor"] == "page2"

    assert state["reviews_published_through"][COMPANY_A] == "2026-12-02T08:30:00Z"
    assert operations.checkpoint.call_count >= 3


def test_incremental_sync_uses_published_from_with_lookback(operations):
    session = FakeSession(
        {
            f"/companies/{COMPANY_A}/reviews": [
                FakeResponse(body={"data": [], "meta": {"next_cursor": None}})
            ],
        }
    )
    state = {"reviews_published_through": {COMPANY_A: "2026-12-10T00:00:00Z"}}
    configuration = dict(CONFIGURATION, lookback_days="7")
    count = grades.sync_reviews(session, configuration, state, COMPANY_A)

    assert count == 0
    assert session.calls[0][1]["published_from"] == "2026-12-03T00:00:00Z"
    # An empty page never moves the cursor back.
    assert state["reviews_published_through"][COMPANY_A] == "2026-12-10T00:00:00Z"


def test_first_sync_uses_start_date(operations):
    session = FakeSession(
        {f"/companies/{COMPANY_A}/reviews": [FakeResponse(body={"data": [], "meta": {}})]}
    )
    grades.sync_reviews(session, dict(CONFIGURATION, start_date="2024-01-01"), {}, COMPANY_A)
    assert session.calls[0][1]["published_from"] == "2024-01-01"


def test_stats_first_sync_reads_twelve_months_then_two(operations):
    session = FakeSession(
        {f"/companies/{COMPANY_A}/stats/period": [FakeResponse(body=stats_body())]}
    )
    state = {}
    grades.sync_review_stats(session, state, COMPANY_A, TODAY)

    periods = [params for _, params in session.calls]
    assert len(periods) == 12
    assert periods[0] == {"from": "2026-01-01", "to": "2026-01-31"}
    assert periods[-1] == {"from": "2026-12-01", "to": "2026-12-24"}
    rows = upserts(operations, "review_stats")
    assert rows[-1]["period_start"] == "2026-12-01"
    assert rows[-1]["total"] == 3
    assert state["stats_synced_month"][COMPANY_A] == "2026-12"

    session.calls.clear()
    grades.sync_review_stats(session, state, COMPANY_A, date(2027, 1, 3))
    assert [params for _, params in session.calls] == [
        {"from": "2026-11-01", "to": "2026-11-30"},
        {"from": "2026-12-01", "to": "2026-12-31"},
        {"from": "2027-01-01", "to": "2027-01-03"},
    ]


def test_retries_429_honoring_retry_after(operations):
    session = FakeSession(
        {
            "/companies": [
                FakeResponse(429, {"title": "Too Many Requests"}, {"Retry-After": "7"}),
                FakeResponse(503, {"title": "Unavailable"}),
                FakeResponse(body={"data": [], "meta": {}}),
            ]
        }
    )
    body = grades.fetch_json(session, "/companies", {})
    assert body == {"data": [], "meta": {}}
    delays = [c.args[0] for c in operations.sleep.call_args_list]
    assert delays == [7, 4]


def test_retries_connection_errors_then_gives_up(operations):
    session = FakeSession({"/companies": [requests.ConnectionError("down")]})
    with pytest.raises(RuntimeError, match="Could not reach Grades.com"):
        grades.fetch_json(session, "/companies", {})
    assert len(session.calls) == grades.__dict__["__MAX_RETRIES"]


def test_unauthorized_fails_fast_without_leaking_key(operations):
    session = FakeSession({"/companies": [FakeResponse(401, {"title": "Unauthenticated."})]})
    with pytest.raises(ValueError) as error:
        grades.fetch_json(session, "/companies", {})
    assert "test-key-not-real" not in str(error.value)
    assert len(session.calls) == 1
    operations.sleep.assert_not_called()


def test_business_without_access_is_skipped_for_that_table(operations):
    session = FakeSession(
        {
            "/companies": [
                FakeResponse(body={"data": [{"uuid": COMPANY_A}, {"uuid": COMPANY_B}], "meta": {}})
            ],
            f"/companies/{COMPANY_A}/reviews": [
                FakeResponse(402, {"detail": "Plan upgrade required"})
            ],
            f"/companies/{COMPANY_A}/stats/period": [FakeResponse(409, {"detail": "not_an_hq"})],
            f"/companies/{COMPANY_B}/reviews": [
                FakeResponse(body={"data": [review("b1", "2026-12-01T00:00:00Z")], "meta": {}})
            ],
            f"/companies/{COMPANY_B}/stats/period": [FakeResponse(body=stats_body())],
        }
    )
    state = {}
    with patch.object(grades, "create_session", return_value=session):
        grades.update(CONFIGURATION, state)

    assert [r["uuid"] for r in upserts(operations, "review")] == ["b1"]
    assert {r["company_uuid"] for r in upserts(operations, "review_stats")} == {COMPANY_B}
    assert COMPANY_A not in state.get("reviews_published_through", {})
    assert COMPANY_A not in state.get("stats_synced_month", {})


def test_missing_scope_fails_the_sync(operations):
    session = FakeSession(
        {
            "/companies": [FakeResponse(body={"data": [{"uuid": COMPANY_A}], "meta": {}})],
            f"/companies/{COMPANY_A}/reviews": [
                FakeResponse(403, {"detail": "Missing scope", "required_scopes": ["reviews:read"]})
            ],
        }
    )
    with patch.object(grades, "create_session", return_value=session):
        with pytest.raises(ValueError, match="scope"):
            grades.update(CONFIGURATION, {})


def test_session_sends_bearer_key_and_user_agent():
    session = grades.create_session(" abc123 ")
    assert session.headers["Authorization"] == "Bearer abc123"
    assert session.headers["Accept"] == "application/json"
    assert session.headers["User-Agent"].startswith("fivetran-community-connector-grades/")
