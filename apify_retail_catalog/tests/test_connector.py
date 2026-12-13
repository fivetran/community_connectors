"""Exercise the connector against the released WebRouter HTTP path without a network."""

from unittest.mock import Mock

import httpx
import pytest

import connector

_CONFIGURATION = {"apify_dataset_id": "FixtureDataset", "apify_api_token": "fixture-only"}
_PRODUCTS = [
    {"product_id": "mug", "name": "Ceramic mug"},
    {"product_id": "mat", "name": "Desk mat"},
    {"product_id": "mug", "name": "Blue ceramic mug"},
]


@pytest.fixture
def operations(monkeypatch):
    operations = Mock()
    monkeypatch.setattr(connector, "op", operations)
    monkeypatch.setattr(connector, "log", Mock())
    monkeypatch.setattr(connector, "sleep", lambda seconds: None)
    return operations


@pytest.fixture
def serve_pages(monkeypatch):
    """Intercept every transport call and require the exact read-only request."""
    monkeypatch.setenv("APIFY_API_TOKEN", "ambient-only")
    monkeypatch.delenv("HTTPS_PROXY", raising=False)
    monkeypatch.delenv("https_proxy", raising=False)
    monkeypatch.delenv("ALL_PROXY", raising=False)
    monkeypatch.delenv("all_proxy", raising=False)

    def serve(pages):
        offsets = []

        def respond(transport, request):
            assert request.method == "GET"
            assert request.url.scheme == "https"
            assert request.url.host == "api.apify.com"
            assert request.url.path == "/v2/datasets/FixtureDataset/items"
            assert request.headers["Authorization"] == "Bearer fixture-only"
            assert request.url.params["fields"] == "product_id,name"
            assert request.url.params["format"] == "json"
            assert request.url.params["limit"] == "100"
            offset = int(request.url.params["offset"])
            offsets.append(offset)
            response = pages[offset]
            if isinstance(response, int):
                return httpx.Response(response, json={"error": "fixture error"})
            return httpx.Response(200, json=response)

        monkeypatch.setattr(httpx.HTTPTransport, "handle_request", respond)
        return offsets

    return serve


def test_resumes_after_an_interrupted_page(serve_pages, operations):
    offsets = serve_pages({0: _PRODUCTS[:2], 2: 503})

    with pytest.raises(RuntimeError, match="offset 2"):
        connector.update(_CONFIGURATION, {})

    assert offsets == [0, 2, 2, 2]
    operations.checkpoint.assert_called_once_with(
        {"dataset_id": "FixtureDataset", "next_offset": 2}
    )
    state = operations.checkpoint.call_args.args[0]
    operations.reset_mock()
    offsets = serve_pages({2: _PRODUCTS[2:], 3: []})

    connector.update(_CONFIGURATION, state)

    assert offsets == [2, 3]
    operations.upsert.assert_called_once_with(
        table="retail_products",
        data={"dataset_id": "FixtureDataset", **_PRODUCTS[2]},
    )
    operations.checkpoint.assert_called_once_with(
        {"dataset_id": "FixtureDataset", "next_offset": 3}
    )


def test_invalid_page_does_not_partially_write(serve_pages, operations):
    serve_pages({0: [_PRODUCTS[0], {"name": "No product ID"}]})

    with pytest.raises(ValueError, match="dataset offset 1"):
        connector.update(_CONFIGURATION, {})

    operations.upsert.assert_not_called()
    operations.checkpoint.assert_not_called()


def test_permanent_failure_is_not_retried(serve_pages, operations):
    offsets = serve_pages({0: 403})

    with pytest.raises(RuntimeError, match=r"offset 0 \(auth\)"):
        connector.update(_CONFIGURATION, {})

    assert offsets == [0]
    operations.checkpoint.assert_not_called()


@pytest.mark.parametrize(
    ("configuration", "state", "message"),
    [
        ({"apify_dataset_id": "FixtureDataset"}, {}, "apify_api_token"),
        ({"apify_dataset_id": "../FixtureDataset"}, {}, "apify_dataset_id"),
        (_CONFIGURATION, {"dataset_id": "OtherDataset", "next_offset": 2}, "Saved state"),
        (_CONFIGURATION, {"dataset_id": "FixtureDataset", "next_offset": True}, "Saved state"),
    ],
)
def test_rejects_invalid_configuration_before_http(
    serve_pages, operations, configuration, state, message
):
    offsets = serve_pages({})

    with pytest.raises(ValueError, match=message):
        connector.update(configuration, state)

    assert offsets == []
    operations.checkpoint.assert_not_called()
