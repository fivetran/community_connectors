"""Sync public retail catalog records from an existing Apify dataset."""

import json
import re
from pathlib import Path
from time import sleep

from fivetran_connector_sdk import Connector, Logging as log, Operations as op
from web_router import WebRouter
from web_router.exceptions import ProviderError
from web_router.vendors import MappingCredentials

_TABLE = "retail_products"
_PAGE_SIZE = 100
_MAX_ATTEMPTS = 3


def validate_configuration(configuration: dict) -> tuple[str, str]:
    """Return the immutable dataset ID and the explicitly supplied read token."""
    dataset_id = configuration.get("apify_dataset_id", "")
    if not isinstance(dataset_id, str) or not re.fullmatch(r"[A-Za-z0-9]+", dataset_id):
        raise ValueError("Set apify_dataset_id to the Apify dataset's immutable ID.")
    token = configuration.get("apify_api_token", "")
    if not isinstance(token, str) or not token.strip() or token.strip().startswith("<"):
        raise ValueError("Set apify_api_token to a token with read access to the dataset.")
    return dataset_id, token.strip()


def schema(configuration: dict) -> list[dict]:
    """Declare the destination table and its stable key.

    https://fivetran.com/docs/connector-sdk/technical-reference/connector-sdk-methods#schema
    """
    return [
        {
            "table": _TABLE,
            "primary_key": ["dataset_id", "product_id"],
            "columns": {
                "dataset_id": "STRING",
                "product_id": "STRING",
                "name": "STRING",
            },
        }
    ]


def _read_page(router: WebRouter, dataset_id: str, offset: int) -> list:
    """Read one JSON page and retry only transient read failures."""
    for attempt in range(_MAX_ATTEMPTS):
        try:
            response = router.call_data_api(
                "apify.datasets.items",
                {
                    "datasetId": dataset_id,
                    "format": "json",
                    "fields": "product_id,name",
                    "limit": _PAGE_SIZE,
                    "offset": offset,
                },
                allow_writes=False,
            )
            break
        except ProviderError as error:
            if not error.retryable or attempt + 1 == _MAX_ATTEMPTS:
                raise RuntimeError(
                    f"Apify dataset read failed at offset {offset} ({error.kind})."
                ) from None
            log.warning(f"Retrying Apify dataset read at offset {offset} ({error.kind}).")
            sleep(2**attempt)

    page = response.data
    if response.status_code != 200 or not isinstance(page, list) or len(page) > _PAGE_SIZE:
        raise ValueError(f"Apify returned an invalid dataset page at offset {offset}.")
    return page


def _product(item: object, dataset_id: str, offset: int) -> dict:
    """Validate fields without putting upstream values in logs or state."""
    if isinstance(item, dict):
        product_id, name = item.get("product_id"), item.get("name")
        if isinstance(product_id, str) and product_id.strip() and isinstance(name, str):
            return {"dataset_id": dataset_id, "product_id": product_id, "name": name}
    raise ValueError(f"Expected a product_id and name at dataset offset {offset}.")


def update(configuration: dict, state: dict) -> None:
    """Resume at the first unsynced item and checkpoint each completed page.

    https://fivetran.com/docs/connector-sdk/technical-reference/connector-sdk-methods#update
    """
    log.warning("Example: SaaS & APIs : Apify Retail Catalog")
    dataset_id, token = validate_configuration(configuration)
    offset = state.get("next_offset") if state else 0
    if state and (state.get("dataset_id") != dataset_id or type(offset) is not int or offset < 0):
        raise ValueError("Saved state does not match this dataset or contains an invalid offset.")

    credentials = MappingCredentials({"apify": {"api_token": token}})
    with WebRouter(use_environment=False, data_api_credentials=credentials) as router:
        while page := _read_page(router, dataset_id, offset):
            # Validate the whole page before writing it. If an upsert fails, its
            # stable key lets Fivetran safely replay the page from the prior offset.
            products = [
                _product(item, dataset_id, offset + index) for index, item in enumerate(page)
            ]
            for product in products:
                # Insert or update this product using its stable source key.
                op.upsert(table=_TABLE, data=product)
            offset += len(page)
            # Save the offset only after every upsert on the page completes.
            op.checkpoint({"dataset_id": dataset_id, "next_offset": offset})

    log.info("Apify retail catalog sync complete.")


connector = Connector(update=update, schema=schema)


# Run the example directly for local debugging.
if __name__ == "__main__":
    configuration = json.loads(Path("configuration.json").read_text(encoding="utf-8"))
    connector.debug(configuration=configuration)
