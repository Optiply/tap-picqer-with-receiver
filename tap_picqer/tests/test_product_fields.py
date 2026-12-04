"""Cover product measurements and purchase prices in API and receiver records."""

import json
from types import SimpleNamespace
from unittest.mock import Mock
from urllib.parse import parse_qs, urlparse

import pytest
import requests
from jsonschema import validate

from tap_picqer.tap import Tappicqer


@pytest.fixture
def product_record():
    """Return a synthetic product with supplier-specific purchase prices."""
    return {
        "idproduct": 1,
        "type": "normal",
        "updated": "2025-01-01 00:00:00",
        "purchase_price": 12.5,
        "length_mm": 125,
        "width_mm": 120,
        "height_mm": 60,
        "suppliers": [
            {"idsupplier": 101, "purchase_price": 8.2, "is_default": False},
            {"idsupplier": 202, "purchase_price": 0, "is_default": True},
            {"idsupplier": 303, "purchase_price": None, "is_default": False},
        ],
    }


def _assert_product_fields(record, schema, expected):
    fields = ("purchase_price", "length_mm", "width_mm", "height_mm")
    assert set(fields) <= schema["properties"].keys()
    assert {field: record[field] for field in fields} == {
        field: expected[field] for field in fields
    }
    assert json.loads(record["suppliers"]) == expected["suppliers"]
    validate(instance=record, schema=schema)


@pytest.mark.parametrize("stream_name", ["products", "products_inactive"])
@pytest.mark.parametrize("purchase_price", [12.5, 0, None])
@pytest.mark.parametrize("dimensions", [(125, 120, 60), (0, 0, 0), (None, None, None)])
def test_product_records_include_measurements_and_purchase_prices(
    monkeypatch, capsys, product_record, stream_name, purchase_price, dimensions
):
    """Declare fields in Singer schemas and preserve their emitted values."""
    product_record["purchase_price"] = purchase_price
    for field, value in zip(("length_mm", "width_mm", "height_mm"), dimensions):
        product_record[field] = value

    def send(session, request, **kwargs):
        parsed = urlparse(request.url)
        assert request.method == "GET"
        assert parsed.hostname == "example.picqer.com"
        assert parsed.path == "/api/v1/products"
        data = [] if "offset" in parse_qs(parsed.query) else [product_record]
        response = requests.Response()
        response.status_code = 200
        response._content = json.dumps(data).encode()
        response.request = request
        response.url = request.url
        return response

    monkeypatch.setattr(requests.Session, "send", send)
    tap = Tappicqer(config={"api_key": "synthetic", "org": "example", "mt_workers": 1})
    for stream in tap.streams.values():
        stream.mask[()] = stream.name == stream_name
    tap.sync_all()

    messages = [json.loads(line) for line in capsys.readouterr().out.splitlines()]
    schema = next(
        message["schema"]
        for message in messages
        if message["type"] == "SCHEMA" and message["stream"] == stream_name
    )
    records = [
        message["record"]
        for message in messages
        if message["type"] == "RECORD" and message["stream"] == stream_name
    ]
    assert [record["idproduct"] for record in records] == [1]
    _assert_product_fields(records[0], schema, product_record)


@pytest.mark.parametrize("stream_name", ["products", "products_inactive"])
@pytest.mark.parametrize("purchase_price", [12.5, 0, None])
def test_receivers_inherit_and_preserve_product_fields(
    monkeypatch, product_record, stream_name, purchase_price
):
    """Keep inherited fields typed and supplier details intact in receivers."""
    product_record["purchase_price"] = purchase_price
    document = SimpleNamespace(
        id="synthetic-change",
        to_dict=lambda: {
            "entity_type": "products",
            "received_at": "2025-01-01T00:00:00Z",
            "action": "changed",
            "payload": {"data": product_record},
        },
    )
    query = Mock()
    query.where.return_value = query
    query.order_by.return_value = query
    query.limit.return_value = query
    query.stream.return_value = [document]
    db = Mock()
    db.collection.return_value = query

    def initialize(self, **kwargs):
        self.db = db
        return self

    monkeypatch.setattr(
        "tap_firestore.extension.FirestoreExtension.initialize", initialize
    )
    tap = Tappicqer(
        config={
            "api_key": "synthetic",
            "org": "example",
            "firestore_extension": {
                "enabled": True,
                "tenant_uuid": "synthetic-tenant",
                "collection_name": "picqer_changes",
                "tap_streams": {stream_name: "products"},
            },
        }
    )
    receiver = tap.streams[f"receiver_{stream_name}"]
    records = list(receiver.get_records(None))
    assert [record["idproduct"] for record in records] == [1]
    _assert_product_fields(records[0], receiver.schema, product_record)
    assert records[0]["extra_fields"] is None


@pytest.mark.parametrize("stream_name", ["products", "products_inactive"])
@pytest.mark.parametrize("value", [{}, [], None])
def test_optional_product_unions_remain_nullable_arrays_or_objects(
    product_record, stream_name, value
):
    """Keep the existing union fields valid with the SDK's null wrapping."""
    product_record.update(tags=value, productfields=value)
    tap = Tappicqer(config={"api_key": "synthetic", "org": "example"})
    stream = tap.streams[stream_name]
    processed = stream.post_process(product_record, None)
    assert processed["tags"] == value
    assert processed["productfields"] == value
    validate(instance=processed, schema=stream.schema)
