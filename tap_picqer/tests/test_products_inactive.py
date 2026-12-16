"""Inactive-product backfills checkpoint only after complete record delivery."""

import json
from copy import deepcopy
from urllib.parse import parse_qs, urlparse

import pytest
import requests
from hotglue_singer_sdk.exceptions import FatalAPIError

from tap_picqer.tap import Tappicqer


def inactive_tap(state=None, workers=1):
    tap = Tappicqer(
        config={
            "api_key": "synthetic-test-key",
            "org": "example",
            "mt_workers": workers,
        }
    )
    if state is not None:
        tap.load_state(deepcopy(state))
    for stream in tap.streams.values():
        stream.mask[()] = stream.name == "products_inactive"
    tap.streams["products_inactive"].STATE_MSG_FREQUENCY = 1
    return tap


@pytest.fixture
def source(monkeypatch):
    data = {
        "records": [
            {
                "idproduct": product_id,
                "type": "normal",
                "active": False,
                "updated": "2024-01-01 00:00:00",
                "purchase_price": 0,
                "length_mm": 120,
                "suppliers": [
                    {"idsupplier": 10, "purchase_price": 0, "is_default": True}
                ],
                "analysis_pick_amount_per_day": 0.5,
                "productfields": [{"idproductfield": 20, "value": "synthetic"}],
            }
            for product_id in (1, 2)
        ],
        "requests": [],
        "failed_offsets": set(),
    }

    def send(session, request, **kwargs):
        parsed = urlparse(request.url)
        assert parsed.hostname == "example.picqer.com"
        assert parsed.path == "/api/v1/products"
        query = parse_qs(parsed.query)
        assert query["inactive"] == ["true"]
        assert "updated_after" not in query
        assert "sincedate" not in query
        offset = int(query.get("offset", ["0"])[0])
        data["requests"].append(offset)
        response = requests.Response()
        response.status_code = 403 if offset in data["failed_offsets"] else 200
        start = offset // 100
        end = start + 1
        page = data["records"][start:end]
        response._content = json.dumps(page).encode()
        response.request = request
        response.url = request.url
        return response

    monkeypatch.setattr(requests.Session, "send", send)
    return data


def messages(capsys):
    return [json.loads(line) for line in capsys.readouterr().out.splitlines()]


def records(output):
    return [message["record"] for message in output if message["type"] == "RECORD"]


def states(output):
    return [message["value"] for message in output if message["type"] == "STATE"]


@pytest.mark.parametrize("workers", [1, 3])
@pytest.mark.parametrize("empty", [False, True])
def test_backfill_ignores_old_updated_state_then_skips_completed_runs(
    source, capsys, workers, empty
):
    if empty:
        source["records"] = []
    unrelated = {
        "products": {
            "replication_key": "updated",
            "replication_key_value": "2099-01-01T00:00:00Z",
        },
        "receiver_products": {
            "replication_key": "received_at",
            "replication_key_value": "2026-01-01T00:00:00Z",
        },
    }
    initial = {
        "bookmarks": {
            **unrelated,
            "products_inactive": {
                "replication_key": "updated",
                "replication_key_value": "2099-01-01T00:00:00Z",
            },
        }
    }
    tap = inactive_tap(initial, workers)
    tap.sync_all()
    output = messages(capsys)
    emitted = records(output)
    assert [row["idproduct"] for row in emitted] == [
        row["idproduct"] for row in source["records"]
    ]
    for row, original in zip(emitted, source["records"]):
        assert row["active"] is False
        assert row["purchase_price"] == 0
        assert row["length_mm"] == 120
        assert json.loads(row["suppliers"]) == original["suppliers"]
        assert row["analysis_pick_amount_per_day"] == "0.5"
        assert row["productfields"] == original["productfields"]
    checkpoints = states(output)
    assert all(
        not checkpoint["bookmarks"]["products_inactive"].get("initial_sync_complete")
        for checkpoint in checkpoints[:-1]
    )
    completed = checkpoints[-1]
    assert completed["bookmarks"]["products_inactive"]["initial_sync_complete"] is True
    for name, bookmark in unrelated.items():
        assert completed["bookmarks"][name] == bookmark

    source["requests"].clear()
    inactive_tap(completed, workers).sync_all()
    assert records(messages(capsys)) == []
    assert source["requests"] == []

    reset = deepcopy(completed)
    reset["bookmarks"]["products_inactive"].pop("initial_sync_complete")
    inactive_tap(reset, workers).sync_all()
    assert [row["idproduct"] for row in records(messages(capsys))] == [
        row["idproduct"] for row in source["records"]
    ]
    assert 0 in source["requests"]


@pytest.mark.parametrize("workers", [1, 3])
def test_failed_page_restarts_backfill_without_a_completion_checkpoint(
    source, capsys, workers
):
    source["failed_offsets"].add(100)
    tap = inactive_tap(workers=workers)
    with pytest.raises(FatalAPIError):
        tap.sync_all()
    output = messages(capsys)
    assert [row["idproduct"] for row in records(output)] == [1]
    assert not tap.state["bookmarks"]["products_inactive"].get("initial_sync_complete")
    assert all(
        not state["bookmarks"]["products_inactive"].get("initial_sync_complete")
        for state in states(output)
    )

    source["failed_offsets"].clear()
    inactive_tap(states(output)[-1], workers).sync_all()
    retried = messages(capsys)
    assert [row["idproduct"] for row in records(retried)] == [1, 2]
    assert (
        states(retried)[-1]["bookmarks"]["products_inactive"]["initial_sync_complete"]
        is True
    )


def test_record_emission_failure_never_marks_backfill_complete(source, monkeypatch):
    source["records"] = source["records"][:1]
    tap = inactive_tap()

    def fail_write(record):
        raise RuntimeError("synthetic record emission failure")

    monkeypatch.setattr(
        tap.streams["products_inactive"], "_write_record_message", fail_write
    )
    with pytest.raises(RuntimeError, match="synthetic record emission failure"):
        tap.sync_all()
    assert not tap.state["bookmarks"]["products_inactive"].get("initial_sync_complete")


def test_saved_incremental_catalog_cannot_restore_updated_filter(source, capsys):
    original = inactive_tap()
    catalog = original.catalog.to_dict()
    for entry in catalog["streams"]:
        inactive = entry["stream"] == "products_inactive"
        if inactive:
            entry["replication_key"] = "updated"
            entry["replication_method"] = "INCREMENTAL"
        for metadata in entry["metadata"]:
            if metadata["breadcrumb"] == []:
                metadata["metadata"]["selected"] = inactive
                if inactive:
                    metadata["metadata"]["replication-key"] = "updated"
                    metadata["metadata"]["forced-replication-method"] = "INCREMENTAL"
    tap = Tappicqer(config=dict(original.config), catalog=catalog)
    tap.load_state(
        {
            "bookmarks": {
                "products_inactive": {
                    "replication_key": "updated",
                    "replication_key_value": "2099-01-01T00:00:00Z",
                }
            }
        }
    )
    tap.sync_all()
    output = messages(capsys)
    assert [row["idproduct"] for row in records(output)] == [1, 2]
    assert (
        states(output)[-1]["bookmarks"]["products_inactive"]["initial_sync_complete"]
        is True
    )
