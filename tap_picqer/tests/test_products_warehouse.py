"""Exercise independent warehouse scans without source or Firestore access."""

import copy
import json
import threading
from collections import Counter
from email.utils import formatdate
from urllib.parse import parse_qs, urlparse

import pytest
import requests
import singer
from hotglue_singer_sdk.exceptions import FatalAPIError, RetriableAPIError
from hotglue_singer_sdk.tap_base import InvalidCredentialsError
from jsonschema import validate

import tap_picqer.streams as streams
from tap_picqer.tap import Tappicqer


@pytest.fixture
def warm_state():
    """Keep existing product, receiver and child checkpoints in every test."""
    return {
        "bookmarks": {
            "products": {
                "replication_key": "updated",
                "replication_key_value": "2099-01-01T00:00:00Z",
            },
            "receiver_products": {
                "replication_key": "received_at",
                "replication_key_value": "2099-01-01T00:00:00Z",
            },
            "warehouse_products": {"partitions": [{"context": {"idproduct": 99}}]},
            "products_warehouse": {
                "replication_key": "updated",
                "replication_key_value": "2099-01-01T00:00:00Z",
            },
        },
        "force_full_sync": [],
    }


@pytest.fixture
def make_tap(monkeypatch, warm_state):
    """Use real runtime selection but forbid Firestore authentication."""
    monkeypatch.setattr(
        "tap_firestore.extension.FirestoreExtension.initialize", lambda self: self
    )

    def no_firestore(self, streams):
        raise AssertionError("Independent scan must not initialize Firestore")

    monkeypatch.setattr(
        "tap_firestore.extension.FirestoreExtension."
        "_initialize_selected_firestore_streams",
        no_firestore,
    )

    def make(state=None, selected=("products_warehouse",), workers=1, catalog=None):
        tap = Tappicqer(
            config={
                "api_key": "synthetic",
                "org": "example",
                "mt_workers": workers,
                "firestore_extension": {
                    "enabled": True,
                    "tenant_uuid": "synthetic-tenant",
                    "collection_name": "picqer_changes",
                    "tap_streams": {"products": "products"},
                },
            },
            catalog=catalog,
        )
        if selected is not None:
            selected_catalog = tap.catalog_dict
            for entry in selected_catalog["streams"]:
                for metadata in entry["metadata"]:
                    if not metadata["breadcrumb"]:
                        metadata["metadata"]["selected"] = entry["stream"] in selected
            tap = Tappicqer(config=dict(tap.config), catalog=selected_catalog)
        tap.load_state(copy.deepcopy(warm_state if state is None else state))
        return tap

    return make


@pytest.fixture
def install_api(monkeypatch):
    """Mock the HTTP transport, keeping real request and pagination behavior."""

    def install(pages=None, settings=None, failures=None):
        pages, settings, failures = pages or {}, settings or {}, failures or {}
        calls = []

        def send(session, request, **kwargs):
            parsed = urlparse(request.url)
            query = parse_qs(parsed.query)
            assert request.method == "GET"
            assert parsed.hostname == "example.picqer.com"
            assert kwargs.get("timeout") is not None
            assert not {"updated_after", "sincedate"} & query.keys()
            offset = int(query.get("offset", ["0"])[0])
            inactive = query.get("inactive") == ["true"]
            call = (parsed.path, offset, inactive)
            calls.append(call)
            status = failures.get(call, 200)
            if status != 200:
                data = {"error": "synthetic failure"}
            elif parsed.path == "/api/v1/products":
                data = pages.get((inactive, offset), [])
            elif parsed.path == "/api/v1/suppliers":
                data = []
            else:
                parts = parsed.path.split("/")
                assert parts[:4] == ["", "api", "v1", "products"]
                assert parts[5:] == ["warehouses"]
                assert query == {}
                data = settings.get(int(parts[4]), [])
            response = requests.Response()
            response.status_code = status
            response._content = json.dumps(data).encode()
            response.request = request
            response.url = request.url
            return response

        monkeypatch.setattr(requests.Session, "send", send)
        return calls

    return install


def settings_row(product_id, warehouse_id=11):
    """Return synthetic settings that distinguish zero from missing values."""
    return {
        "idproduct": product_id,
        "idwarehouse": warehouse_id,
        "stock_level_order": 0,
        "stock_level_desired": None,
        "stock_level_maximum": 20,
        "picking_stock_replenish_trigger": None,
        "picking_stock_replenish_to": 0,
        "stock_location": None,
    }


def assert_old_state_unchanged(tap, initial):
    """Check meaningful pre-existing bookmarks, including receiver checkpoints."""
    for name in ("products", "receiver_products", "warehouse_products"):
        assert tap.state["bookmarks"][name] == initial["bookmarks"][name]
    assert tap.state["force_full_sync"] == initial["force_full_sync"]


def test_catalog_discloses_opt_in_full_table_scan(make_tap):
    """Advertise an independent schema and composite identity to consumers."""
    tap = make_tap(selected=None)
    stream = tap.streams["products_warehouse"]
    catalog = next(s for s in tap.catalog_dict["streams"] if s["stream"] == stream.name)
    assert not stream.selected
    root = next(m["metadata"] for m in catalog["metadata"] if not m["breadcrumb"])
    assert root["selected"] is False
    assert stream.parent_stream_type is None
    assert catalog["replication_method"] == "FULL_TABLE"
    assert catalog["key_properties"] == ["idproduct", "idwarehouse"]
    assert set(catalog["schema"]["required"]) == {"idproduct", "idwarehouse"}
    validate(settings_row(1), catalog["schema"])


def test_explicit_catalog_selects_only_warehouse_settings(
    make_tap, install_api, warm_state, capsys
):
    """Honor consumer selection after discovering the opt-in stream."""
    catalog = make_tap(selected=None).catalog_dict
    for entry in catalog["streams"]:
        for metadata in entry["metadata"]:
            if not metadata["breadcrumb"]:
                metadata["metadata"]["selected"] = (
                    entry["stream"] == "products_warehouse"
                )
    calls = install_api(
        pages={(False, 0): [{"idproduct": 7}]}, settings={7: [settings_row(7)]}
    )
    tap = make_tap(selected=None, catalog=catalog)
    assert tap.streams["products_warehouse"].selected
    tap.sync_all()
    messages = [json.loads(line) for line in capsys.readouterr().out.splitlines()]
    assert [m["record"] for m in messages if m["type"] == "RECORD"] == [settings_row(7)]
    assert ("/api/v1/products/7/warehouses", 0, False) in calls
    assert_old_state_unchanged(tap, warm_state)


@pytest.mark.parametrize("workers", [1, 3])
def test_complete_scan_repeats_without_touching_old_state(
    make_tap, install_api, warm_state, capsys, workers
):
    """Read all pages and inactive products even with warm future checkpoints."""
    product_ids = list(range(1, 102)) + [202]
    pages = {
        (False, 0): [{"idproduct": n} for n in range(1, 101)],
        (False, 100): [{"idproduct": 101}],
        (True, 0): [{"idproduct": 202}],
    }
    settings = {n: [settings_row(n)] for n in product_ids}
    settings[1].append(settings_row(1, 22))
    settings[100] = []
    expected = {
        (r["idproduct"], r["idwarehouse"]): r
        for rows in settings.values()
        for r in rows
    }
    state = warm_state
    for _ in range(2):
        calls = install_api(pages, settings)
        tap = make_tap(state=state, workers=workers)
        tap.sync_all()
        messages = [json.loads(line) for line in capsys.readouterr().out.splitlines()]
        records = [m for m in messages if m["type"] == "RECORD"]
        assert {m["stream"] for m in records} == {"products_warehouse"}
        actual = {
            (m["record"]["idproduct"], m["record"]["idwarehouse"]): m["record"]
            for m in records
        }
        assert actual == expected
        assert len(records) == len(expected)
        schema = next(
            m["schema"]
            for m in messages
            if m["type"] == "SCHEMA" and m["stream"] == "products_warehouse"
        )
        for record in records:
            validate(record["record"], schema)
        assert {
            ("/api/v1/products", 0, False),
            ("/api/v1/products", 100, False),
            ("/api/v1/products", 200, False),
            ("/api/v1/products", 0, True),
            ("/api/v1/products", 100, True),
        } <= set(calls)
        assert Counter(
            path for path, _, _ in calls if path.endswith("/warehouses")
        ) == Counter(f"/api/v1/products/{n}/warehouses" for n in product_ids)
        assert_old_state_unchanged(tap, warm_state)
        for message in messages:
            if message["type"] == "STATE":
                for name in ("products", "receiver_products", "warehouse_products"):
                    bookmark = message["value"].get("bookmarks", {}).get(name)
                    if bookmark is not None:
                        assert bookmark == warm_state["bookmarks"][name]
        state = copy.deepcopy(tap.state)


def test_empty_catalog_terminates_without_warehouse_calls(
    make_tap, install_api, warm_state, capsys
):
    """An empty active and inactive catalogue is not an endless pagination loop."""
    calls = install_api()
    tap = make_tap()
    tap.sync_all()
    messages = [json.loads(line) for line in capsys.readouterr().out.splitlines()]
    assert not [m for m in messages if m["type"] == "RECORD"]
    assert calls == [("/api/v1/products", 0, False), ("/api/v1/products", 0, True)]
    assert_old_state_unchanged(tap, warm_state)


@pytest.mark.parametrize("legacy_catalog", [False, True])
def test_ordinary_selected_stream_does_not_run_new_scan(
    make_tap, install_api, legacy_catalog
):
    """Keep the new scan off in ordinary imports, including pre-existing catalogs."""
    calls = install_api()
    tap = make_tap(selected=None)
    for name, stream in tap.streams.items():
        if name != "products_warehouse":
            stream.mask[()] = name == "suppliers"
    if legacy_catalog:
        catalog = tap.catalog_dict
        catalog["streams"] = [
            s for s in catalog["streams"] if s["stream"] != "products_warehouse"
        ]
        for entry in catalog["streams"]:
            for metadata in entry["metadata"]:
                if not metadata["breadcrumb"]:
                    metadata["metadata"]["selected"] = entry["stream"] == "suppliers"
        tap = make_tap(selected=None, catalog=catalog)
    assert not tap.streams["products_warehouse"].selected
    tap.sync_all()
    assert calls == [("/api/v1/suppliers", 0, False)]


@pytest.mark.parametrize("workers", [1, 3])
@pytest.mark.parametrize("stage", ["catalogue", "settings"])
@pytest.mark.parametrize(
    "status,error",
    [(400, FatalAPIError), (401, InvalidCredentialsError), (403, FatalAPIError)],
)
def test_permanent_errors_fail_without_retries_or_receiver_changes(
    make_tap, install_api, warm_state, stage, status, error, workers
):
    """Propagate denied reads instead of pretending the catalogue was empty."""
    path = (
        "/api/v1/products" if stage == "catalogue" else "/api/v1/products/1/warehouses"
    )
    calls = install_api(
        {(False, 0): [{"idproduct": 1}]}, failures={(path, 0, False): status}
    )
    tap = make_tap(workers=workers)
    with pytest.raises(error):
        tap.sync_all()
    assert calls.count((path, 0, False)) == 1
    assert_old_state_unchanged(tap, warm_state)


def test_failed_continuation_restarts_from_first_page(
    make_tap, install_api, warm_state, capsys
):
    """A partial failure cannot advance a cursor that skips previously read rows."""
    pages = {(False, 0): [{"idproduct": 1}], (False, 100): [{"idproduct": 2}]}
    settings = {n: [settings_row(n)] for n in (1, 2)}
    install_api(pages, settings, failures={("/api/v1/products", 100, False): 403})
    tap = make_tap()
    with pytest.raises(FatalAPIError):
        tap.sync_all()
    assert_old_state_unchanged(tap, warm_state)
    state = copy.deepcopy(tap.state)
    capsys.readouterr()
    calls = install_api(pages, settings)
    retry = make_tap(state=state)
    retry.sync_all()
    messages = [json.loads(line) for line in capsys.readouterr().out.splitlines()]
    assert calls[0] == ("/api/v1/products", 0, False)
    assert [m["record"]["idproduct"] for m in messages if m["type"] == "RECORD"] == [
        1,
        2,
    ]
    assert_old_state_unchanged(retry, warm_state)


@pytest.mark.parametrize(
    "invalid", [{"idproduct": 99, "idwarehouse": 11}, {"idproduct": 1}]
)
def test_invalid_warehouse_identity_fails_closed(
    make_tap, install_api, warm_state, invalid
):
    """Do not emit another product's settings or an unidentified warehouse row."""
    install_api({(False, 0): [{"idproduct": 1}]}, {1: [invalid]})
    tap = make_tap()
    with pytest.raises(ValueError, match="Invalid product/warehouse identity"):
        tap.sync_all()
    assert_old_state_unchanged(tap, warm_state)


@pytest.fixture
def immediate_backoff(monkeypatch):
    """Keep retry tests bounded without sleeping through the SDK backoff."""
    monkeypatch.setattr(
        streams.picqerStream, "backoff_wait_generator", lambda self: iter([0] * 5)
    )
    monkeypatch.setattr(
        streams.picqerStream, "backoff_handler", lambda self, details: None
    )


@pytest.fixture
def cooldown_clock(monkeypatch):
    """Advance shared cooldown time deterministically without sleeping."""
    lock = threading.Lock()
    now = 0.0
    waits = []

    def clock():
        with lock:
            return now

    class ClockEvent(threading.Event):
        def wait(self, timeout=None):
            nonlocal now
            if not self.is_set():
                with lock:
                    waits.append(timeout)
                    now += timeout
            return self.is_set()

    monkeypatch.setattr(streams, "Event", ClockEvent)
    monkeypatch.setattr(streams, "monotonic", clock)
    monkeypatch.setattr(streams, "time", lambda: 1700000000)
    monkeypatch.setattr(streams, "uniform", lambda low, high: 0)
    return clock, waits


@pytest.mark.parametrize("workers", [1, 3, 15])
def test_warehouse_requests_overlap_with_bounded_ordered_output(
    make_tap, install_api, warm_state, monkeypatch, capsys, workers
):
    """Bound all HTTP work while warehouse reads overlap and output stays ordered."""
    effective = min(workers, 10)
    product_ids = list(range(1, 33))
    install_api(
        {(False, 0): [{"idproduct": n} for n in product_ids]},
        {n: [settings_row(n)] for n in product_ids},
    )
    send_request = requests.Session.send
    parse_response = streams.ProductsWarehouseStream.parse_response
    write_message = singer.write_message
    first_wave = threading.Barrier(effective)
    later_completed = threading.Event()
    lock = threading.Lock()
    main_thread = threading.get_ident()
    active_sessions = set()
    warehouse_sent = []
    completed = []
    active = peak = parsed = 0

    def send(session, request, **kwargs):
        nonlocal active, peak
        path = urlparse(request.url).path
        product_id = int(path.split("/")[4]) if path.endswith("/warehouses") else None
        with lock:
            assert id(session) not in active_sessions
            active_sessions.add(id(session))
            active += 1
            peak = max(peak, active)
            if product_id is not None:
                warehouse_sent.append(product_id)
        try:
            if product_id is not None and product_id <= effective:
                first_wave.wait(timeout=5)
                if product_id == 1 and effective > 1:
                    assert later_completed.wait(timeout=5)
            result = send_request(session, request, **kwargs)
            if product_id is not None:
                with lock:
                    completed.append(product_id)
                if product_id != 1:
                    later_completed.set()
            return result
        finally:
            with lock:
                active -= 1
                active_sessions.remove(id(session))

    def parse(self, response):
        nonlocal parsed
        assert threading.get_ident() == main_thread
        with lock:
            assert len(warehouse_sent) - parsed <= effective
            parsed += 1
        yield from parse_response(self, response)

    def write(message):
        assert threading.get_ident() == main_thread
        write_message(message)

    monkeypatch.setattr(requests.Session, "send", send)
    monkeypatch.setattr(streams.ProductsWarehouseStream, "parse_response", parse)
    monkeypatch.setattr(singer, "write_message", write)
    tap = make_tap(workers=workers)
    tap.sync_all()
    messages = [json.loads(line) for line in capsys.readouterr().out.splitlines()]
    assert [
        m["record"]["idproduct"] for m in messages if m["type"] == "RECORD"
    ] == product_ids
    assert Counter(warehouse_sent) == Counter(product_ids)
    assert peak == effective
    assert active == 0
    assert effective == 1 or completed[0] != 1
    assert_old_state_unchanged(tap, warm_state)


@pytest.mark.parametrize("failure", [401, 403, 500, 429, "timeout", "invalid_json"])
def test_failed_warehouse_does_not_emit_later_products(
    make_tap, install_api, warm_state, monkeypatch, capsys, immediate_backoff, failure
):
    """Fail closed, bound retries and close sessions after a concurrent read fails."""
    product_ids = [1, 2, 3, 4]
    install_api(
        {(False, 0): [{"idproduct": n} for n in product_ids]},
        {n: [settings_row(n)] for n in product_ids},
    )
    send_request = requests.Session.send
    close_session = requests.Session.close
    attempts = Counter()
    used_sessions, closed_sessions = set(), set()
    lock = threading.Lock()

    def send(session, request, **kwargs):
        path = urlparse(request.url).path
        with lock:
            used_sessions.add(id(session))
            attempts[path] += 1
        if path == "/api/v1/products/2/warehouses" and failure == "timeout":
            raise requests.exceptions.ReadTimeout("synthetic timeout")
        result = send_request(session, request, **kwargs)
        if path == "/api/v1/products/2/warehouses":
            if failure == "invalid_json":
                result._content = b"not JSON"
            else:
                result.status_code = failure
                result.headers["Retry-After"] = "0"
        return result

    def close(session):
        with lock:
            closed_sessions.add(id(session))
        close_session(session)

    monkeypatch.setattr(requests.Session, "send", send)
    monkeypatch.setattr(requests.Session, "close", close)
    tap = make_tap(workers=2)
    error = {
        401: InvalidCredentialsError,
        500: RetriableAPIError,
        429: RetriableAPIError,
        "timeout": requests.exceptions.ReadTimeout,
    }.get(failure, FatalAPIError)
    with pytest.raises(error):
        tap.sync_all()
    messages = [json.loads(line) for line in capsys.readouterr().out.splitlines()]
    assert [m["record"]["idproduct"] for m in messages if m["type"] == "RECORD"] == [1]
    assert attempts["/api/v1/products/2/warehouses"] == (
        5 if failure in (500, 429, "timeout") else 1
    )
    assert used_sessions <= closed_sessions
    assert_old_state_unchanged(tap, warm_state)


@pytest.mark.parametrize("failure", [500, 429, "timeout"])
def test_transient_warehouse_failure_retries_without_duplicate_rows(
    make_tap, install_api, warm_state, monkeypatch, capsys, immediate_backoff, failure
):
    """Retry the same product and emit each warehouse relationship exactly once."""
    product_ids = [1, 2, 3]
    install_api(
        {(False, 0): [{"idproduct": n} for n in product_ids]},
        {n: [settings_row(n)] for n in product_ids},
    )
    send_request = requests.Session.send
    attempts = Counter()

    def send(session, request, **kwargs):
        path = urlparse(request.url).path
        attempts[path] += 1
        first_failure = path == "/api/v1/products/2/warehouses" and attempts[path] == 1
        if first_failure and failure == "timeout":
            raise requests.exceptions.ReadTimeout("synthetic timeout")
        result = send_request(session, request, **kwargs)
        if first_failure:
            result.status_code = failure
            result.headers["Retry-After"] = "0"
        return result

    monkeypatch.setattr(requests.Session, "send", send)
    tap = make_tap(workers=3)
    tap.sync_all()
    messages = [json.loads(line) for line in capsys.readouterr().out.splitlines()]
    assert [m["record"] for m in messages if m["type"] == "RECORD"] == [
        settings_row(n) for n in product_ids
    ]
    assert attempts["/api/v1/products/2/warehouses"] == 2
    assert_old_state_unchanged(tap, warm_state)


@pytest.mark.parametrize(
    "retry_after,delay",
    [
        ("10", 10),
        (formatdate(1700000010, usegmt=True), 10),
        (None, 2),
        ("invalid", 2),
        ("10000", 60),
    ],
)
def test_warehouse_429_cooldown_also_pauses_catalog_requests(
    make_tap,
    install_api,
    warm_state,
    monkeypatch,
    capsys,
    immediate_backoff,
    cooldown_clock,
    retry_after,
    delay,
):
    """Share warehouse rate limits with both warehouse and catalogue retries."""
    product_ids = [1, 2, 3, 4]
    install_api(
        {(False, 0): [{"idproduct": n} for n in product_ids]},
        {n: [settings_row(n)] for n in product_ids},
    )
    send_request = requests.Session.send
    validate_response = streams.picqerStream.validate_response
    catalogue_started = threading.Event()
    rate_limit_published = threading.Event()
    catalogue_retried = threading.Event()
    worker = threading.local()
    lock = threading.Lock()
    clock, waits = cooldown_clock
    attempts, sent = Counter(), []

    def validate(self, result):
        if result.status_code == 429:
            rate_limit_published.set()
        validate_response(self, result)

    def backoff(self, details):
        if getattr(worker, "kind", None) == "warehouse":
            assert catalogue_retried.wait(timeout=5)

    def send(session, request, **kwargs):
        parsed = urlparse(request.url)
        key = (parsed.path, parsed.query)
        with lock:
            attempts[key] += 1
            attempt = attempts[key]
            sent.append((key, attempt, clock(), rate_limit_published.is_set()))
        worker.kind = None
        if key == ("/api/v1/products", "offset=100") and attempt == 1:
            worker.kind = "catalogue"
            catalogue_started.set()
            assert rate_limit_published.wait(timeout=5)
            result = send_request(session, request, **kwargs)
            result.status_code = 500
            return result
        if key == ("/api/v1/products/1/warehouses", "") and attempt == 1:
            worker.kind = "warehouse"
            assert catalogue_started.wait(timeout=5)
            result = send_request(session, request, **kwargs)
            result.status_code = 429
            if retry_after is not None:
                result.headers["Retry-After"] = retry_after
            return result
        if key == ("/api/v1/products", "offset=100") and attempt == 2:
            catalogue_retried.set()
        return send_request(session, request, **kwargs)

    monkeypatch.setattr(streams.picqerStream, "validate_response", validate)
    monkeypatch.setattr(streams.picqerStream, "backoff_handler", backoff)
    monkeypatch.setattr(requests.Session, "send", send)
    tap = make_tap(workers=2)
    tap.sync_all()
    messages = [json.loads(line) for line in capsys.readouterr().out.splitlines()]
    assert [m["record"] for m in messages if m["type"] == "RECORD"] == [
        settings_row(n) for n in product_ids
    ]
    assert attempts[("/api/v1/products/1/warehouses", "")] == 2
    assert attempts[("/api/v1/products", "offset=100")] == 2
    assert delay in waits
    assert all(start >= delay for _, _, start, published in sent if published)
    assert_old_state_unchanged(tap, warm_state)
