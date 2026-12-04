"""Stream type classes for tap-picqer."""

import json
from collections import deque
from concurrent.futures import CancelledError, ThreadPoolExecutor
from contextlib import ExitStack
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from random import uniform
from threading import BoundedSemaphore, Event, Lock
from time import monotonic, time
from typing import Any, Iterable, Optional

from hotglue_singer_sdk import typing as th  # JSON Schema typing helpers
from hotglue_singer_sdk.helpers._singer import MetadataMapping
import requests

from tap_picqer.client import picqerStream


def _stringify_field_value(value):
    """Return a JSON-safe string value for schema fields declared as strings."""
    if value is None or value == "":
        return None
    if isinstance(value, (dict, list)):
        return json.dumps(value)
    return str(value)


def _stringify_fields(row: dict, field_names) -> dict:
    """Convert selected record fields to strings, preserving null empties."""
    for field_name in field_names:
        if field_name in row:
            row[field_name] = _stringify_field_value(row[field_name])
    return row


def _make_request_worker(workers):
    """Share the HTTP concurrency budget and 429 cooldown across request pools."""
    slots = BoundedSemaphore(workers)
    cooldown_lock = Lock()
    resume_at = 0.0

    def fetch_response(stream, session, prepared_request, context, stopped):
        attempts = 0

        def request():
            nonlocal attempts, resume_at
            with slots:
                while not stopped.is_set():
                    with cooldown_lock:
                        delay = resume_at - monotonic()
                    if delay <= 0:
                        break
                    stopped.wait(delay)
                if stopped.is_set():
                    raise CancelledError()

                attempts += 1
                response = session.send(prepared_request, timeout=(10, stream.timeout))
                if stream._LOG_REQUEST_METRICS:
                    stream._write_request_duration_log(
                        endpoint=stream.path,
                        response=response,
                        context=context,
                        extra_tags=(
                            {"url": prepared_request.path_url}
                            if stream._LOG_REQUEST_METRIC_URLS
                            else None
                        ),
                    )
                if response.status_code == 429:
                    delay = 2**attempts + uniform(0, 1)
                    retry_after = response.headers.get("Retry-After")
                    if retry_after:
                        try:
                            delay = float(retry_after)
                        except ValueError:
                            try:
                                delay = (
                                    parsedate_to_datetime(retry_after).timestamp()
                                    - time()
                                )
                            except (TypeError, ValueError, OverflowError):
                                pass
                    delay = max(0, min(60, delay))
                    with cooldown_lock:
                        resume_at = max(resume_at, monotonic() + delay)
                    stream.logger.warning(
                        "Picqer rate limited; pausing requests for %.2f seconds.",
                        delay,
                    )
                stream.validate_response(response)
                return response

        return stream.request_decorator(request)()

    return fetch_response


class ProductsStream(picqerStream):
    """Define custom stream."""
    name = "products"
    path = "/products"
    pagination = True
    primary_keys = ["idproduct"]

    schema = th.PropertiesList(
        th.Property("idproduct", th.IntegerType),
        th.Property("idvatgroup", th.IntegerType),
        th.Property("name", th.StringType),
        th.Property("price", th.NumberType),
        th.Property("fixedstockprice", th.NumberType),
        th.Property("purchase_price", th.NumberType),
        th.Property("idsupplier", th.IntegerType),
        th.Property("suppliers", th.StringType),
        th.Property("productcode", th.StringType),
        th.Property("productcode_supplier", th.StringType),
        th.Property("deliverytime", th.IntegerType),
        th.Property("description", th.StringType),
        th.Property("barcode", th.StringType),
        th.Property("type", th.StringType),
        th.Property("stock", th.ArrayType(
            th.ObjectType(
                th.Property("idwarehouse", th.IntegerType),
                th.Property("idproduct", th.IntegerType),
                th.Property("stock", th.IntegerType),
                th.Property("reserved", th.IntegerType),
                th.Property("reservedbackorders", th.IntegerType),
                th.Property("reservedpicklists", th.IntegerType),
                th.Property("reservedallocations", th.IntegerType),
                th.Property("freestock", th.IntegerType)
            )
        )),
        th.Property("unlimitedstock", th.BooleanType),
        th.Property("weight", th.IntegerType),
        th.Property("length", th.IntegerType),
        th.Property("width", th.IntegerType),
        th.Property("height", th.IntegerType),
        th.Property("length_mm", th.IntegerType),
        th.Property("width_mm", th.IntegerType),
        th.Property("height_mm", th.IntegerType),
        th.Property("minimum_purchase_quantity", th.IntegerType),
        th.Property("purchase_in_quantities_of", th.IntegerType),
        th.Property("hs_code", th.StringType),
        th.Property("country_of_origin", th.StringType),
        th.Property("mid_code", th.StringType),
        th.Property("active", th.BooleanType),
        th.Property("track_lot_numbers", th.BooleanType),
        th.Property("track_expiration_dates", th.BooleanType),
        th.Property("idfulfilment_customer", th.IntegerType),
        th.Property("comment_count", th.IntegerType),
        th.Property("analysis_abc_classification", th.StringType),
        th.Property("analysis_pick_amount_per_day", th.StringType),
        th.Property(
            "pricelists",
            th.ArrayType(
                th.ObjectType(
                    th.Property("idpricelist", th.IntegerType),
                    th.Property("price", th.NumberType),
                )
            ),
        ),
        th.Property("created", th.DateTimeType),
        th.Property("updated", th.DateTimeType),
        th.Property("assembled", th.BooleanType),
        th.Property("show_on_portal", th.BooleanType),
        th.Property("tags", th.CustomType({"type": ["array", "object"]})),
        th.Property("images", th.ArrayType(th.StringType)),
        th.Property(
            "productfields", th.CustomType({"type": ["array", "object"]})
        ),
        th.Property("entity_type", th.StringType),
        th.Property("received_at", th.DateTimeType),
        th.Property("action", th.StringType),
    ).to_dict()

    def request_records(self, context: Optional[dict], *, request_worker=None):
        """Prefetch API pages; parsing, child sync, and state stay on the caller."""
        workers = min(self.config.get("mt_workers", 1), 10)
        if workers == 1 and request_worker is None:
            yield from super().request_records(context)
            return

        stopped = Event()
        fetch_page = request_worker or _make_request_worker(workers)

        with ExitStack() as stack, ThreadPoolExecutor(max_workers=workers) as pool:
            sessions = [
                stack.enter_context(requests.Session()) for _ in range(workers)
            ]
            pending = deque()
            next_offset = 0

            def submit(session):
                nonlocal next_offset
                prepared = self.prepare_request(context, next_offset or None)
                pending.append(
                    (
                        next_offset,
                        session,
                        pool.submit(
                            fetch_page, self, session, prepared, context, stopped
                        ),
                    )
                )
                next_offset += 100

            try:
                for session in sessions:
                    submit(session)
                while pending:
                    offset, session, future = pending.popleft()
                    response = future.result()
                    yield from self.parse_response(response)
                    if not self.get_next_page_token(response, offset or None):
                        return
                    submit(session)
            finally:
                stopped.set()
                for _, _, future in pending:
                    future.cancel()

    def get_child_context(self, record: dict, context: Optional[dict]) -> dict:
        """Return a context dictionary for child streams."""
        return {"idproduct": record["idproduct"], "type": record["type"]}

    def _sync_children(self, child_context: dict) -> None:
        """Skip ineligible parts before the SDK creates child state or messages."""
        for child_stream in self.child_streams:
            if (
                isinstance(child_stream, PartProductsStream)
                and child_stream.ALLOWED_PRODUCT_TYPES is not None
                and child_context.get("type") not in child_stream.ALLOWED_PRODUCT_TYPES
            ):
                continue
            if child_stream.selected or child_stream.has_selected_descendents:
                child_stream.sync(context=child_context)

    def post_process(self, row: dict, context: Optional[dict]) -> Optional[dict]:
        """Serialize flexible product fields as strings."""
        row["suppliers"] = _stringify_field_value(row.get("suppliers"))
        return _stringify_fields(row, ["analysis_pick_amount_per_day"])


class ProductsInativeStream(picqerStream):
    """Define custom stream."""
    name = "products_inactive"
    path = "/products?inactive=true"
    pagination = True
    primary_keys = ["idproduct"]
    replication_key = "updated"

    schema = th.PropertiesList(
        th.Property("idproduct", th.IntegerType),
        th.Property("idvatgroup", th.IntegerType),
        th.Property("name", th.StringType),
        th.Property("price", th.NumberType),
        th.Property("fixedstockprice", th.NumberType),
        th.Property("purchase_price", th.NumberType),
        th.Property("idsupplier", th.IntegerType),
        th.Property("suppliers", th.StringType),
        th.Property("productcode", th.StringType),
        th.Property("productcode_supplier", th.StringType),
        th.Property("deliverytime", th.IntegerType),
        th.Property("description", th.StringType),
        th.Property("barcode", th.StringType),
        th.Property("type", th.StringType),
        th.Property("stock", th.ArrayType(
            th.ObjectType(
                th.Property("idwarehouse", th.IntegerType),
                th.Property("idproduct", th.IntegerType),
                th.Property("stock", th.IntegerType),
                th.Property("reserved", th.IntegerType),
                th.Property("reservedbackorders", th.IntegerType),
                th.Property("reservedpicklists", th.IntegerType),
                th.Property("reservedallocations", th.IntegerType),
                th.Property("freestock", th.IntegerType)
            )
        )),
        th.Property("unlimitedstock", th.BooleanType),
        th.Property("weight", th.IntegerType),
        th.Property("length", th.IntegerType),
        th.Property("width", th.IntegerType),
        th.Property("height", th.IntegerType),
        th.Property("length_mm", th.IntegerType),
        th.Property("width_mm", th.IntegerType),
        th.Property("height_mm", th.IntegerType),
        th.Property("minimum_purchase_quantity", th.IntegerType),
        th.Property("purchase_in_quantities_of", th.IntegerType),
        th.Property("hs_code", th.StringType),
        th.Property("country_of_origin", th.StringType),
        th.Property("mid_code", th.StringType),
        th.Property("active", th.BooleanType),
        th.Property("track_lot_numbers", th.BooleanType),
        th.Property("track_expiration_dates", th.BooleanType),
        th.Property("idfulfilment_customer", th.IntegerType),
        th.Property("comment_count", th.IntegerType),
        th.Property("analysis_abc_classification", th.StringType),
        th.Property("analysis_pick_amount_per_day", th.StringType),
        th.Property(
            "pricelists",
            th.ArrayType(
                th.ObjectType(
                    th.Property("idpricelist", th.IntegerType),
                    th.Property("price", th.NumberType),
                )
            ),
        ),
        th.Property("created", th.DateTimeType),
        th.Property("updated", th.DateTimeType),
        th.Property("assembled", th.BooleanType),
        th.Property("show_on_portal", th.BooleanType),
        th.Property("tags", th.CustomType({"type": ["array", "object"]})),
        th.Property("images", th.ArrayType(th.StringType)),
        th.Property(
            "productfields", th.CustomType({"type": ["array", "object"]})
        ),
    ).to_dict()

    def get_child_context(self, record: dict, context: Optional[dict]) -> dict:
        """Return a context dictionary for child streams."""
        return {"idproduct": record["idproduct"]}

    def post_process(self, row: dict, context: Optional[dict]) -> Optional[dict]:
        """Filter records client-side for incremental behavior."""
        row["suppliers"] = _stringify_field_value(row.get("suppliers"))
        row = _stringify_fields(row, ["analysis_pick_amount_per_day"])
        start_ts = self.get_starting_timestamp(context)
        if not start_ts:
            return row

        updated_ts = self._parse_timestamp(row.get(self.replication_key))
        if not updated_ts:
            return row

        if self._normalize_timestamp(updated_ts) <= self._normalize_timestamp(start_ts):
            return None
        return row

    @staticmethod
    def _parse_timestamp(value: Optional[str]) -> Optional[datetime]:
        """Parse timestamp values returned by Picqer."""
        if not value:
            return None
        if isinstance(value, datetime):
            return value
        text_value = str(value)
        try:
            return datetime.fromisoformat(text_value)
        except ValueError:
            try:
                return datetime.strptime(text_value, "%Y-%m-%d %H:%M:%S")
            except ValueError:
                return None

    @staticmethod
    def _normalize_timestamp(value: datetime) -> datetime:
        """Normalize to naive UTC for safe datetime comparison."""
        if value.tzinfo is None:
            return value
        return value.astimezone(timezone.utc).replace(tzinfo=None)


class StockHistoryStream(picqerStream):
    name = "stock_history"
    path = "/stockhistory"
    pagination = True
    primary_keys = ["idproduct", "idwarehouse"]
    replication_key = "changed_at"

    schema = th.PropertiesList(
        th.Property("idproduct_stock_history", th.IntegerType),
        th.Property("idproduct", th.IntegerType),
        th.Property("idwarehouse", th.IntegerType),
        th.Property("iduser", th.IntegerType),
        th.Property("idlocation", th.IntegerType),
        th.Property("old_stock", th.IntegerType),
        th.Property("stock_change", th.IntegerType),
        th.Property("new_stock", th.IntegerType),
        th.Property("reason", th.StringType),
        th.Property("change_type", th.StringType),
        th.Property("changed_at", th.DateTimeType),  # replication_key; API returns this, not sincedate
    ).to_dict()

    @property
    def is_timestamp_replication_key(self) -> bool:
        """Avoid catalog schema override breaking type detection."""
        return True

    def post_process(self, row: dict, context: Optional[dict]) -> Optional[dict]:
        """Skip error/empty rows (API does not return sincedate; we use changed_at for bookmarking)."""
        if not row or row.get("error"):
            return None
        return row

class WareHouseProductsStream(picqerStream):
    name = "warehouse_products"
    path = "/products/{idproduct}/warehouses"
    pagination = False
    primary_keys = ["idwarehouse"]
    parent_stream_type = ProductsStream
    schema = th.PropertiesList(
        th.Property("idproduct", th.IntegerType),
        th.Property("idwarehouse", th.IntegerType),
        th.Property("stock_level_order", th.IntegerType),
        th.Property("stock_level_desired", th.IntegerType),
        th.Property("stock_level_maximum", th.IntegerType),
        th.Property("stock_location", th.StringType)
    ).to_dict()


class ProductsWarehouseStream(WareHouseProductsStream):
    """Refresh warehouse settings independently of the normal products stream."""

    name = "products_warehouse"
    parent_stream_type = None
    replication_key = None
    replication_method = "FULL_TABLE"
    primary_keys = ["idproduct", "idwarehouse"]
    schema = th.PropertiesList(
        th.Property("idproduct", th.IntegerType, required=True),
        th.Property("idwarehouse", th.IntegerType, required=True),
        th.Property("stock_level_order", th.IntegerType),
        th.Property("stock_level_desired", th.IntegerType),
        th.Property("stock_level_maximum", th.IntegerType),
        th.Property("picking_stock_replenish_trigger", th.IntegerType),
        th.Property("picking_stock_replenish_to", th.IntegerType),
        th.Property("stock_location", th.StringType),
    ).to_dict()

    @property
    def metadata(self) -> MetadataMapping:
        """Default to opt-in while honoring explicit catalogue selection."""
        metadata = super().metadata
        if self._tap_input_catalog is None:
            metadata.root.selected = False
        return metadata

    def get_records(self, context: Optional[dict]) -> Iterable[dict]:
        """Fetch settings concurrently; parse and emit rows on the caller thread."""
        workers = min(self.config.get("mt_workers", 1), 10)
        request_worker = _make_request_worker(workers)
        stopped = Event()
        pending = deque()
        catalogue = None
        # Keep catalogue requests isolated from the normal products checkpoint.
        products = ProductsStream(tap=self._tap, name=self.name)
        with ExitStack() as stack, ThreadPoolExecutor(max_workers=workers) as pool:
            sessions = [
                stack.enter_context(requests.Session()) for _ in range(workers)
            ]

            def submit(session):
                product = next(catalogue, None)
                if product is None:
                    return
                product_context = {"idproduct": product["idproduct"]}
                prepared = self.prepare_request(product_context, None)
                pending.append(
                    (
                        product["idproduct"],
                        session,
                        pool.submit(
                            request_worker,
                            self,
                            session,
                            prepared,
                            product_context,
                            stopped,
                        ),
                    )
                )

            try:
                for path in ("/products", "/products?inactive=true"):
                    products.path = path
                    catalogue = products.request_records(
                        None, request_worker=request_worker
                    )
                    for session in sessions:
                        submit(session)
                    while pending:
                        product_id, session, future = pending.popleft()
                        response = future.result()
                        for row in self.parse_response(response):
                            if (
                                row.get("idproduct") != product_id
                                or row.get("idwarehouse") is None
                            ):
                                raise ValueError(
                                    "Invalid product/warehouse identity "
                                    "in settings response"
                                )
                            yield row
                        submit(session)
                    catalogue.close()
                    catalogue = None
            finally:
                stopped.set()
                for _, _, future in pending:
                    future.cancel()
                if catalogue is not None:
                    catalogue.close()


class StockProductsStream(picqerStream):
    name = "stock_products"
    path = "/products/{idproduct}/stock"
    primary_keys = ["idwarehouse"]
    pagination = False
    parent_stream_type = ProductsStream
    schema = th.PropertiesList(
        th.Property("idwarehouse", th.IntegerType),
        th.Property("idproduct", th.IntegerType),
        th.Property("stock", th.IntegerType),
        th.Property("reserved", th.IntegerType),
        th.Property("reservedbackorders", th.IntegerType),
        th.Property("reservedpicklists", th.IntegerType),
        th.Property("reservedallocations", th.IntegerType),
        th.Property("freestock", th.IntegerType)
    ).to_dict()


class ImageProductsStream(picqerStream):
    name = "image_products"
    path = "/products/{idproduct}/images"
    pagination = False
    primary_keys = ["idproduct_image"]
    parent_stream_type = ProductsStream
    schema = th.PropertiesList(
        th.Property("idproduct", th.IntegerType),
        th.Property("idproduct_image", th.IntegerType),
        th.Property("url", th.StringType),
        th.Property("contenttype", th.StringType),
        th.Property("size", th.IntegerType),
    ).to_dict()


class LocationProductsStream(picqerStream):
    name = "location_products"
    path = "/products/{idproduct}/locations"
    pagination = False
    primary_keys = ["idlocation"]
    parent_stream_type = ProductsStream
    schema = th.PropertiesList(
        th.Property("idlocation", th.IntegerType),
        th.Property("idwarehouse", th.IntegerType),
        th.Property("parent_idlocation", th.IntegerType),
        th.Property("name", th.StringType),
        # th.Property("remarks", th.StringType) null,
        th.Property("unlink_on_empty", th.BooleanType) ,
        th.Property("location_type", th.ObjectType(
            th.Property("idlocation_type", th.IntegerType),
            th.Property("name", th.StringType),
            th.Property("default", th.BooleanType),
            th.Property("color", th.StringType)
        )),
        th.Property("is_bulk_location", th.BooleanType),
        th.Property("stock_for_product", th.ObjectType(
            th.Property("stock", th.IntegerType),
            th.Property("stock_reserved_picklists", th.IntegerType),
        ))
    ).to_dict()


class PartProductsStream(picqerStream):
    name = "part_products"
    path = "/products/{idproduct}/parts"
    pagination = False
    primary_keys = ["idproduct_part"]
    parent_stream_type = ProductsStream

    ALLOWED_PRODUCT_TYPES: Optional[tuple] = ("virtual_composition", "composition_with_stock")

    schema = th.PropertiesList(
        th.Property("idproduct_part", th.IntegerType),
        th.Property("idproduct_main", th.IntegerType),
        th.Property("idproduct", th.IntegerType),
        th.Property("amount", th.IntegerType),
        th.Property("productcode", th.StringType),
        th.Property("name", th.StringType),
    ).to_dict()

    def post_process(self, row: dict, context: Optional[dict]) -> dict:
        if row.get('error') == True:
            return None
        else:
            row['idproduct_main'] = context['idproduct']
            return row



class SuppliersStream(picqerStream):
    name ="suppliers"
    path = "/suppliers"
    pagination = True
    primary_keys = ["idsupplier"]
    schema = th.PropertiesList(
        th.Property("idsupplier", th.IntegerType),
        th.Property("name", th.StringType),
        th.Property("contactname", th.StringType),
        th.Property("address", th.StringType),
        th.Property("address2", th.StringType),
        th.Property("zipcode", th.StringType),
        th.Property("city", th.StringType),
        th.Property("region", th.StringType),
        th.Property("country", th.StringType),
        th.Property("telephone", th.StringType),
        th.Property("emailaddress", th.StringType),
        th.Property("remarks", th.StringType),
        th.Property("language", th.StringType),
    ).to_dict()

    def get_records(self, context: Optional[dict]):
        """Skip suppliers for Picqer fulfilment accounts."""
        if self.config.get("picqer_fulfilment", False):
            self.logger.info(
                "Skipping suppliers stream because picqer_fulfilment=true."
            )
            return
        yield from super().get_records(context)


class WarehousesStream(picqerStream):
    name ="warehouses"
    path = "/warehouses"
    pagination = True
    primary_keys=["idwarehouse"]
    schema = th.PropertiesList(
        th.Property("idwarehouse", th.IntegerType),
        th.Property("name", th.StringType),
        th.Property("accept_orders", th.BooleanType),
        th.Property("counts_for_general_stock", th.BooleanType),
        th.Property("priority", th.IntegerType),
        th.Property("active", th.BooleanType),
    ).to_dict()


class ProductFieldsStream(picqerStream):
    name ="productfields"
    path = "/productfields"
    pagination = True
    primary_keys=["idproductfield"]
    schema = th.PropertiesList(
        th.Property("idproductfield", th.IntegerType),
        th.Property("title", th.StringType),
        th.Property("type", th.StringType),
        th.Property("required", th.BooleanType),
        th.Property("visible_picklist", th.BooleanType),
        th.Property("visible_invoice", th.BooleanType),
        th.Property("visible_shippinglist", th.BooleanType),
        th.Property("visible_portal", th.BooleanType),
        th.Property("visible_purchase_order", th.BooleanType),
    ).to_dict()


class OrdersStream(picqerStream):
    """Orders stream. Picqer API filters via query param sincedate (format: 2022-01-01 12:00:00)."""

    name = "orders"
    path = "/orders"
    pagination = True
    primary_keys = ["idorder"]

    def get_url_params(
        self,
        context: Optional[dict],
        next_page_token: Optional[Any],
    ) -> dict:
        """Use config start_date as sincedate without defining a replication key."""
        params = super().get_url_params(context, next_page_token)
        if "sincedate" not in params and self.config.get("start_date"):
            params["sincedate"] = self._format_sincedate(self.config["start_date"])
        return params

    @staticmethod
    def _format_sincedate(start_date) -> str:
        """Format config start_date for Picqer's sincedate query parameter."""
        if isinstance(start_date, datetime):
            return start_date.strftime("%Y-%m-%d %H:%M:%S")
        text_value = str(start_date)
        try:
            parsed = datetime.fromisoformat(text_value.replace("Z", "+00:00"))
        except ValueError:
            return text_value
        return parsed.strftime("%Y-%m-%d %H:%M:%S")

    schema = th.PropertiesList(
        th.Property("idorder", th.IntegerType),
        th.Property("idcustomer", th.IntegerType),
        th.Property("idtemplate", th.IntegerType),
        th.Property("idshippingprovider_profile", th.IntegerType),
        th.Property("orderid", th.StringType),
        th.Property("deliveryname", th.StringType),
        th.Property("deliverycontactname", th.StringType),
        th.Property("deliveryaddress", th.StringType),
        th.Property("deliveryaddress2", th.StringType),
        th.Property("deliveryzipcode", th.StringType),
        th.Property("deliverycity", th.StringType),
        th.Property("deliveryregion", th.StringType),
        th.Property("deliverycountry", th.StringType),
        th.Property("full_delivery_address", th.StringType),
        th.Property("invoicename", th.StringType),
        th.Property("invoicecontactname", th.StringType),
        th.Property("invoiceaddress", th.StringType),
        th.Property("invoiceaddress2", th.StringType),
        th.Property("invoicezipcode", th.StringType),
        th.Property("invoicecity", th.StringType),
        th.Property("invoiceregion", th.StringType),
        th.Property("invoicecountry", th.StringType),
        th.Property("full_invoice_address", th.StringType),
        th.Property("telephone", th.StringType),
        th.Property("emailaddress", th.StringType),
        th.Property("reference", th.StringType),
        th.Property("customer_remarks", th.StringType),
        th.Property("partialdelivery", th.BooleanType),
        th.Property("discount", th.NumberType),
        th.Property("invoiced", th.BooleanType),
        th.Property("status", th.StringType),
        th.Property("idfulfilment_customer", th.IntegerType),
        th.Property("warehouses", th.ArrayType(th.IntegerType)),
        th.Property("preferred_delivery_date", th.DateTimeType),
        th.Property("language", th.StringType),
        th.Property("products", th.ArrayType(
            th.ObjectType(
                th.Property("idproduct", th.IntegerType),
                th.Property("amount", th.IntegerType),
                th.Property("productcode", th.StringType),
                th.Property("name", th.StringType),
                th.Property("remarks", th.StringType),
                th.Property("price", th.NumberType),
                th.Property("idvatgroup", th.IntegerType),
            )
        )),

        th.Property("pricelists", th.StringType),
        th.Property("picklists", th.StringType),
        th.Property("created", th.DateTimeType),
        th.Property("updated", th.DateTimeType),
    ).to_dict()

    def post_process(self, row: dict, context: Optional[dict]) -> Optional[dict]:
        """Serialize flexible order relation fields as JSON strings."""
        return _stringify_fields(row, ["pricelists", "picklists"])


class OrderFieldsStream(picqerStream):
    name ="orderfields"
    path = "/orderfields"
    pagination = True
    primary_keys=["idorderfield"]
    schema = th.PropertiesList(
        th.Property("idorderfield", th.IntegerType),
        th.Property("title", th.StringType),
        th.Property("type", th.StringType),
        th.Property("required", th.BooleanType),
        th.Property("visible_picklist", th.BooleanType),
        th.Property("visible_portal", th.BooleanType),
    ).to_dict()


class BackOrdersStream(picqerStream):
    name ="backorders"
    path = "/backorders"
    pagination = True
    primary_keys=["idbackorder"]
    replication_key = "created_at"
    schema = th.PropertiesList(
        th.Property("idbackorder", th.IntegerType),
        th.Property("idorder", th.IntegerType),
        th.Property("idproduct", th.IntegerType),
        th.Property("idcustomer", th.IntegerType),
        th.Property("idwarehouse", th.IntegerType),
        th.Property("amount", th.IntegerType),
        th.Property("amount_available", th.IntegerType),
        th.Property("priority", th.IntegerType),
        th.Property("created_at", th.DateTimeType),
        th.Property("date_available", th.DateTimeType),
    ).to_dict()


class PurchaseOrdersStream(picqerStream):
    name ="purchaseorders"
    path = "/purchaseorders"
    pagination = True
    primary_keys=["idpurchaseorder"]
    replication_key = "updated"

    schema = th.PropertiesList(
        th.Property("idpurchaseorder", th.IntegerType),
        th.Property("idsupplier", th.IntegerType),
        th.Property("idtemplate", th.IntegerType),
        th.Property("idwarehouse", th.IntegerType),
        th.Property("purchaseorderid", th.StringType),
        th.Property("supplier_name", th.StringType),
        th.Property("supplier_orderid", th.StringType),
        th.Property("updated", th.DateTimeType),
        th.Property("created", th.DateTimeType),
        th.Property("status", th.StringType),
        th.Property("remarks", th.StringType),
        th.Property("delivery_date", th.StringType),
        th.Property("language", th.StringType),
        th.Property("products", th.ArrayType(
            th.ObjectType(
                th.Property("idproduct", th.IntegerType),
                th.Property("amount", th.IntegerType),
                th.Property("price", th.NumberType),
            )
        )),
        th.Property("idfulfilment_customer", th.IntegerType)

    ).to_dict()


class PicklistsStream(picqerStream):
    """Define custom stream."""
    name = "picklists"
    path = "/picklists"
    primary_keys = ["idpicklist"]
    pagination = True
    replication_key = "created"
    schema = th.PropertiesList(
        th.Property("idpicklist", th.IntegerType),
        th.Property("picklistid", th.StringType),
        th.Property("idcustomer", th.IntegerType),
        th.Property("idorder", th.IntegerType),
        th.Property("idreturn", th.IntegerType),
        th.Property("idwarehouse", th.IntegerType),
        th.Property("idtemplate", th.IntegerType),
        th.Property("idshippingprovider_profile", th.IntegerType),
        th.Property("deliveryname", th.StringType),
        th.Property("deliverycontact", th.StringType),
        th.Property("deliveryaddress", th.StringType),
        th.Property("deliveryaddress2", th.StringType),
        th.Property("deliveryzipcode", th.StringType),
        th.Property("deliverycity", th.StringType),
        th.Property("deliveryregion", th.StringType),
        th.Property("deliverycountry", th.StringType),
        th.Property("emailaddress", th.StringType),
        th.Property("telephone", th.StringType),
        th.Property("reference", th.StringType),
        th.Property("assigned_to_iduser", th.IntegerType),
        th.Property("invoiced", th.BooleanType),
        th.Property("urgent", th.BooleanType),
        th.Property("status", th.StringType),
        th.Property("totalproducts", th.IntegerType),
        th.Property("totalpicked", th.IntegerType),
        th.Property("snoozed_until", th.DateTimeType),
        th.Property("closed_by_iduser", th.IntegerType),
        th.Property("closed_at", th.DateTimeType),
        th.Property("created", th.DateTimeType),
        th.Property("updated", th.DateTimeType),
        th.Property("products", th.ArrayType(th.ObjectType(
            th.Property("idpicklist_product", th.IntegerType),
            th.Property("idproduct", th.IntegerType),
            th.Property("idorder_product", th.IntegerType),
            th.Property("idreturn_product_replacement", th.IntegerType),
            th.Property("idvatgroup", th.IntegerType),
            th.Property("productcode", th.StringType),
            th.Property("name", th.StringType),
            th.Property("remarks", th.StringType),
            th.Property("amount", th.IntegerType),
            th.Property("amount_picked", th.IntegerType),
            th.Property("price", th.NumberType),
            th.Property("weight", th.IntegerType),
            th.Property("stocklocation", th.StringType),
            th.Property("has_parts", th.BooleanType),
            th.Property("pick_locations", th.ArrayType(th.ObjectType(
                th.Property("idlocation", th.IntegerType),
                th.Property("name", th.StringType),
                th.Property("amount", th.IntegerType)
            )))
        )))
    ).to_dict()



class PicklistsClosedStream(picqerStream):
    """Define custom stream."""
    name = "picklists_closed"
    path = "/picklists?status=closed"
    primary_keys = ["idpicklist"]
    pagination = True
    replication_key = "created"
    schema = th.PropertiesList(
        th.Property("idpicklist", th.IntegerType),
        th.Property("picklistid", th.StringType),
        th.Property("idcustomer", th.IntegerType),
        th.Property("idorder", th.IntegerType),
        th.Property("idreturn", th.IntegerType),
        th.Property("idwarehouse", th.IntegerType),
        th.Property("idtemplate", th.IntegerType),
        th.Property("idshippingprovider_profile", th.IntegerType),
        th.Property("deliveryname", th.StringType),
        th.Property("deliverycontact", th.StringType),
        th.Property("deliveryaddress", th.StringType),
        th.Property("deliveryaddress2", th.StringType),
        th.Property("deliveryzipcode", th.StringType),
        th.Property("deliverycity", th.StringType),
        th.Property("deliveryregion", th.StringType),
        th.Property("deliverycountry", th.StringType),
        th.Property("emailaddress", th.StringType),
        th.Property("telephone", th.StringType),
        th.Property("reference", th.StringType),
        th.Property("assigned_to_iduser", th.IntegerType),
        th.Property("invoiced", th.BooleanType),
        th.Property("urgent", th.BooleanType),
        th.Property("status", th.StringType),
        th.Property("totalproducts", th.IntegerType),
        th.Property("totalpicked", th.IntegerType),
        th.Property("snoozed_until", th.DateTimeType),
        th.Property("closed_by_iduser", th.IntegerType),
        th.Property("closed_at", th.DateTimeType),
        th.Property("created", th.DateTimeType),
        th.Property("updated", th.DateTimeType),
        th.Property("products", th.ArrayType(th.ObjectType(
            th.Property("idpicklist_product", th.IntegerType),
            th.Property("idproduct", th.IntegerType),
            th.Property("idorder_product", th.IntegerType),
            th.Property("idreturn_product_replacement", th.IntegerType),
            th.Property("idvatgroup", th.IntegerType),
            th.Property("productcode", th.StringType),
            th.Property("name", th.StringType),
            th.Property("remarks", th.StringType),
            th.Property("amount", th.IntegerType),
            th.Property("amount_picked", th.IntegerType),
            th.Property("price", th.NumberType),
            th.Property("weight", th.IntegerType),
            th.Property("stocklocation", th.StringType),
            th.Property("has_parts", th.BooleanType),
            th.Property("pick_locations", th.ArrayType(th.ObjectType(
                th.Property("idlocation", th.IntegerType),
                th.Property("name", th.StringType),
                th.Property("amount", th.IntegerType)
            )))
        )))
    ).to_dict()


class ReceiptsStream(picqerStream):
    """Define custom stream."""


    name = "receipts"
    path = "/receipts"
    pagination = True
    primary_keys = ["idreceipt"]
    replication_key = "updated"

    schema = th.PropertiesList(
        th.Property("idreceipt", th.IntegerType),
        th.Property("idwarehouse", th.IntegerType),
        th.Property("version", th.IntegerType),
        th.Property("supplier", th.StringType),
        th.Property("purchaseorder", th.StringType),
        th.Property("receiptid", th.StringType),
        th.Property("status", th.StringType),
        th.Property("remarks", th.StringType),
        th.Property("completed_by", th.StringType),
        th.Property("amount_received", th.IntegerType),
        th.Property("amount_received_excessive", th.IntegerType),
        th.Property("completed_at", th.DateTimeType),
        th.Property("created", th.DateTimeType),
        th.Property("updated", th.DateTimeType),
        th.Property("products", th.StringType),
    ).to_dict()

    def post_process(self, row: dict, context: Optional[dict]) -> Optional[dict]:
        """Serialize nested receipt relation fields as JSON strings for CSV targets."""
        return _stringify_fields(
            row,
            ["supplier", "purchaseorder", "completed_by", "products"],
        )
