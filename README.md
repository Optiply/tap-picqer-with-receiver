# tap-picqer-with-receiver

`tap-picqer` is a Singer tap for the [Picqer API](https://picqer.com/en/api) built with the Hotglue Singer SDK.

This version also supports the Firestore receiver extension from `tap-firestore`, so selected Picqer streams can switch from full Picqer API pulls to Firestore-backed incremental receiver streams after an initial sync.

## Installation

From GitHub:

```bash
pipx install 'git+https://github.com/Optiply/tap-picqer-with-receiver.git'
```

For local development:

```bash
pipx install poetry
poetry install
poetry run tap-picqer --help
```

`tap-firestore` is installed as a dependency from:

```toml
tap-firestore = {git = "https://github.com/Optiply/tap-firestore.git", branch = "main"}
```

Both packages use `hotglue-singer-sdk==1.0.54` (Apache-2.0). Existing stream
names, receiver bookmarks, `force_full_sync`, and API-to-receiver handoff are
preserved. Keep the tenant's existing state when upgrading.

The tap advertises warning-level Hotglue exception support and writes structured
`hg-tap-exception-*.json` files for unhandled failures. HTTP 401 is classified as
invalid credentials without retry; HTTP 403 remains fatal. This does not fix
Picqer permissions or prove deployed job notifications: validate those during
rollout. Roll back by restoring the tenant's previous install URI.

## Configuration

### Picqer settings

| Setting | Required | Default | Description |
| --- | --- | --- | --- |
| `api_key` | Yes | unset | Picqer API key. Used as HTTP Basic Auth username with an empty password. |
| `org` | Yes | unset | Picqer organization subdomain. Requests go to `https://{org}.picqer.com/api/v1`. |
| `mt_workers` | No | `1` | Concurrent product-page requests. Positive integer; values above `10` are capped at `10`. |
| `picqer_fulfilment` | No | `false` | Skip Picqer endpoints unavailable for fulfilment accounts. |
| `firestore_extension` | No | unset | Optional Firestore receiver configuration. If present, the extension is enabled unless `enabled` is explicitly `false`. |

Minimal config:

```json
{
  "api_key": "<picqer-api-key>",
  "org": "my-picqer-org"
}
```

## Streams

The tap currently discovers these Picqer API streams:

| Stream | Endpoint | Notes |
| --- | --- | --- |
| `products` | `/products` | Product catalog; includes stock array in the schema. |
| `products_inactive` | `/products?inactive=true` | One-off inactive-product backfill; full-table scan until its completion flag is saved. |
| `stock_history` | `/stockhistory` | Incremental on `changed_at`. |
| `warehouse_products` | `/products/{idproduct}/warehouses` | Child stream of products. |
| `products_warehouse` | `/products`, then `/products/{idproduct}/warehouses` | Independent, opt-in full-table warehouse settings scan, including inactive products. |
| `stock_products` | `/products/{idproduct}/stock` | Child stream of products. |
| `image_products` | `/products/{idproduct}/images` | Child stream of products. |
| `location_products` | `/products/{idproduct}/locations` | Child stream of products. |
| `part_products` | `/products/{idproduct}/parts` | Child stream of products. |
| `suppliers` | `/suppliers` | Supplier master data. |
| `warehouses` | `/warehouses` | Warehouse master data. |
| `productfields` | `/productfields` | Product field metadata. |
| `orders` | `/orders` | Sell orders. |
| `orderfields` | `/orderfields` | Order field metadata. |
| `backorders` | `/backorders` | Incremental on `created_at`. |
| `purchaseorders` | `/purchaseorders` | Incremental on `updated`. |
| `picklists` | `/picklists` | Incremental on `created`. |
| `picklists_closed` | `/picklists?status=closed` | Incremental on `created`. |
| `receipts` | `/receipts` | Incremental on `updated`. |

`products` and `products_inactive` expose `suppliers` as a nullable JSON string: a populated list or `[]` is serialized, while a missing or null value is emitted as null. Inherited receiver product schemas use the same string field type.

Both product schemas expose nullable `purchase_price` and integer `length_mm`, `width_mm`, and `height_mm` dimensions in millimeters, including inherited receiver schemas. The deprecated centimeter fields remain available for existing consumers.

The `suppliers` JSON string preserves each supplier entry's `purchase_price` and `is_default`, including zero prices and nulls; it is not converted into a new nested Singer schema. See [Picqer's product attributes and dimensions](https://picqer.com/en/api/products).

Pagination uses Picqer's offset style: the tap requests offsets in steps of 100 while responses contain records.

When a stream has a replication key, the tap sends Picqer date filters:

- `updated_after` for replication key `updated`
- `sincedate` for `created`, `created_at`, and `changed_at`

### One-off inactive-product backfill

Select `products_inactive` to backfill disabled products. It reuses the `products` schema, field normalization and bounded `mt_workers` page prefetching, without an `updated` replication key, date filtering or a receiver. Existing child streams remain attached to `products`.

After every page has been consumed and its records emitted, the stream saves `bookmarks.products_inactive.initial_sync_complete: true`. An empty result also completes the backfill. Later runs make no inactive-product requests while that flag is set. Failed or interrupted scans do not set it and restart from the first page on retry.

Remove only that completion flag (or the `products_inactive` bookmark) to run another backfill. Old `updated` bookmarks do not count as completion and do not filter the backfill. Normal `products` and `receiver_products` checkpoints are left alone.

Keep `products_inactive` out of `firestore_extension.tap_streams`; there is no receiver handoff. This does not continuously discover products created disabled after the backfill completes.

### Independent warehouse settings scan

Select only `products_warehouse` in a separate job to refresh warehouse settings without forcing or clearing normal product state. The stream is unselected by default and has no parent stream. Every selected run pages both active and inactive products, then reads each product's warehouse settings through the existing Picqer HTTP client. It emits only warehouse rows, keyed by `(idproduct, idwarehouse)`, preserving zero and null settings.

The schema includes `stock_level_order`, `stock_level_desired`, `stock_level_maximum`, `picking_stock_replenish_trigger`, `picking_stock_replenish_to` and `stock_location`. Product identifiers are required. No settings are written back and absence does not emit deletions.

`mt_workers` controls concurrent warehouse reads (default 1, capped at 10). Product-page and warehouse requests share that total HTTP concurrency budget and the existing bounded 429 cooldown/`Retry-After` handling. Pending warehouse reads stay bounded by the worker count. Parsing, ordered record emission and state updates remain on the caller thread.

Keep this stream out of `firestore_extension.tap_streams`: it is a separate full-table scan, not a receiver-backed product delta. The existing `products`, `receiver_products` and `warehouse_products` checkpoints are left alone. There is one warehouse-settings request per product, plus product-list pagination. Schedule the separate job weekly outside the tap; no scheduler or ETL mapping is changed here.

See Picqer's [active/inactive product filters](https://picqer.com/en/api/products#filters) and [warehouse settings endpoint](https://picqer.com/en/api/products#warehouse).

## Firestore receiver extension

If `firestore_extension` is configured, this tap imports `FirestoreExtension` from `tap-firestore`.

Both packages must use the same Hotglue Singer SDK. The lockfile uses the Hotglue-compatible Firestore revision; older `singer-sdk` revisions lack required runtime hooks and misread SDK bookkeeping as receiver checkpoints.

The integration works as follows:

1. `discover_streams()` builds the normal Picqer API streams.
2. If `firestore_extension` is absent or has `enabled: false`, only the normal Picqer streams are returned.
3. If enabled, the tap appends Firestore receiver streams for configured `tap_streams` and `receiver_only` streams.
4. At sync time, `apply_runtime_selection()` decides per stream whether to run the Picqer API stream or the Firestore receiver stream.
5. After a successful full Picqer API sync, the tap writes receiver bookmarks together with all other stream bookmarks. Later runs can switch to Firestore incremental sync without losing independent backfill checkpoints.

### Firestore config shape

```json
{
  "api_key": "<picqer-api-key>",
  "org": "my-picqer-org",
  "firestore_extension": {
    "enabled": true,
    "tenant_uuid": "tenant-1",
    "firestore_project_id": "my-firebase-project",
    "firestore_private_key_id": "key-id",
    "firestore_private_key": "<service-account-private-key>",
    "firestore_client_email": "firebase-adminsdk@example.iam.gserviceaccount.com",
    "collection_name": "picqer_changes",
    "tap_streams": {
      "products": {"entity_type": "receiver_products", "schema_mode": "inherit"},
      "orders": {"entity_type": "receiver_orders", "schema_mode": "inherit"},
      "purchaseorders": {"entity_type": "receiver_purchaseorders", "schema_mode": "inherit"},
      "receipts": {"entity_type": "receiver_receipts", "schema_mode": "inherit"}
    },
    "receiver_only": {
      "stock": {
        "entity_type": "receiver_stock",
        "schema_mode": "minimal"
      }
    }
  }
}
```

Supported Firestore credential keys inside `firestore_extension`:

- `project_id`, `private_key_id`, `private_key`, `client_email`
- or aliases `firestore_project_id`, `firestore_private_key_id`, `firestore_private_key`, `firestore_client_email`

Supported receiver settings:

| Setting | Description |
| --- | --- |
| `enabled` | Optional. Defaults to `true` when `firestore_extension` is present. Set to `false` to disable receiver behavior. |
| `tenant_uuid` | Firestore tenant document ID. |
| `collection_name` | Firestore collection containing receiver change documents, for example `picqer_changes`. |
| `start_date` | Initial lower bound for receiver `received_at` when no receiver state exists. |
| `tap_streams` | Host Picqer streams that can be mirrored by Firestore receiver streams. |
| `receiver_only` | Extra Firestore-only streams with no matching Picqer API stream. |

### State and full sync control

The tap preserves `force_full_sync` in Singer state. Use it to force specific streams back to the Picqer API for a run:

```json
{
  "bookmarks": {},
  "force_full_sync": ["orders", "products"]
}
```

Rules:

- If no receiver bookmark exists for a `tap_streams` stream, the Picqer API stream runs.
- If a receiver bookmark exists, the Firestore receiver stream runs.
- If the stream is listed in `force_full_sync`, the Picqer API stream runs even if receiver state exists.

## Usage

Discover catalog:

```bash
tap-picqer --config config.json --discover > catalog.json
```

Run sync:

```bash
tap-picqer --config config.json --catalog catalog.json > output.singer
```

Useful commands:

```bash
tap-picqer --version
tap-picqer --help
tap-picqer --about
```

## Development

```bash
poetry install
poetry run pytest
```

Development uses pytest 7.4 and Black 24 because the old pytest 6 / Black 21 tools
are incompatible with the resolved AnyIO / Click dependencies. CLI regression
tests mock Picqer and Firestore; they make no live requests.

The CLI entrypoint is:

```toml
[tool.poetry.scripts]
tap-picqer = 'tap_picqer.tap:Tappicqer.cli'
```
