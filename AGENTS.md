# collector_core agent instructions

## What this is

`collector_core` is the shared, protocol-agnostic core of the IronFlock data collector app family (MTConnect, Modbus, BACnet, IO-Link, OPC UA, Profinet, PLC). Collector apps (e.g. the sibling `../plc_collector`) install it straight from this Git repo pinned to a `vX.Y.Z` tag — there is no PyPI package. Each app contributes only a `ProtocolAdapter`/`ProtocolSession` implementation and its platform templates; the core owns everything else (gateway registration, following the board-written settings and the asset model subscribe-first, resolving each asset's datapoint list into `resolved_datapoints`, one collection task and one session per connection, measurements assembly, `asset_status` tracking, buffered writes, data-write gating, transform refreshes). The rule: the core owns the datapoint list, the adapter owns the wire.

**Read ARCHITECTURE.md before touching the contract** — it defines the data model of the asset model (and what is left of v3's tables) with each table's single writer, the adapter/session seam, the stream contract, and the per-protocol mapping. `ASSET_MODEL_PLAN.md` holds the plan and the work packages of 4.0. The canonical table schema ships as `collector_core/data-template.yml`.

## Commands

```bash
just setup                 # create .venv with editable install + test deps
just test                  # run pytest (uses .venv if present)
just test -k flush         # run a subset (args pass through to pytest)
just test tests/test_errors.py::test_name   # single test
just release 2.6.0         # bump pyproject version, test, commit, tag, push (main only, clean tree)
just release-patch         # auto-bump patch and release
```

pytest runs with `asyncio_mode = "auto"` — async test functions need no decorator.

## Hard constraints

- **Zero runtime dependencies.** The core never imports the `ironflock` SDK; the app injects the handle via `collector.set_ironflock(ironflock)`. Don't add anything to `dependencies` in pyproject.toml. If a change starts calling a newer SDK method, bump the minimum `ironflock` version recorded in README.md (`refresh_transform` needs >= 1.11.0 and is looked up with `getattr`).
- **One writer per table.** The core writes `gateway_registry` (its own registration row only), `resolved_datapoints`, `measurements` and `asset_status`; it never writes `gateway_settings`, `connections`, `asset_instances`, `asset_types`, `asset_type_datapoints` or `asset_datapoints`, which the board and the AI assistant write. One exception: the migration writes `connections`, `asset_instances` and `asset_datapoints` rows once, when it carries an old asset over (`configured_by: migration`), and never changes a row that exists. An app may load the presets it ships at start through config_core's `write_preset_type` (a preset's own rows in `asset_types` and `asset_type_datapoints`, `configured_by: preset`); the core takes no part in it. Of v3's tables it reads `assets` and the switch table (`datapoint_settings`, or `datapoints` on the v2 layout) for the migration only, and writes none of them. Nothing deletes a gateway or an asset row automatically.
- **Python >= 3.10.**
- **Semver is judged by the contract exposed to apps**: the adapter/session interface (`collector_core/adapter.py`), the `Collector` constructor and public methods, the table schema (`collector_core/data-template.yml`), and the columns the core reads. Breaking any of those is MAJOR. Git tag and `pyproject.toml` version must stay identical (the `just release` recipe enforces this).
- After a release, each consuming app's `requirements.txt` must be re-pinned to the new tag — apps stay on their old tag until bumped.

## Code layout

Eight modules in `collector_core/`:

- `collector.py` — the `Collector` class: gateway registration (including resolving the app's declared `ports` to remote-access URLs for the gateway `url` column), following `gateway_settings` and the five tables of the asset model (subscribe, then read latest, newer `tsp` wins; `_apply_row`), the reconcile pass that applies them (`reconcile`: read what is missing, release assets, resolve, states, connection tasks), the collection loop per connection (`collect_connection` → `_publish` → `_publish_asset`), buffered outbound writes (`_flush_loop`; rows are made storable first), the keep-alive that rewrites long-unchanged `resolved_datapoints`/`asset_status` rows before table retention drops them (`reassert_stale_rows`), transform refreshes (`request_refresh`, background and coalesced), and error reporting (`report_error`/`report_exception`).
- `resolver.py` — `resolve(asset, own_rows, types, type_datapoints, discovered)` → `Resolution(datapoints, detail)`: an asset's datapoint list as a pure function over rows. It merges the type's rows, the discovered datapoints (capped at 500) and the asset's own rows per datapoint, then fills the `{name}` address parameters. Types are flat: a type does not derive from another type. The collector only runs `adapter.discover_datapoints` and hands the result in.
- `migration.py` — carrying v3's assets over, as pure functions: the id recipe (`migrated_connection_id`, `migrated_asset_id`; it can never change after the release), the filters for live old assets and old switch rows, and `migrated_rows`, which builds the connection, asset and datapoint rows of one old asset. The collector runs the pass at every start (`migrate_old_assets`) and writes a row only if no row with its key exists.
- `adapter.py` — the protocol seam: `ProtocolAdapter` (`create_session(connection)`, `format_value`, `make_entry`, `discover_datapoints`), `ProtocolSession` (`read_values(assets)`, default `stream` = poll loop; push protocols override), `DatapointsChanged`.
- `demo.py` — `DemoSignal`: per-datapoint synthetic values for demo mode, a mean-reverting random walk around the resolved row's `demo_value`/`demo_variance` (booleans rest in a state and blip out of it), one walk per asset and datapoint. Values are in **engineering units** — adapters must not `scale` them. State lives in the instance, so it is one per session (`ProtocolSession.demo_signal`), never one per cycle.
- `storable.py` — `storable(value)`: repairs values the platform cannot carry (lone surrogates, non-finite floats, out-of-range integers, unknown types) so no row can block the shared write buffer; used by `_send`, the resolved rows and `emit_error`.
- `errors.py` — typed error hierarchy. All reportable failures are `CollectorError` subclasses carrying a technical message plus an operator-facing `user_message`. `DatapointsChanged` is deliberately NOT a `CollectorError` — it is a control signal for datapoint re-discovery, so `except CollectorError` must never swallow it.
- `data-template.yml` — canonical core table schema every app's own template must include.

Semantics worth knowing when editing behavior (details in ARCHITECTURE.md): a gateway serves the connections whose `gateway_id` is its device key and the assets on them; `connections.enabled` and `asset_instances.enabled` are null-safe pause switches (only explicit `false` pauses), and a datapoint's `collect` is its null-safe switch (only explicit `false` leaves it out of what the session reads; the resolved row holds true or false); measurements rows (`asset_id`, `asset_name`, `gateway_id`, `data`) are full snapshots unless the resolved row's `change_detection` opts a datapoint into changes-only; `resolved_datapoints` rows are written only when they change; a deleted asset gets `deleted: true` rows, an asset that moves to another gateway is dropped without a write; `gateway_settings.store_data=false` means forward-only (config reads and the registration row stay live, no data writes); the registration row is `{tsp, gateway_id, gateway_name, info, url, deleted: False}` plus `gateway_extra`, with nothing echoed; secrets never go into tables.
