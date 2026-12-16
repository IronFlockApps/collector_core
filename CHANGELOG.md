# Changelog

Releases of `ironflock-collector-core`. A release is a `vX.Y.Z` tag of this
repository; collector apps pin a tag. Versions before 4.0.0 are described by
their tags and commit messages only.

## 5.4.0 (2026-12-16)

A MINOR change: a switch per datapoint, `collect`. An app that does not
write it collects as on 5.3.0.

### Added

- The datapoint column `collect` (boolean) on `asset_type_datapoints`,
  `asset_datapoints` and `resolved_datapoints`, and in `DATAPOINT_COLUMNS`.
  Only an explicit false leaves a datapoint out: the session's assets
  provider does not hand it over, and a value a push protocol delivers for
  it is not written. It merges like the other datapoint columns (type, then
  discovered, then the asset's own row), so an adapter can discover a
  datapoint as not collected and a user's row switches it on. The resolved
  row always holds true or false, so a board can show it as a switch.
- `resolver.collects(row)`: the null-safe reading of the column.

### Upgrading

- Copy the three `collect` columns into the app's `data-template.yml`
  before re-pinning: the gateway writes `collect` into `resolved_datapoints`.
- Every resolved row gains the column, so each is written once after the
  update.
- The migration does not carry v3's `enabled` over (decision C3 stands); an
  app's `migrate_asset` hook may return a datapoint with `collect: false`.

## 5.3.0 (2026-12-11)

A MINOR change: an adapter can have one asset discovered again while its
session stays open. Nothing changes for an app that does not call it.

### Added

- `Collector.request_discovery(asset_id)`. Discovers one running asset
  again in the background, under the connection's lock like every other
  discovery, and applies the result with a reconcile pass, so the session's
  assets provider returns the new list from its next call on; the
  connection's task is not restarted. Returns at once, True when a
  discovery is started or already asked for, False when there is nothing
  to discover (the adapter does not discover; the asset is unknown,
  deleted, paused, not on a running connection of this gateway, or in demo
  mode and the adapter does not discover demo connections). Requests
  coalesce: asked again before the adapter is asked, the asset is
  discovered once; asked again while the adapter is being asked, once more
  after it. Pausing, moving or deleting the asset cancels it. A failure
  keeps the list found before and shows in `resolve_detail`; ask again to
  retry. Never raises. Needed by the MQTT Collector, whose session ended
  with `DatapointsChanged` - one reconnect, and in client mode with a
  non-persistent session lost messages - for every window in which a new
  topic appeared.

## 5.2.0 (2026-12-10)

A MINOR change: address parameters can be written as users type them, and
an app can have every gateway refresh its transforms after rows of other
gateways. An asset whose `address_params` is a JSON object, or empty,
resolves exactly as on 5.1.0, and an app that does not pass the new
argument refreshes as on 5.1.0.

### Added

- `parse_address_params(value)`, `format_address_params(params)` and
  `AddressParamsError` (in `collector_core.resolver`, exported). An asset's
  `address_params` is read from either form: text such as `db=11, unit=3`
  (pairs separated by commas, semicolons or line breaks; a value in quotes
  is kept as it is; a number without a leading zero is a number; names in
  lower case) or a JSON object, as before. `format_address_params` writes
  a dict back as that text. config_core mirrors the rule, so the board, the
  config tools and the gateway read the same text the same way. Needed by
  the Industrial Collector, whose board took a JSON object that users had
  to type with braces and quotes.

- `Collector(refresh_for_other_gateways=False)`. With `True`, a newer row
  of `connections`, `asset_instances` or `asset_datapoints` that concerns
  another gateway also refreshes the transforms mapped to its table (the
  row is kept or dropped as before, and nothing is reconciled for it). A
  board that lists every gateway's connections or assets then shows a
  save for an offline gateway at once while any gateway of the app is
  online, instead of at the transform's schedule tick. Off by default, so
  an app that does not pass it refreshes as on 5.1.0. Needed by the
  Industrial Collector, whose connections table reads a transform.

### Changed

- `resolver.address_params(asset)` reads the text form and raises
  `AddressParamsError` (a `ResolveError` and a `ValueError`) for a value
  that is neither form, where it returned `{}`. Inside the core: `resolve`
  catches it; a list whose addresses need a placeholder fails with "The
  address parameters cannot be read: ..." (the previous list stays in use,
  as for any placeholder without a value), and a list without placeholders
  is collected with that sentence in `resolve_detail`. Discovery takes such
  an asset's parameters as none. An adapter that calls `address_params`
  itself and wants the old answer catches `AddressParamsError`. Text that
  earlier versions took as no parameters (`db=11`) now fills the
  placeholders, which is the intent of whoever wrote it.

## 5.1.0 (2026-12-10)

A minor release: an adapter that sets none of the new attributes behaves as
on 5.0.0, apart from the two changes named under "Changed" (a renamed
connection keeps its session, and the wording of one toast).

### Added (a MINOR change: nothing changes for an adapter that does not use it)

- `ProtocolAdapter.discovers_demo_connections` (class attribute, default
  `False`). An adapter that sets it to `True` has its `discover_datapoints`
  called for connections in demo mode too: when an asset starts to run,
  when the connection row changes (so switching demo mode on or off
  discovers again), after `DatapointsChanged` raised by `demo_values`, and
  when a failed discovery is retried at the start of a demo session. The
  adapter answers without a device, from what its demo mode replays. An
  adapter that does not set it is never asked in demo mode, as in 5.0.0.
  Needed by the MTConnect Collector, whose demo machines replay a bundled
  Haas probe: without it a demo asset could get its DataItems only from
  rows written for it (a type or its own rows).
- The asset of a connection saved on the board (`collector_core/board_assets.py`).
  An adapter that sets `board_asset_namespace` (a `uuid.UUID`) has the core
  write, once, the asset of each live connection of its gateway whose first
  row the board wrote and on which no asset has ever been: id
  `uuid5(namespace, connection_id)` (`board_asset_id`, exported),
  `configured_by: discovery`. `ProtocolAdapter.board_asset(connection)`
  says what the asset is (its columns) or `None` for none; the default
  names it like the connection. Triggered by the core's subscription to
  `connections` and once at start (`Collector.follow_board_assets`, called
  by `run` after the first reconcile pass). `asset_noun` words its texts.
  Replaces the MTConnect Collector's `machine_asset.py` and the IO-Link
  Collector's `master_asset.py`, with the same ids when they pass their
  namespaces.
- `ProtocolAdapter.label_connections_by_assets` (default `False`): log lines
  and toasts name a connection by its live assets' names, so a renamed
  machine is not shown under its old connection name, and the toasts read
  `'Mill 7' is not responding.` / `… is back online.`.
- `ProtocolAdapter.board_asset_beside_others` (default `False`: any asset
  that is or ever was on a connection says it has its asset, as before).
  `True`, for an adapter whose `board_asset` answers only for the
  connections a form marked: only the asset with the derived id counts, so
  the asset is added also next to an asset that was put on the connection
  while the gateway was offline, and the machine the user saved is not
  lost. Connections the assistant or the migration wrote still get none.

### Changed

- A `connections` row that differs from the row in force in its `name`
  alone (next to `configured_by` and the platform's stamps) no longer
  restarts the connection's session and no longer discovers its assets
  again, whoever wrote it. The session's row takes the new name. A row
  saved again without a change, and a rename with any other change,
  restart the session as before.
- Texts users read, with `label_connections_by_assets`: none speaks of a
  connection any more. The start toast of a gateway with nothing to read
  ("No machine configured yet — add a machine to start collecting."), the
  two migration toasts, and the `asset_status.detail` of an asset whose
  connection was deleted, that has no connection or that was deleted use
  `asset_noun`. Without the switch every text is as it was.
- The toast after an outage of the platform link begins "The link to the
  platform is back —" in place of "Connection restored —", in every app.
- `tests/fakes.py`: the fake platform stores a partial row of an entity
  table as the platform does (columns left out keep their value).

### Changed (descriptions only, no code and no column)

- `data-template.yml` and `ARCHITECTURE.md` say how a preset's own types and
  a user's copies of them differ (config_core 3.2, plc_collector WP-5.1):
  both carry `preset` and `preset_version`; a preset's own type is the one
  the app loaded (`configured_by: preset`) and is not edited, a copy
  (`configured_by` board or agent) records the preset and the version it
  was copied from. `configured_by` names the value `preset`. An app that
  re-pins copies the descriptions of `asset_types` and
  `asset_type_datapoints` into its own template.
- The same documents name who loads a preset: the app on the gateway, at
  start, all presets it ships (decided 2026-12-09). It is the one case in
  which a gateway writes `asset_types` and `asset_type_datapoints`; the core
  itself still writes neither.
- `data-template.yml`: the description of `asset_instances` and of its
  `connection_id` no longer speak of parts and of assets inside other
  assets; 5.0.0 removed both and left these two texts behind.

## 5.0.0 (2026-12-08)

A breaking release for the table contract: two columns of 4.0.0 are removed.
No app released on 4.0.0, so no installed table has them. An app that
re-pins from 4.0.0 removes the two columns from its `data-template.yml`;
nothing else changes for it.

### Added

- `migrate_asset` may return `left_out` next to `connection` and
  `datapoints`: a list of texts (or one text) that say what of the old row
  the app did not carry over and why, for example an entry of the old spec
  that the old version skipped, or a spec it could not read. The core
  reports them with the asset's name, once, when it writes the asset's rows,
  in the same message as the datapoints it leaves out itself. Without the
  key nothing changes.

### Removed

- Type inheritance and the asset tree. The columns `asset_types.parent_type_id`
  and `asset_instances.parent_asset_id` leave the table contract; 4.0.0
  defined them and never read them. A type holds its whole datapoint list
  and does not derive from another type, and an asset does not contain other
  assets. Classes with inheritance and the structure of machines and plants
  belong to a master data app, which can write flat types into a collector.
  An app that copied the 4.0.0 tables removes the two columns from its
  `data-template.yml`.
- `resolver.type_chain`. `resolver.live_type` checks an asset's type, and
  `resolver.type_datapoints_of` takes one type id.

## 4.0.0 (2026-12-07)

A breaking release: the asset model replaces the model of v3, in which one
row of `assets` was one connection, keyed by `gateway_id` and `asset_name`.
[README.md](README.md#migrating-from-v3) has the steps for an app that
re-pins; [ARCHITECTURE.md](ARCHITECTURE.md) has the contract.

### Added

- Seven tables next to the tables of v3: `asset_types`,
  `asset_type_datapoints`, `connections`, `asset_instances` and
  `asset_datapoints`, written by the board and the AI assistant, and
  `resolved_datapoints` and `asset_status`, written by the gateway.
  `measurements` rows carry `asset_id` next to `gateway_id` and `asset_name`.
- Asset types: an asset of a type gets the type's datapoints. The asset's
  own rows in `asset_datapoints` override them, or add datapoints.
- Address parameters: a placeholder `{name}` in a datapoint's `address`, or
  in a text value of its `protocol` column, takes its value from the asset's
  `address_params`. So machines of one type on one controller share their
  datapoint list.
- The resolver: the gateway builds each asset's complete datapoint list from
  its type, from discovery and from its own rows, and writes it to
  `resolved_datapoints` with `source` (`type`, `discovered` or `asset`). A
  list that cannot be built keeps the last one and reports the reason in
  `asset_status.resolve_detail`.
- Discovery through the optional `ProtocolAdapter.discover_datapoints(connection,
  asset)`, capped at 500 datapoints per asset.
- One session and one task per connection, which reads all running assets
  of the connection. A session can report the failure of one asset alone.
- The migration of installs on v3: at every start a gateway carries over its
  own live rows of `assets` to a connection, an asset and the asset's
  datapoint rows, with `configured_by: "migration"`. The app says how, in
  `ProtocolAdapter.migrate_asset(old_asset)`. The ids are derived from the
  app's name, the gateway's id and the asset's name;
  `migrated_connection_id` and `migrated_asset_id` compute them.
- `Collector(app_name=...)`, needed by the migration.
- Demo mode for assets of a type: a type's datapoints carry `demo_value` and
  `demo_variance`, and every asset of the type on a demo connection wanders
  on its own.
- `gateway_registry.info.collector_core`: the version of this package on the
  gateway. A gateway still on v3 does not write the key.

### Changed

- `ProtocolAdapter.create_session` takes the `connections` row, not an asset.
- `ProtocolSession.read_values(assets)` takes
  `[{"asset": row, "datapoints": [resolved rows]}]` and returns
  `{asset_id: {datapoint_id: raw}}`. `stream(assets_provider, interval)`
  yields the same shape.
- A datapoint given to the adapter is its row of `resolved_datapoints`:
  `datapoint_id` and `unit`, not `id` and `units`. The entry in
  `measurements.data` keeps the key `units`.
- `collect_interval` and `demo_mode` are settings of the connection.
  `enabled` is a setting of the connection and of the asset.
- `change_detection` is a column of `asset_datapoints`.
- Gateways on 4.0 write the state of an asset to `asset_status`, not to
  `assetstatus`. Transforms and boards that read `assetstatus` have to be
  pointed at `asset_status`.

### Removed

- `ProtocolAdapter.prepare_datapoints`, `DatapointStore` and
  `resolve_each_cycle`. The core owns the datapoint list.
- The switch `enabled` per datapoint. The migration carries a datapoint that
  was switched off over like any other, and it is collected from then on; a
  user deletes it from the asset if it is not wanted.
- The spec column `datapoint_spec` has no successor: its datapoints become
  rows of `asset_datapoints` or of a type.

### Unchanged

- The tables `assets`, `datapoints`, `datapoint_settings` and `assetstatus`
  stay in every app's template with their keys and columns, because IronFlock
  fixes a table's entity key with the first release that contains the table.
  Gateways on 4.0 do not write them and read them only in the migration.
- `gateway_registry`, `gateway_settings`, the outbound buffer, the
  keep-alive of the gateway's rows, the refreshing of transforms and the
  remote-access URLs work as in v3.
- The minimum SDK versions: `ironflock >= 1.10.0`, `>= 1.11.0` for
  `refresh_transforms`, `>= 1.11.1` for `ports` in a development run.

### Mixed versions

An update of an app changes its tables and its board for the whole project
at once, but each gateway only when it is online. A gateway still on v3 keeps
collecting on the old tables, and its readings carry no `asset_id`. It
migrates its assets when it starts on 4.0. The asset keeps its name, so a
filter on `gateway_id` and `asset_name` finds its readings from before and
after.
