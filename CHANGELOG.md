# Changelog

Releases of `ironflock-collector-core`. A release is a `vX.Y.Z` tag of this
repository; collector apps pin a tag. Versions before 4.0.0 are described by
their tags and commit messages only.

## Unreleased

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
