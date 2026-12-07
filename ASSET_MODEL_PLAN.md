# Asset model plan: collector_core's part

Decided by Marko on 2026-12-04. Taken over on 2026-12-07 from the Claude Doc
[Implementation plan: Industrial Collector](https://claude.ai/artifact/QnDNLaPNiajtKp58o97WD8).
The Industrial Collector's part, the reasons, the presets, the milestones and
the phases and work packages for all affected repositories are in
`plc_collector/ASSET_MODEL_PLAN.md`. The Industrial Collector owns the data
model; collector_core carries it as the contract for every collector.

The plan gives every collected machine a type with inheritance: in
collector_core first, and in the Industrial Collector as the
first app to use it. It follows the
[portfolio cornerstones](https://claude.ai/artifact/SB17oB7bJc863vaTb7Xsjg)
("Collector asset model and ISA-95 terms").

## M0 findings: collector_core v3.0.1

collector_core already has an asset record, so much of M1 exists; what is
missing is location, description and type. Read on 2026-12-03 from
collector_core v3.0.1 (README, `ARCHITECTURE.md`, `data-template.yml`) and the
Industrial Collector, which pins v3.0.1.

| Table | Writer | Identity | What it means for this plan |
| --- | --- | --- | --- |
| `assets` | the board and the AI assistant (config_core); the core only reads it | gateway_id, asset_name | Already one row per asset. Location, description and type would be new optional columns here. |
| `datapoints` | the gateway (catalog) | gateway_id, asset_name, datapoint_id | Holds name and units per signal. The Industrial Collector adds `semantic` here as an app column. |
| `datapoint_settings` | the board and the AI assistant | gateway_id, asset_name, datapoint_id | Per-signal switches and demo values; where asset overrides of a type would fit. |
| `measurements` | the gateway | append-only | Already carries asset_name and gateway_id, so readings can be joined to an asset today. |
| `assetstatus` | the gateway | gateway_id, asset_name | online, offline, paused per asset. |
| `gateway_registry`, `gateway_settings` | the gateway, the board | gateway_id | Unchanged by this plan. |

- **Where the asset name lives:** in `assets.asset_name`, with `gateway_id`
  the gateway's device key. In the Industrial Collector one asset is one
  connection.
- **Datapoint lists:** `assets.datapoint_spec` is a protocol-defined text; the
  core never parses it. A type's addresses are therefore protocol code, while
  its logical signals (name, unit, meaning, status codes) can live in the core.
- **One writer per table:** the core never writes `assets`. Location and type
  would be written by the board and the assistant, and the core reads a type
  only if it resolves datapoints from it (M2).
- **Compatibility:** adding optional columns is a minor release under the
  repository's semver rules. (Superseded: the decided model below is a
  breaking release.)
- **Other collectors and consumers:** see [Affected apps](#affected-apps).

## Data model

Decided on 2026-12-04; the tables were named and the open points settled on
2026-12-07 (D1 to D13 in `plc_collector/ASSET_MODEL_DECISIONS.md`, which has
the facts and reasons). Existing installs are migrated; see "Migration of
existing installs" in `plc_collector/ASSET_MODEL_PLAN.md`.

An asset type is a class and an asset is an instance of it. The frontend owns
the definition and the backend owns the resolved result: the two meet only
through tables.

**New tables next to the old ones (D1).** IronFlock refuses to change the
entity key of a released table, and rows are never rewritten. So the tables
that would change their key are new tables under new names, and today's
`assets`, `datapoints`, `datapoint_settings` and `assetstatus` stay in every
template unchanged, as `gateways` did in 3.0.1. After the migration nothing
writes them. No table is removed.

| Level | Tables | Owner | Says |
| --- | --- | --- | --- |
| Class | `asset_types`, `asset_type_datapoints` | Frontend | What a kind of machine has. A type holds only what it adds or changes against its parent. |
| Instance, as configured | `connections`, `asset_instances`, `asset_datapoints` | Frontend | This controller is reached here. This machine is of this type, sits on this connection and deviates in these points. |
| Instance, resolved | `resolved_datapoints` | Backend | The complete, concrete datapoint list of this machine. |
| Readings and state | `measurements`, `asset_status` | Backend | What the machine measures and whether it is reached. |

| Table | Owner | Key | Holds |
| --- | --- | --- | --- |
| `asset_types` | Frontend | asset_type_id | name, parent_type_id, description, preset, preset_version, configured_by, deleted |
| `asset_type_datapoints` | Frontend | asset_type_id, datapoint_id | name, unit, data_type, scale, semantic, values, description, demo_value, demo_variance, address, protocol, configured_by, deleted |
| `connections` | Frontend | connection_id | name, gateway_id, collect_interval, enabled, demo_mode, configured_by, deleted; each app adds its driver, endpoint and security columns |
| `asset_instances` | Frontend | asset_id | name, asset_type_id (optional), parent_asset_id (optional), connection_id (optional), address_params, description, enabled, configured_by, deleted |
| `asset_datapoints` | Frontend | asset_id, datapoint_id | what this machine says about a datapoint: the columns of `asset_type_datapoints`, plus change_detection |
| `resolved_datapoints` | Backend | asset_id, datapoint_id | the resolved list: every datapoint column after inheritance, address parameters and deviations, plus change_detection, source, gateway_id, connection_id, deleted |
| `asset_status` | Backend | asset_id | asset_name, gateway_id, connection_id, status, detail, resolve_detail, deleted |
| `measurements` | Backend | append-only | as today, plus asset_id; gateway_id and asset_name stay |

`gateway_registry` and `gateway_settings` stay as they are.

The tables are written out, column by column, in
`collector_core/data-template.yml` (the contract for every collector, WP-0.2)
and in the Industrial Collector's `.ironflock/data-template.yml` and
`design/entities.md`, which define the model. Details settled while writing
them are C1 to C9 in `plc_collector/ASSET_MODEL_DECISIONS.md`, confirmed by
Marko on 2026-12-07:

- **Connection or asset.** `collect_interval` and `demo_mode` are on the
  connection, `enabled` on both; an asset is collected when both run.
- **No gateway on the asset.** An asset refers only to its connection. The
  tables the gateway writes carry `gateway_id` and `connection_id` as facts of
  the moment the row was written.
- **No switch per datapoint.** A connection and an asset can be paused; a
  single datapoint cannot. Today's `datapoint_settings.enabled` has no
  successor. The migration carries over a datapoint that is switched off
  like any other, so it is collected from then on.
- **The resolver reports in `asset_status.resolve_detail`**; `status` and
  `detail` stay about reaching the device.
- **No protocol column in the core.** The column that picks a driver is the
  app's own (`driver` in the Industrial Collector).
- **Retention.** Tables users write never age out; `resolved_datapoints` and
  `asset_status` drop rows after 3 months and the gateway rewrites the latest
  rows it owns, as today.
- **`measurements.data` is unchanged**, including its key `units`.

- **The resolved list is output only.** No user and no app edits
  `resolved_datapoints`. A change goes into the type or the machine's own
  rows, and the backend writes the list again.
- **Three levels, one shape (D2).** `asset_type_datapoints` is the class,
  `asset_datapoints` the instance as configured, `resolved_datapoints` the
  instance resolved. `asset_datapoints` replaces `datapoint_settings`: an
  empty column means "as the type says"; for an asset without a type the rows
  are its whole list. A single datapoint cannot be switched off (C3).
- **Datapoint keys (D3).** The core defines and merges `datapoint_id`, `name`,
  `unit`, `data_type`, `scale`, `semantic`, `values`, `description`,
  `demo_value`, `demo_variance` and `address`. `address` is text whose meaning
  the protocol defines. Every other protocol key sits in the JSON column
  `protocol` (for Modbus `invert`, `word_order`, `byte_order`) and merges per
  key. The driver decodes and scales; the core only carries the keys.
- **Addresses belong to the type.** Machines of one model share their register
  map or node IDs. The connection is a record of its own, and what differs per
  machine in an address is a parameter of the asset. A different address on
  one machine is a deviation in `asset_datapoints`.
- **Value meanings are a key of the datapoint.** An optional `values` map says
  what each value of a coded datapoint means. There is no table for status
  codes.
- **No standard state list.** States are stored as the preset or the user
  gives them. A consuming app decides in its own tables what a state means for
  it.
- **What consumers read.** Other apps may read frontend tables. They read
  `asset_instances` for the type and `resolved_datapoints` for
  everything about a signal, and they never resolve inheritance. The asset id
  becomes the common key for other apps, and the signal source in the
  cornerstones has to follow.
- **Terms.** Datapoint, asset and asset type are the names in tables, code and
  texts. Store texts say "datapoints (tags)" once. The ISA-95 terms go into
  the documentation:
  equipment class, equipment class property, equipment, equipment property.

Further decisions of 2026-12-04:

- **Assets without a type.** An asset may exist without a type. Its datapoints
  are then its own rows in `asset_datapoints`, or what the collector discovers
  (see below).
- **Scope of types.** Types belong to one collector installation. They are not
  shared between collectors or between projects.
- **Defining base.** The asset structure of the Industrial Collector is the
  base for consuming apps. They consume its tables, and they may also define
  assets of their own.
- **Editing.** Types are edited as YAML and through the assistant.
- **Presets.** Preset rows are marked and cannot be edited.

## Ids (D5)

Every id is generated and a name is a label that can change.

- **Assets, connections, asset types:** UUIDs, generated by
  the "New" form or the assistant.
- **Rows the migration writes:** a name-based UUID of the app, the old
  `gateway_id` and the old `asset_name`. A second run produces the same ids.
- **Presets:** fixed ids that are part of the preset, the same on every
  installation.
- **Datapoints:** a short readable id made from the name when the datapoint is
  created (`glue_temp`), unique within its type or asset and never changed
  afterwards. A type datapoint has the same id on every machine of the type.
  Readings are stored as `measurements.data = {datapoint_id: {...}}`, and
  boards and Data Relay mappings address a value by that path.

## Connections and assets

A connection is an entity of its own and can serve several assets. The chain
is gateway, connection, asset, datapoint.

- **Why:** meters on one Modbus RTU line share one serial port, small
  controllers accept only a few clients, and one connection lets the collector
  combine the reads of all its machines.
- **Address parameters (D4):** an asset carries named parameters in
  `address_params`, a JSON object of text and number values. The addresses of
  its type refer to them as `{name}` (lower-case letters, digits, underscores;
  `{{` and `}}` are literal braces). The backend replaces them as plain text
  in `address` and in the text values of `protocol`, nowhere else. There are
  no built-in parameters. Typical parameters: the data block per machine on a
  shared PLC, the unit ID on a Modbus bus, the port on an IO-Link master, the
  machine name in an OPC UA path or an MQTT topic.
- **An asset can move.** It reaches its gateway through its connection, so it
  can be renamed, moved to another connection or put on a replacement gateway
  and keep its readings.
- **Status:** `asset_status` is per asset. When a connection drops, the
  gateway sets all of its assets offline.
- **The simple case:** for one machine on one controller, the board and the
  assistant create the connection and the asset in one step.

Two identical packers on one line PLC, each with its own data block:

| | packer-01 | packer-02 |
| --- | --- | --- |
| asset_type | packer_p200 | packer_p200 |
| connection | line1_plc | line1_plc |
| address_params | db: 11 | db: 12 |
| type address of state | `DB{db}.DBW0` | `DB{db}.DBW0` |
| resolved address | `DB11.DBW0` | `DB12.DBW0` |

## Machines with several assets

A machine with several assets is itself an asset. Assets contain assets
through an optional `parent_asset_id`, and a pure bracket has no connection.

| Asset | Asset type | Parent | Connection |
| --- | --- | --- | --- |
| Dosing unit 3 | dosing_unit | | none, or its own main PLC |
| Pump A | pump_x | Dosing unit 3 | plc_a |
| Pump B | pump_x | Dosing unit 3 | plc_b |

- **One kind of reference:** other apps point to an asset id, whether it is
  the whole machine or one pump.
- **Two separate trees:** asset types form the "is a kind of" tree and assets
  the "is part of" tree. The resolver ignores the parent asset.
- **Datapoints stay with their asset.** Nothing is copied up. An app that
  wants everything about a machine reads the machine and its children.
- **No automatic machine state.** The machine's state is its own state
  datapoint if it has one. Deriving it from the parts is for the consuming app.
- **Across collector apps (D11):** each collector owns its `asset_instances`
  table. Because ids are UUIDs, a parent id may point into another collector's
  table without naming the app, and only an app that consumes both collectors
  sees the whole tree. Whether other collectors offer the Industrial
  Collector's assets as parents in their forms is decided in Phase 6.
- **No cycles:** the board refuses a parent that is the asset itself or one of
  its descendants.

## Plant structure (D12)

Left out for now, decided on 2026-12-07. An asset carries no site, area, line
or cell, and the contract has no tables or columns for them. When it is taken
up, each level is an entity and not text on an asset; who owns the entities,
the Industrial Collector or a master data app, is open. A released table can
gain columns, so the asset table can get its place later. The preparation is
kept in D12 of `plc_collector/ASSET_MODEL_DECISIONS.md`.

## Discovery (D10)

In five of the six other collectors the gateway finds datapoints the user
never wrote (an IODD, an MTConnect probe, a BACnet object list, topics and
fields seen at runtime), and in four the gateway writes asset rows today.

- **Datapoints:** discovery is a third source of the resolved list, next to
  the type and the asset's own rows. The adapter hands what it found to the
  resolver, which writes it with `source: discovered` (the other values are
  `type` and `asset`). The asset's rows in `asset_datapoints` apply on top.
  The core caps discovered datapoints per asset at 500 and reports on the
  asset when it cuts the list.
- **Assets the gateway finds:** a gateway may create an asset and its
  connection for a device it found, marked `configured_by: discovery`, and
  never changes a row afterwards. Generated logins and tokens belong in
  gateway-written tables.
- **Per app, in Phase 6:** whether an IO-Link master, an MTConnect agent or an
  MQTT broker becomes a connection with one asset per device behind it, and
  whether a discovered list can be saved as a type.

## Example: a carton packer

The type packer_p200 has the parent packer. Each type holds only its own rows
in `asset_type_datapoints`.

| asset_type | datapoint | unit | values |
| --- | --- | --- | --- |
| packer | state | | 0 stopped, 1 running, 2 idle, 3 fault |
| packer | carton_count | pcs | |
| packer | speed | cartons/min | |
| packer_p200 | state | | 4 glue heating up |
| packer_p200 | glue_temp | °C | |

The assets packer-01 and packer-02 on gateway 4711 are of type packer_p200.
The backend writes four rows per machine into `resolved_datapoints`: state
with the values 0 to 4, carton_count, speed and glue_temp. A reading of state
4 on packer-02 is stored as 4 in `measurements`. An app reads its meaning from
the `values` of that machine's state row in `resolved_datapoints`.

## Required changes in collector_core

A breaking release, 4.0; every collector re-pins to it and migrates its
installs.

- **New tables in the contract:** `asset_types`, `asset_type_datapoints`,
  `connections`, `asset_instances`, `asset_datapoints` (frontend, written by
  the board and the assistant through config_core) and `resolved_datapoints`,
  `asset_status` (backend). `measurements` gains `asset_id` and keeps
  `gateway_id` and `asset_name`, filled with the gateway of the asset's
  connection and the asset's name at the time of the reading (D6, D9).
- **Old tables:** `assets`, `datapoints`, `datapoint_settings` and
  `assetstatus` stay in the contract unchanged. The core reads them only in
  the migration.
- **Sessions per connection:** the collector opens one session per connection
  and reads the resolved datapoints of all assets on it. The protocol seam
  changes from one asset to one connection with its assets.
  `assets.datapoint_spec` has no successor: the datapoint definition is the
  type's or the asset's rows.
- **Resolver:** the backend on the gateway walks the parent chain of the
  asset's type, if it has one, and merges by datapoint. A derived type adds
  datapoints and overrides single columns; `values` merge per value and
  `protocol` per key. Discovered datapoints join as a third source. Then the
  asset's address parameters are filled in, its `asset_datapoints` rows are
  applied and the result is written to `resolved_datapoints`.
- **Triggers:** the resolver runs again when a type, a type datapoint, an
  asset or one of its datapoint rows changes. A change to a type reaches every
  asset of that type and of the types derived from it.
- **Errors:** a missing parent, a cycle or a missing address parameter leaves
  the last resolved list in place and is reported on the asset.
- **Value map:** the optional `values` on a datapoint maps a value to the
  state name the preset or the user gives. `measurements` keeps the raw value.
- **Presets:** a preset is a set of rows for the two type tables. The rows
  carry the preset's name and version, so a newer preset can replace them
  without touching the customer's derived types. Preset rows cannot be
  edited; a customer changes one by deriving a type.
- **Migration framework:** at its first start on the new version the gateway
  migrates the connections it collects from the old tables into the new ones,
  with ids derived from the old key and `configured_by: migration`. The app
  supplies the mapping of its columns.
- **Mixed versions (D7):** an update changes tables and board for the whole
  project at once, but each gateway only when it is online. A gateway on the
  old version keeps following the old tables and keeps collecting; its
  readings carry no `asset_id`. The version it writes into
  `gateway_registry.info` lets the board mark it as not updated.
- **Status:** `asset_status` is per asset. A dropped connection sets all of
  its assets offline.

### The protocol seam in 4.0

Proposed on 2026-12-07 for WP-1.1; it replaces the seam of v3
(`ARCHITECTURE.md`, "The protocol seam"). The rule behind it: the core owns
the datapoint list, the adapter owns the wire.

| v3 | 4.0 |
| --- | --- |
| `create_session(asset)`, one session and one task per asset | `create_session(connection)`, one session and one task per connection |
| `prepare_datapoints(asset, store)` returns the list and writes the catalog through `DatapointStore` | gone. The core resolves the list and writes `resolved_datapoints`. An adapter that finds datapoints on the device implements `discover_datapoints(connection, asset)` and only returns them |
| `resolve_each_cycle` | gone. The core resolves when a followed row changes, and discovers again when a session raises `DatapointsChanged` |
| `read_values(datapoints)` returns `{datapoint_id: raw}` | `read_values(assets)` returns `{asset_id: {datapoint_id: raw}}` |
| `stream(datapoints_provider, interval)` yields `(datapoints, raw)` | `stream(assets_provider, interval)` yields `{asset_id: {datapoint_id: raw}}` |
| a datapoint dict has `id`, `name`, `units` and private keys | a datapoint dict is the resolved row: `datapoint_id`, `name`, `unit`, `data_type`, `scale`, `address`, `protocol`, and the rest |
| `format_value(asset, datapoint, raw)`, `make_entry(...)` | unchanged in shape; `asset` is the `asset_instances` row. `make_entry` still writes `units` into `measurements.data` |

- **What a session gets.** `assets` is a list of
  `{"asset": <asset_instances row>, "datapoints": [<resolved rows>]}`, one
  entry per running asset of the connection. The session may combine the
  reads of all of them (one Modbus request plan for a whole RTU line).
- **One asset fails, the others do not.** In the result, an asset's value may
  be an exception instead of a dict (`{asset_id: DeviceReadError(...)}`): the
  core sets that asset offline with the error's text and keeps the others
  online. An asset missing from the result had no reading in this cycle. An
  exception raised by `read_values` or `stream` means the connection failed:
  every asset on it goes offline and the session is rebuilt after one
  interval, as in v3.
- **Demo mode.** A connection with `demo_mode` gets a session but no I/O; the
  core paces `demo_values(datapoints)` per asset, as in v3.
- **Pausing.** A paused connection has no task. A paused asset is left out of
  `assets` and gets the status `paused`.
- **Status rows.** The core writes `asset_status` per asset, with `asset_name`,
  `gateway_id` and `connection_id`.
- **What stays.** `apply_settings`, `start_background`, `demo_signal`,
  `close`, the error classes, the offline buffer, the keep-alive of rows the
  gateway owns, transform refreshes and gateway registration.
- **Order of work.** WP-1.1 builds the seam, following the new tables and the
  writes, with the list of an asset taken from its own `asset_datapoints`
  rows only. WP-1.2 adds the type, discovery and address parameters to the
  resolver. WP-1.3 adds the migration.

Built on 2026-12-07 (WP-1.1), with four differences from the proposal:

- `assets` holds only running assets that have at least one datapoint, and a
  connection has a task only while it has such an asset. There is nothing to
  read for the others.
- The provider returns the assets as they are at each call. A changed list
  does not rebuild the session; a push session calls the provider per window
  and subscribes again, or raises `DatapointsChanged`. A newer `connections`
  row always rebuilds the session.
- `DatapointsChanged` opens a new session at once, without discovery, until
  WP-1.2 wires `discover_datapoints` in. The hook is async.
- An error while the core turns one asset's reading into entries
  (`format_value`, `make_entry`) sets only that asset offline, like an
  exception as its value.

Built on 2026-12-07 (WP-1.2), with one difference from "Required changes":
the address parameters are filled in after the asset's own rows are applied,
not before, because the contract lets an `asset_datapoints` address use them
too.

Built on 2026-12-07 (WP-1.3), with three differences from "Migration
framework" above. The id recipe and the app's hook are in `ARCHITECTURE.md`,
"Migration from the tables of v3".

- The migration runs at every start, not only at the first, and keeps no
  marker. A row is written only when its table has no row with that key yet,
  so a later start writes nothing.
- The old switches are read from the table the adapter names:
  `datapoint_settings`, or `datapoints` for an app still on v2's layout
  (TRUMPF QDS).
- A switch row of a datapoint the app's mapping does not return is carried
  over only when the adapter discovers datapoints. Without discovery it
  would add a datapoint without an address to the asset.

WP-1.4 (demo mode on types) needed no code of its own: the resolver of
WP-1.2 carries `demo_value` and `demo_variance` from the type into the
resolved rows, and the session keeps one walk per asset and datapoint.
`tests/test_types.py` has the test (a demo connection with two packers of
one type), and `ARCHITECTURE.md`, "Demo mode", the description. A demo asset
needs its address parameters like any other asset of the type; without them
its list is not built.

Released as 4.0.0 on 2026-12-07 (WP-1.5): `README.md` has the steps for an
app that re-pins ("Migrating from v3"), `CHANGELOG.md` the changes.

## Affected apps

Checked on 2026-12-07 in the ironflock-apps workspace. The milestones in
`plc_collector/ASSET_MODEL_PLAN.md` say when each one moves.

**Collectors on collector_core.** The release is breaking, so each one
adds the new tables (keyed by `asset_id`, with connections and types) when it re-pins, and
each one with installs in production needs a migration like the Industrial
Collector's.

| App | Pinned core | Moves in |
| --- | --- | --- |
| Industrial Collector (plc_collector) | 3.0.1 | M1 to M3 |
| IO-Link, MTConnect, BACnet, MQTT, REST Collector | 3.0.1 | M4 |
| TRUMPF QDS | 3.0.1, but still on v2's five-table layout, with 15 further tables that carry `asset_name` | M4 |

The Modbus Collector (core 2.9.1) retires and does not move. The CAN Collector
is a plan only and starts on the new model.

**config_core.** Its asset tools (`register_asset_tools`) are what every
collector's assistant and board forms write assets with. They are built on
today's shape: the `assets` and `assetstatus` tables, the parameter
`asset_name`, the topics `app_assets.*`. They need tools for connections,
asset types and assets keyed by `asset_id` before the Industrial Collector can
move, so they are part of M1.

**Data Relay.** It pins collector_core 3.0.1 but uses only its error class,
and its own tables stay as they are. Its streams relay a collector's
`measurements` with mappings the user writes, such as `${row.asset_name}`.
Because readings keep `asset_name` and `gateway_id` (D9), existing mappings
deliver what they did. A stream that reads one of the four old tables goes
quiet after the migration and has to be pointed at the new one. A test over
the migration and the documentation are due when the Industrial Collector
moves (M1).

**Apps that read collector tables.**

- **LineOps** declares in its data template that it reads the Industrial
  Collector's tables (live machine values). Its boards bind none yet; what is
  built there uses `asset_id`.
- **Case Desk** identifies a signal source as collector app, `gateway_id` and
  `asset_name` (`source_id` in `app/casedesk/demo_context.py`). It reads the
  MQTT Collector and changes when that collector moves (M4).
- **Maintenance, Quality Inspection, Work Instructions, Stock & Material
  Flow** and **Production Planning** (through the REST Collector) are plans.
  The portfolio cornerstones already make the asset id the common key, so they
  are built on the new model.
- **Customer projects:** custom boards, alarms and transforms on the old keys
  cannot be seen from the code (an open decision in the plc_collector plan).

**Not affected:** WireGuard Easy and Sightline have tables of the same names
(`gateway_registry`, their own `assets`) but do not use collector_core.
knowledge_core only refers to the core's error hook, which this plan does not
change.

## Open decisions

The decisions of 2026-12-07 are in `plc_collector/ASSET_MODEL_DECISIONS.md`
(D1 to D13), with the facts and the options that were not taken. Still open:

- How a machine builder ships a type to another installation, and how a new
  type version reaches machines already in the field. Decided before Phase 5
  (D13).
- Per app, in Phase 6: what a connection and an asset are in each of the other
  collectors, whether a discovered list can be saved as a type, and whether
  other collectors offer the Industrial Collector's assets as parents (D10,
  D11).
- The plant structure: where an asset stands, and who owns sites, areas,
  lines and cells (D12, left out for now).
- Types that define their parts, so that creating a machine creates its
  assets: left out for now.
- A master data app for the portfolio, to whose assets a collector's assets
  could map: not part of this plan (D14). Asset Administration Shell: shelved
  (D15).
- What IronFlock does with a table that a release removes from its template.
  Until that is known, no table is removed.
