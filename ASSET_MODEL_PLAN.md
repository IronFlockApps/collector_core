# Asset model plan: collector_core's part

Decided by Marko on 2026-12-04. Taken over on 2026-12-07 from the Claude Doc
[Implementation plan: Industrial Collector](https://claude.ai/artifact/QnDNLaPNiajtKp58o97WD8).
The Industrial Collector's part, the reasons, the presets, the milestones and
the phases and work packages for all affected repositories are in
`plc_collector/ASSET_MODEL_PLAN.md`. The Industrial Collector owns the data
model; collector_core carries it as the contract for every collector.

The plan gives every collected machine a type with inheritance and a plant
location: in collector_core first, and in the Industrial Collector as the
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

Decided on 2026-12-04. It replaces the four-table proposal of 2026-12-03
(with `type_signals` and `type_status_codes`). The tables need not stay
compatible: existing Industrial Collector installs are migrated (decided
2026-12-07; see "Migration of existing installs" in
`plc_collector/ASSET_MODEL_PLAN.md`).

An asset type is a class and an asset is an instance of it. The frontend owns
the definition and the backend owns the resolved result: the two meet only
through tables.

| Level | Tables | Owner | Says |
| --- | --- | --- | --- |
| Class | `asset_types`, `asset_type_datapoints` | Frontend | What a kind of machine has. A type holds only what it adds or changes against its parent. |
| Instance, as configured | `connections`, `assets`, `datapoint_settings` | Frontend | This controller is reached here. This machine is of this type, sits on this connection, stands there and deviates in these points. |
| Instance, resolved | `datapoints` | Backend | The complete, concrete datapoint list of this machine. |

| Table | Owner | Key | Holds |
| --- | --- | --- | --- |
| `asset_types` | Frontend | asset_type_id | name, parent_type_id, description |
| `asset_type_datapoints` | Frontend | asset_type_id, datapoint_id | name, unit, data type, scale, semantic, values, address and the other protocol keys; an address may contain placeholders |
| `connections` | Frontend | connection_id | name, gateway_id, protocol, endpoint, security, polling, configured_by |
| `assets` | Frontend | asset_id | name, asset_type_id, parent_asset_id (optional), connection_id (optional), address_params, site, area, line, cell, description |
| `datapoint_settings` | Frontend | asset_id, datapoint_id | this machine's deviations from its type, next to today's switches and demo values |
| `datapoints` | Backend | asset_id, datapoint_id | the resolved list: every key of the type datapoint, after inheritance, address parameters and deviations |

`measurements` and `assetstatus` name the asset by `asset_id` instead of
gateway and name. `gateway_registry` and `gateway_settings` stay as they are.

- **The resolved list is output only.** No user and no app edits
  `datapoints`. A change goes into the type or the machine's settings, and the
  backend writes the list again.
- **Addresses belong to the type.** Machines of one model share their register
  map or node IDs. The connection is a record of its own, and what differs per
  machine in an address is a parameter of the asset. A different address on
  one machine is a deviation in `datapoint_settings`.
- **Value meanings are a key of the datapoint.** An optional `values` map says
  what each value of a coded datapoint means. There is no table for status
  codes.
- **No standard state list.** States are stored as the preset or the user
  gives them. A consuming app decides in its own tables what a state means for
  it.
- **What consumers read.** Other apps may read frontend tables. They read
  `assets` for type and location and `datapoints` for everything about a
  signal, and they never resolve inheritance. The asset id becomes the common
  key for other apps, and the signal source in the cornerstones has to follow.
- **Terms.** Datapoint, asset and asset type are the names in tables, code and
  texts. Store texts say "datapoints (tags)" once. The ISA-95 terms go into the
  documentation: equipment class, equipment class property, equipment,
  equipment property.

Further decisions of 2026-12-04:

- **Assets without a type.** An asset may exist without a type. Its datapoints
  are then defined on the asset itself.
- **Scope of types.** Types belong to one collector installation. They are not
  shared between collectors or between projects.
- **Defining base.** The asset structure of the Industrial Collector is the
  base for consuming apps. They consume its tables, and they may also define
  assets of their own.
- **Editing.** Types are edited as YAML and through the assistant.
- **Presets.** Preset rows are marked and cannot be edited.
- **Names.** The column names `asset_id`, `asset_type_id`, `connection_id`,
  `parent_asset_id` and `address_params` and the key values are confirmed.

## Connections and assets

A connection is an entity of its own and can serve several assets. The chain
is gateway, connection, asset, datapoint.

- **Why:** meters on one Modbus RTU line share one serial port, small
  controllers accept only a few clients, and one connection lets the collector
  combine the reads of all its machines.
- **Address parameters:** an asset carries a few named parameters, and the
  addresses of its type refer to them as placeholders. The backend fills them
  in when it resolves. Typical parameters: the data block per machine on a
  shared PLC, the unit ID on a Modbus bus, the port on an IO-Link master, the
  machine name in an OPC UA path or an MQTT topic.
- **Identity:** every id is generated, and a name is a label that can change.
  This holds for assets, connections, asset types and datapoints. An asset
  reaches its gateway through its connection, so it can be renamed, moved to
  another connection or put on a replacement gateway and keep its readings.
- **Status:** `assetstatus` stays per asset. When a connection drops, the
  gateway sets all of its assets offline.
- **The simple case:** for one machine on one controller, the board and the
  assistant create the connection and the asset in one step.

Two identical packers on one line PLC, each with its own data block:

| | packer-01 | packer-02 |
| --- | --- | --- |
| asset_type | packer_p200 | packer_p200 |
| connection_name | line1_plc | line1_plc |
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
- **Location sits on the top asset.** Children leave it empty and take their
  parent's.
- **No automatic machine state.** The machine's state is its own state
  datapoint if it has one. Deriving it from the parts is for the consuming app.
- **Across collector apps:** each collector owns its `assets` table. A parent
  id may point into another collector's table, and only an app that consumes
  both collectors sees the whole tree.
- **No cycles:** the board refuses a parent that is the asset itself or one of
  its descendants.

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
The backend writes four rows per machine into `datapoints`: state with the
values 0 to 4, carton_count, speed and glue_temp. A reading of state 4 on
packer-02 is stored as 4 in `measurements`. An app reads its meaning from the
`values` of that machine's state row in `datapoints`.

## Required changes in collector_core

A breaking release; every collector re-pins to it. Existing Industrial
Collector installs are migrated; see "Migration of existing installs" in
`plc_collector/ASSET_MODEL_PLAN.md`.

- **New frontend tables:** `asset_types`, `asset_type_datapoints` and
  `connections` in the data template, written by the board and the assistant
  through config_core.
- **Asset columns:** `assets` gains `asset_id` as its key, with `asset_name`
  as a changeable label, and `asset_type_id`, `connection_id`,
  `parent_asset_id`, `address_params`, `site`, `area`, `line`, `cell` and
  `description`. Every table that names an asset uses `asset_id`:
  `measurements`, `datapoints`, `datapoint_settings` and `assetstatus`.
  Connections and asset types get generated ids in the same way. Preset rows
  ship with their ids, so a preset type has the same id on every installation.
  The connection settings move to `connections`. `assets.datapoint_spec` is
  removed, because the datapoint definition moves to the type.
- **Datapoint keys:** one row per datapoint in `asset_type_datapoints`. The
  core owns name, unit, data type, scale, semantic and values. The address and
  the other protocol keys stay protocol-defined, and the core passes them
  through unparsed, as it does with `datapoint_spec` today.
- **Value map:** a new optional key `values` on a datapoint maps a value to
  the state name the preset or the user gives. `measurements` keeps the raw
  value.
- **Resolver:** the backend on the gateway walks the parent chain of the
  asset's type, if it has one, and merges by datapoint. A derived type adds
  datapoints and overrides single keys, and `values` merge per value. Then the
  asset's address parameters are filled in, the machine's
  `datapoint_settings` are applied and the result is written to `datapoints`.
- **Address parameters:** a placeholder such as `{db}` in an address is
  replaced as plain text, so the core still does not parse protocol addresses.
- **Triggers:** the resolver runs again when a type, a type datapoint, an
  asset or a setting changes. A change to a type reaches every asset of that
  type and of the types derived from it.
- **Errors:** a missing parent, a cycle or a missing address parameter leaves
  the last resolved list in place and is reported on the asset.
- **Deviations per machine:** `datapoint_settings` holds an asset's own
  datapoint rows. For an asset with a type they override single keys or add
  datapoints. For an asset without a type they are its whole list. Typical
  deviations: switched off, a different address, a different values map.
- **Presets:** a preset is a set of rows for the two type tables. The rows
  carry the preset's name and version, so a newer preset can replace them
  without touching the customer's derived types. Preset rows cannot be
  edited; a customer changes one by deriving a type.
- **Collection:** the collector opens one session per connection and reads
  the resolved `datapoints` rows of all assets on it, no longer an asset's own
  spec.
- **Status:** `assetstatus` stays per asset. A dropped connection sets all of
  its assets offline.

## Affected apps

Checked on 2026-12-07 in the ironflock-apps workspace. The milestones in
`plc_collector/ASSET_MODEL_PLAN.md` say when each one moves.

**Collectors on collector_core.** The release is breaking, so each one
adopts the new tables (`asset_id`, `connections`, types) when it re-pins, and
each one with installs in production needs a migration like the Industrial
Collector's.

| App | Pinned core | Moves in |
| --- | --- | --- |
| Industrial Collector (plc_collector) | 3.0.1 | M1 to M3 |
| IO-Link, MTConnect, BACnet, MQTT, REST Collector | 3.0.1 | M4 |
| TRUMPF QDS | 3.0.1 | M4 |

The Modbus Collector (core 2.9.1) retires and does not move. The CAN Collector
is a plan only and starts on the new model.

**config_core.** Its asset tools (`register_asset_tools`) are what every
collector's assistant and board forms write assets with. They are built on
today's shape: the `assets` and `assetstatus` tables, the parameter
`asset_name`, the topics `app_assets.*`. They need tools for connections,
asset types and assets keyed by `asset_id` before the Industrial Collector can
move, so they are part of M1.

**Data Relay.** It pins collector_core 3.0.1 but uses only its error class,
and its own tables stay as they are. What changes is what it sends: its
streams relay a collector's `measurements` (for example `PLCCollector` /
`measurements`). When rows carry `asset_id` instead of `gateway_id` and
`asset_name`, the external systems that receive them (ERP, MES, SCADA) get a
different payload. It has to be ready when the Industrial Collector moves
(M1).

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

The data model is decided. These points remain:

- An asset's own datapoint rows live in `datapoint_settings`, also for an
  asset without a type; to be checked against the table as built.
- Which datapoint keys the core owns and which stay protocol-defined.
- Address parameters as `{name}` placeholders that the core replaces as plain
  text.
- How collectors that discover their datapoints (IO-Link, MQTT, BACnet) fill
  the datapoint list of an asset without a type.
- How assets of the other collectors attach to the Industrial Collector's
  asset structure.
- Types that define their parts, so that creating a machine creates its
  assets: left out for now.
- How a machine builder ships a type to another installation, and how a new
  type version reaches machines already in the field.
- Data Relay: map the new rows to the old payload for existing consumers, or
  send the new shape and have customers adapt.
