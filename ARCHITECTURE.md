# Collector Core Architecture

`collector_core` is the shared, protocol-agnostic core of the IronFlock data
collector app family (MTConnect, Modbus, BACnet, and future IO-Link, OPC UA,
Profinet collectors). It owns everything that is identical regardless of the
wire protocol; each collector app contributes only a protocol adapter and its
platform templates. The rule between the two: the core owns the datapoint
list, the adapter owns the wire.

```
┌────────────────────── collector app (per protocol) ──────────────────────┐
│ main.py            — env (DEVICE_NAME/KEY), IronFlock handle, wiring      │
│ protocols/x.py     — ProtocolAdapter + ProtocolSession implementation     │
│ .ironflock/        — data-template.yml (core contract + protocol columns) │
│                      board-template.yml (app boards)                      │
├────────────────────── collector_core (this package) ─────────────────────┤
│ Collector          — gateway registration, follows gateway_settings and  │
│                      the asset model (connections, assets, types and     │
│                      their datapoints), one task and one session per     │
│                      connection, writes resolved_datapoints,             │
│                      measurements and asset_status, store_data gating,   │
│                      transform refreshes                                  │
│ resolver           — an asset's datapoint list, pure functions over rows │
│ migration          — a gateway's v3 rows carried over to the asset model │
│ DemoSignal         — per-datapoint synthetic values for demo mode         │
│ ProtocolAdapter/ProtocolSession/DatapointsChanged — the protocol seam     │
└───────────────────────────────────────────────────────────────────────────┘

gateway ── connection ── asset ── datapoint
           (one session)  (one measurements row per cycle)
```

## Data model: the asset model

The canonical core contract ships as
[`collector_core/data-template.yml`](collector_core/data-template.yml).
Every app's own `.ironflock/data-template.yml` must provide these tables with
the core columns and may extend them with protocol-specific columns. The
Industrial Collector (plc_collector) owns the model: its `design/entities.md`
defines it, and the second block of the core template is its contract for
every collector app (`ASSET_MODEL_PLAN.md`). The file also holds the tables of
v3. This version never writes them, and reads them only to carry a gateway's
old rows over (see [The tables of v3](#the-tables-of-v3) and
[Migration from the tables of v3](#migration-from-the-tables-of-v3)).

Every table has exactly one writer. The gateway writes what it is and what it
measures; the board (and the AI assistant, through config_core) writes what
users decide. `gateway_id` is the gateway's `DEVICE_KEY` in every table.

The chain is gateway, connection, asset, datapoint. A connection is what a
gateway dials and serves one or more assets; an asset is a machine or one of
its parts; an asset type says what a kind of machine has.

| Table | Writer | Identity (latest-flag) | Core columns |
|---|---|---|---|
| `gateway_registry` | the gateway, about itself (the board writes only delete rows) | gateway_id | tsp, gateway_id, gateway_name, info (json), url (json), deleted |
| `gateway_settings` | the board | gateway_id | tsp, gateway_id, store_data, buffer_size |
| `asset_types` | the board and the AI assistant; a preset's own types (`configured_by: preset`) the app on the gateway at start | asset_type_id | tsp, asset_type_id, name, description, preset, preset_version, configured_by, deleted |
| `asset_type_datapoints` | as `asset_types` | asset_type_id, datapoint_id | tsp, asset_type_id, datapoint_id, the datapoint columns, configured_by, deleted |
| `connections` | the board and the AI assistant; the gateway once per row it creates | connection_id | tsp, connection_id, name, gateway_id, collect_interval, enabled, demo_mode, configured_by, deleted |
| `asset_instances` | the board and the AI assistant; the gateway once per row it creates | asset_id | tsp, asset_id, name, asset_type_id, connection_id, address_params (json), description, enabled, configured_by, deleted |
| `asset_datapoints` | the board and the AI assistant; the gateway once, with an asset it migrates | asset_id, datapoint_id | tsp, asset_id, datapoint_id, the datapoint columns, change_detection, configured_by, deleted |
| `resolved_datapoints` | the gateway of the asset's connection | asset_id, datapoint_id | tsp, asset_id, datapoint_id, gateway_id, connection_id, the datapoint columns, change_detection, source, deleted |
| `asset_status` | the gateway of the asset's connection | asset_id | tsp, asset_id, asset_name, gateway_id, connection_id, status, detail, resolve_detail, deleted |
| `measurements` | the gateway | — (append-only) | tsp, asset_id, asset_name, gateway_id, data (json) |

The datapoint columns are the same on all three levels: name, unit,
data_type, scale, semantic, values (json), description, demo_value,
demo_variance, address, protocol (json), collect (`collector_core.DATAPOINT_COLUMNS`).
Apps add their driver, endpoint and security columns to `connections` and
nothing to the datapoint tables: what a protocol needs per datapoint beyond
`address` goes into `protocol`.

- **Ids.** Asset types, connections and assets have generated ids (UUIDs); a
  name is a label that can change. The connections and assets the migration
  makes have ids derived from their old key (see
  [Migrated ids](#migrated-ids)). A `datapoint_id` is a short readable id
  that never changes, and readings are stored under it.
- **Three levels.** `asset_type_datapoints` is the class, `asset_datapoints`
  the instance as configured, `resolved_datapoints` the instance resolved. An
  empty column on the second level means "as the type says". Types are flat:
  a type holds its whole datapoint list and does not derive from another
  type, and an asset does not contain other assets.
- **Preset types.** A preset's own types have ids fixed by the preset and
  carry `preset` and `preset_version`; the app on the gateway loads the
  presets it ships at start (`configured_by: preset`, config_core's
  `write_preset_type`), every gateway the same rows, and nothing else changes
  them. A gateway on an older release does not roll a newer version back: the
  loader ignores an older version. A user's copy of one (`configured_by` board or agent)
  records the preset and the version it was copied from in the same two
  columns, and a newer version of the preset does not change it. The core
  reads neither column: a type resolves the same way whatever its origin.
- **The switch per datapoint is `collect`.** A connection and an asset are
  paused with `enabled`; a datapoint is left out with `collect: false`. Like
  `enabled` it is null-safe: only an explicit false leaves the datapoint out.
  It merges like the other datapoint columns, so a type can list a datapoint
  as not collected, an adapter can discover one that way (a device that
  collects only the points users select) and the asset's own row decides
  last. The resolved row always holds true or false. The session is not
  given a datapoint that is not collected, and a value a push protocol
  delivers for one is dropped. v3's `datapoint_settings.enabled` meant the
  same; the migration does not carry it over (see below).
- **Who a gateway serves.** A gateway follows the connections that name it in
  `gateway_id` and the assets on those connections. An asset has no
  `gateway_id` of its own; an asset without a connection belongs to no
  gateway and has no resolved list and no state.
- **Rows a gateway writes into the users' tables.** Only when it creates a
  connection, an asset or a migrated asset's datapoint rows: from the old
  tables at its first start on 4.0 (`configured_by: migration`), for a
  device it found (`configured_by: discovery`), or the asset of a
  connection saved on the board (`configured_by: discovery`, see
  [The asset of a connection saved on the board](#the-asset-of-a-connection-saved-on-the-board)).
  It never changes such a row afterwards. The core writes the rows of the
  migration (see
  [Migration from the tables of v3](#migration-from-the-tables-of-v3)) and
  the asset of a board-saved connection; the rows for a device an adapter
  found are the adapter's to write. A gateway never writes a row of
  `connections` after that, also not for the connection it added an asset
  to: a connection and its asset are two things users manage, and deleting
  or renaming one leaves the other as it is (decided 2026-12-10).

### The asset of a connection saved on the board

A board form saves what the user enters in one row; the gateway writes what
else belongs to it. When users create a machine with one form that saves a
`connections` row, the asset on it is written by the gateway of that
connection (since 5.1.0, opt-in, `collector_core/board_assets.py`):

- **On** when the adapter sets `board_asset_namespace` to a `uuid.UUID`;
  off (`None`, the default) the core adds no asset.
- **Which connections:** a live connection of this gateway whose first row
  says `configured_by: board` and which has not got its asset yet. A
  connection the assistant (`agent`) or the migration wrote is left alone,
  also while its asset row is still on the way, and whatever the adapter
  sets. The connection's rows (its history) decide, not the event, so a
  delete still on its way wins.
- **Which assets say it has its asset** depends on what a connection saved
  on the board means in the app (`board_asset_beside_others`):
  - `False`, the default, for the default `board_asset`: every connection
    saved on the board is one asset. Then any asset that is or ever was on
    the connection is its asset: no row of `asset_instances`, deleted ones
    included, names it, and none has the derived id. A connection that got
    its asset another way (saved in two steps by an earlier board, written
    by a tool) gets no second one. The MTConnect and IO-Link Collectors.
  - `True`, for an adapter whose `board_asset` answers only for the
    connections a form saved as an asset (a mark the form wrote) and
    `None` for all others: only the asset with the derived id counts,
    whether it exists or ever existed (deleted, or moved to another
    connection). The asset is then added also next to other assets on the
    connection. Why: such an app has other ways to put an asset on a
    connection (the Industrial Collector's "New asset" on a connection's
    page), and one of them used while the gateway was offline must not take
    the place of the machine the user saved, which would vanish. The mark
    is the user's statement; another asset on the connection says nothing
    about it. Set it only with a `board_asset` that answers `None` for
    every other connection: with the default hook it would add a second
    asset to every board connection that got its asset another way.
- **The adapter decides** per connection with `board_asset(connection)`
  (its latest row): the asset's columns (`name`, `asset_type_id`,
  `enabled`, `address_params`, …), or `None` for a connection that gets
  none, such as a bus shared by several machines. The default answers
  `{"name": connection name}`. An empty name is the connection's name.
- **The row:** `asset_id` = `uuid5(board_asset_namespace, connection_id)`
  (`board_asset_id`), so a second pass, a restart or another process writes
  the same row; `connection_id`; `configured_by: discovery`; `deleted:
  false`; `enabled: true` and `asset_type_id: ""` unless the answer says
  otherwise. Written once and never again; the core serves it at once.
- **When:** for every row of `connections` the core's subscription
  delivers, and once at start, after the first reconcile pass, for the
  connections read (saved while the gateway was offline). Nothing polls. A
  connection answered `None` is asked again with its next row.
- **Failures:** a failed read or write is reported once per connection and
  tried again with the connection's next row or at the next start. A name
  another live asset has is kept, and users are told.
- The texts name the asset with the adapter's `asset_noun` ("machine",
  "master"; default "asset").

### How users see a connection

Log lines and the toasts about a connection (`… is not responding`, `… is
back online`) name it by its `name`. An app whose users never see a
connection, one connection per asset, where users rename the asset and the
connection's name stays behind, sets `label_connections_by_assets = True`:
the core then names a connection by the names of its live assets, read at
the moment of the text, and words the toasts like an asset's (`'Mill 7' is
not responding.`). No text of the core that users read then speaks of a
connection; each has a second wording with the adapter's `asset_noun`
(plural with -s):

| Where | Users know connections | `label_connections_by_assets` |
| --- | --- | --- |
| toast of a gateway with nothing to read, at start | No connections configured yet — add a connection and an asset to start collecting. | No machine configured yet — add a machine to start collecting. |
| toast after the migration | 2 connections were carried over to the asset model. | 2 machines were carried over to the asset model. |
| toast while the migration fails | The gateway could not carry over its connections from the previous version yet; it keeps trying. | … its machines … |
| `asset_status.detail`, connection deleted | The connection was deleted. | The address settings of this machine were deleted. Delete the machine and add it again. |
| last `asset_status.detail`, asset without a connection | The asset has no connection. | The machine has no address settings. |
| last `asset_status.detail`, asset deleted | The asset was deleted. | The machine was deleted. |

The toast after an outage of the platform link reads "The link to the
platform is back — all buffered readings were delivered." in every app (it
used to begin "Connection restored", which is not about a connection of
the app).

In such an app the connection's own name is left behind; the gateway does
not write it, as it writes no row of `connections`.
- **Retention.** The tables users write have no `dropAfter`.
  `resolved_datapoints` and `asset_status` drop rows after 3 months, and the
  gateway rewrites the latest rows it owns before they age out.

### gateway_registry

The gateway registers itself first thing at startup, before its connections
are configured, with one row:
`{tsp, gateway_id, gateway_name, info, url, deleted: false}` plus the app's
`gateway_extra` columns (the core-owned columns win). `gateway_id` is the
identity; `gateway_name` is the device's `DEVICE_NAME` as a plain value, so a
renamed device stays the same gateway. `info` holds the start time, the
Python version and `collector_core`, the version of this package; a gateway
that still runs v3 writes no such key, which is how a board tells a gateway
that was not updated yet from one on the asset model. `url` holds the URLs of the app's
remote-access ports (see [below](#remote-access-urls-gateway_registryurl)), and is
written as null when the app declares none, so the URLs of an earlier start
do not carry over. Nothing of an earlier row is echoed.

A user deletes a gateway on the board with a row `{gateway_id, deleted:
true}`. Nothing deletes a gateway automatically, and a deleted gateway that
starts again writes `deleted: false` and reappears. The core neither reads
nor follows `gateway_registry`.

### gateway_settings

The users' per-gateway settings, one row per gateway, written by the board.
The core follows this gateway's row (see [Following](#following-the-board-written-tables)):

- **store_data** — `false` switches the gateway to forward-only mode:
  configuration is still read live, but measurements, resolved datapoints
  and asset states are not written. The registration row is still written.
  Null/missing means the constructor's `store_data` (default true).
- **buffer_size** — rows held in the outbound buffer while the link is down;
  null/missing means `DEFAULT_BUFFER_SIZE` (10000).

Every applied row is also handed to `adapter.apply_settings(row)`, and at
startup the adapter gets the row read then, or `{}` when the board has written
none. Without a row the defaults apply.

### connections

Written by the board's forms and the AI assistant; the gateway named in
`gateway_id` follows the row.

- **gateway_id** — the gateway that opens the connection. Writing another
  gateway here moves the connection and its assets: the old gateway stops the
  connection's task and writes nothing further for its assets, and the new
  one reads the connection's assets and takes over the same keys.
- **enabled** — pause/run switch for the connection and every asset on it.
  Only an explicit `false` pauses: the connection has no task and its assets
  get the status `paused`. Null/missing means running.
- **collect_interval** — seconds between collected batches of the
  connection's assets. Poll period for polled protocols, publish/batch window
  for subscription or streaming protocols.
- **demo_mode** — the connection's assets produce demo values; see
  [Demo mode](#demo-mode).
- **deleted** — `true` closes the session; every asset on the connection
  goes offline with the detail "The connection was deleted.". The assets
  keep their resolved rows until they are deleted or moved.
- A newer row of a running connection restarts its task: the new session is
  created once the old one is closed (up to `TASK_STOP_TIMEOUT`, 10 s), so a
  device that takes one client is never opened twice. Not for a rename: a
  row that differs from the row in force in its `name` alone (next to
  `configured_by` and the platform's stamps) keeps the session and starts
  no discovery, whoever wrote it. A new label on the board is no reason to
  open the device again and lose readings meanwhile: the row object the
  session and the discoveries were started with stays in force and takes
  the new values, so the session's row shows the new name. A row saved
  again without a change, and a rename together with any other change,
  restart the session as before.

### asset_instances

Written by the board's forms and the AI assistant; the gateway of the asset's
connection follows the row.

- **connection_id** — the connection the asset is read through, and through
  it its gateway. Moving an asset to a connection of another gateway is a
  move like the one above: this gateway lets go of the asset without a write.
  Moving it between two connections of this gateway rewrites its resolved
  rows and its state with the new `connection_id`. An asset whose
  `connection_id` is emptied gets `deleted: true` on its resolved rows and a
  final status row, since an asset without a connection has neither.
- **enabled** — pause/run switch for this asset. Only an explicit `false`
  pauses: the asset is left out of what the session reads and gets the
  status `paused`; the connection's session goes on for the others.
- **name** — written with every reading as `asset_name` and into the asset's
  state; a new name writes the state row again.
- **deleted** — `true` stops collecting the asset; the gateway writes
  `deleted: true` on its resolved rows and a final `asset_status` row with
  `deleted: true`. Its readings stay. An asset deleted while the gateway was
  not running gets those rows at the next start.
- **asset_type_id** — the asset's type, whose datapoints are the start of
  its list. Empty means an asset without a type.
- **address_params** — the values of the `{name}` placeholders in the
  asset's addresses (see [Address parameters](#address-parameters)). A
  change resolves the list again and discovers the asset again.
- `description` is not used by the resolver.

### asset_types, asset_type_datapoints, asset_datapoints

The class level and the asset's own datapoint rows. The core keeps the latest
rows of both type tables for the whole installation (types are not per
gateway), and the `asset_datapoints` rows of the assets it serves. A change to
any of them resolves the lists of the served assets again; only rows that
changed are written (see [resolved_datapoints](#resolved_datapoints)).

A type datapoint row with `deleted: true` is not in the list. An
`asset_datapoints` row with `deleted: true` removes the asset's deviations
from that datapoint, or the datapoint when only the asset has it; a datapoint
of the type cannot be removed from one asset.
`asset_datapoints.change_detection` makes a datapoint stored only on change.

### resolved_datapoints

The complete datapoint list of every asset, written only by the gateway of
the asset's connection. The resolver (`collector_core.resolver.resolve`) is a
pure function over the rows the core follows: the asset row, its own
`asset_datapoints` rows, the type tables and what the adapter discovered. It
returns the rows (`asset_id`, `datapoint_id`, the datapoint columns,
`change_detection`, `source`) or "cannot be built" with a message.

- **Three sources, merged per datapoint.** In this order: the live rows of
  the asset's type in `asset_type_datapoints`, what the adapter discovered
  on the device for the asset (see [Discovery](#discovery)), and the asset's
  own live rows in `asset_datapoints`. A later source overrides an earlier
  one column by column; an empty column (null, absent or blank text) means
  "as the earlier one says". `values` and `protocol` merge key by key, later
  keys winning, whether they come as objects or as JSON text.
  `change_detection` comes only from the asset's own row.
- **collect** is true unless the merged rows say false; the resolved row
  holds true or false, never null.
- **source** is `type` when the type has the datapoint, else `discovered`
  when discovery found it, else `asset`.
- **The type.** The asset's type gives its rows; no other type does. An asset
  without a type has the discovered and its own datapoints. An asset whose
  `asset_type_id` names a type that does not exist or was deleted cannot be
  resolved; the message names the type id.
- **Address parameters** are filled in after merging (see
  [below](#address-parameters)).
- **A change reaches every asset.** A change to any followed row resolves
  every asset this gateway serves again, so a type row or a type datapoint
  row reaches every asset of the type.
- **Written on change only.** The core adds `gateway_id`, `connection_id`
  and `deleted: false` and writes a row only when it differs from the row in
  force (numbers compare by value, JSON by content). A datapoint that leaves
  the list, or whose asset is deleted, gets its last row with `deleted:
  true`. A changed row starts a new change-detection baseline.
- **Read at startup.** The core reads its own latest rows (`gateway_id` is
  this gateway) before it resolves, so a restart writes nothing that did not
  change.
- **A list that cannot be built** leaves the last list in use, so
  collection goes on with it, and writes the resolver's message into
  `asset_status.resolve_detail`. An exception in the resolver is reported
  the same way. A list that was built may still come with a message (a cut
  discovered list); the error of a failed discovery follows the resolver's
  message.
- **Output only.** No user and no app edits these rows. Boards and other apps
  read everything about a datapoint here and never resolve types.

### Address parameters

Machines of one type share their addresses; what differs per machine is a
parameter of the asset. A type address `DB{db}.DBW0` resolves to `DB11.DBW0`
on an asset with `address_params` `{"db": 11}` and to `DB12.DBW0` on one with
`{"db": 12}`.

- A placeholder is `{name}`, the name of lower-case letters, digits and
  underscores. `{{` and `}}` are literal braces.
- The resolver fills them after merging, as plain text, in `address` and in
  the top-level text values of `protocol` (`{"slave_id": "{unit}"}`), and
  nowhere else. So a placeholder may come from the type, from discovery or
  from the asset's own row.
- `address_params` is either the text users type, `db=11, unit=3` (pairs
  separated by commas, semicolons or line breaks; a quoted value is kept as
  it is; a number without a leading zero is a number; names in lower case),
  or a JSON object of text and number values (an object or JSON text).
  `parse_address_params` reads both and is the one reader;
  `format_address_params` writes the text. A whole number renders without a
  decimal point (`11`, not `11.0`). There are no built-in parameters, and a
  parameter no address uses is ignored.
- Parameters that cannot be read (`AddressParamsError`) are taken as none:
  a list that needs a placeholder from them fails with "The address
  parameters cannot be read: ...", and a list without placeholders is
  collected with that sentence in `resolve_detail`.
- A placeholder without a value, an invalid name, a single brace or a value
  that is neither text nor a number makes the asset's list impossible to
  build: the last list stays in use and `resolve_detail` names the datapoint
  and the parameter.

### Discovery

An adapter whose devices describe themselves (an MTConnect probe, a BACnet
object list, an IODD) overrides `discover_datapoints(connection, asset)` and
returns the datapoints it found, as dicts with the contract's column names.
The core keeps the result per asset in memory and hands it to the resolver as
the second source. An adapter that does not override the method is never
asked and costs nothing.

- **When.** When an asset starts to run on a connection of this gateway
  (first seen, resumed, moved here, its connection resumed or out of demo
  mode), when its connection row changes (which restarts the session; a
  rename alone does neither), when
  its `address_params` change, when a session raises
  `DatapointsChanged`, and when the adapter asks for one asset with
  `request_discovery` (next items but one). Not for a paused asset, and not for a connection in
  demo mode (there is no device) unless the adapter asks for it (next
  item); their last discovered list stays in use. A rename or another change
  of the asset row does not discover again.
- **Demo connections, when the adapter asks.** An adapter that can say what
  a demo connection has without a device (the documents its demo mode
  replays) sets the class attribute `discovers_demo_connections = True`.
  The core then discovers the assets of a demo connection as it discovers
  any other: when they start to run, when the connection row changes
  (switching demo mode on or off included, so an asset gets the list of its
  new source in the same pass), after `DatapointsChanged` raised by
  `demo_values`, and when a failed discovery is retried at the start of a
  demo session. The adapter tells demo from real by the connection row's
  `demo_mode`. The default is `False`, which keeps 5.0.0's behaviour for
  every adapter that does not set it (added in 5.1.0).
- **Outside the reconcile pass.** Each discovery is a background task. The
  discoveries of one connection run one after the other, but next to the
  connection's session. When one ends, the core applies the configuration
  again, which resolves the asset with the new list and writes what changed.
- **Cap.** An asset keeps at most 500 discovered datapoints
  (`resolver.DISCOVERED_LIMIT`), the first ones in the adapter's order.
  Discovered datapoints the type also defines and the asset's own datapoints
  do not count. When the list is cut, `resolve_detail` says how many were
  found and that 500 were kept. Entries without a `datapoint_id` are
  dropped.
- **Failure.** A discovery that raises keeps the list found before, and its
  text goes into `resolve_detail` ("Discovery failed: ..."). It is tried
  again when the connection's session next starts. While the connection has
  no task (none of its assets has a datapoint yet), it is tried again after
  one collect interval. It never takes the connection's collection down, and
  it raises no toast.
- **After a restart.** Until the first discovery of an asset has finished,
  its own latest resolved rows with `source: "discovered"` (read at startup)
  stand in for the discovered list, so a restart writes nothing for them.
- **DatapointsChanged.** The core closes the session, discovers every
  running asset of the connection again and waits for that and the pass
  that applies it (up to `DISCOVERY_WAIT`, 30 s) before it opens the new
  session, so the new session gets the new lists.
- **Asked for while the session stays open.** A session that sees what its
  asset's list does not hold yet (a new MQTT topic, a new field) but needs
  no new subscription for it calls `collector.request_discovery(asset_id)`
  (the adapter has the collector from `start_background` or keeps it
  itself) instead of raising `DatapointsChanged`, and keeps collecting.
  The call returns at once, never raises, and returns False when there is
  nothing to discover: the adapter does not discover, or the asset is not
  running on a connection of this gateway (unknown, deleted, paused, on a
  paused or deleted connection) or is in demo mode and the adapter does not
  discover demo connections. Otherwise the discovery runs as a background
  task of its own, under the connection's lock like any other (so it runs
  after a discovery the core started, and the core's rediscovery after
  `DatapointsChanged` runs after it), and its result is applied by a
  reconcile pass. The connection's task is not restarted: the next call of
  the session's assets provider returns the new list. Requests coalesce:
  asked again before the adapter is asked, the asset is discovered once;
  asked again while the adapter is being asked, once more after that.
  Pausing, moving or deleting the asset cancels it. A failure keeps the
  list found before and says why in `resolve_detail`, as above; the
  adapter asks again to retry, and the core retries it when the
  connection's session next starts, as for any failed discovery. Added
  after 5.2.0.

### asset_status

Written by the core per asset, on transitions only: `online` (the first
reading after a start, a pause or an outage), `offline` (collection error,
with its text in `detail`), `paused` (the connection or the asset is
paused). A row is also written again, with the status in force, when the
asset's name, its connection or `resolve_detail` changed. Latest row =
current state; history = availability log.

- **A connection fails** (an exception from `create_session`, `read_values`
  or `stream`): every running asset on it goes offline with the error's text,
  and the operator gets one toast for the connection per outage.
- **One asset fails** (an exception as its value in a batch, or an error
  while its reading is turned into an entry): only that asset goes offline,
  with one toast per outage. The other assets stay online.
- **A deleted asset** gets a final row with `deleted: true`. A gateway reads
  its own latest rows at startup, so a restart does not repeat a state.

### measurements

One row per asset per collected batch: `{tsp, asset_id, asset_name,
gateway_id, data}`, `asset_name` and `gateway_id` filled with the asset's name
and the gateway at the time of the reading.

- **data** — `{datapoint_id: {name, units, value, ...extras}}`; `units` is
  the resolved row's `unit` (the key in `data` stays `units`). Rows are
  **snapshots**: each row carries the asset's full current state (push
  protocols merge last-known values per window); changes-only rows are an
  explicit opt-in, either protocol-level or per datapoint via
  `change_detection` (then rows are partial — only the datapoints whose
  value changed). Well-known optional extras: `status`, `status_flags`,
  `source_tsp`, `description`. Soft limit ~500 datapoints per asset.
- Rows written before the asset model have no `asset_id`; they are found by
  `gateway_id` and `asset_name`, which every row keeps. A migrated asset
  keeps its name, so that filter returns its readings from before and after
  the migration, and its `asset_id` can be computed from the old key
  (`collector_core.migrated_asset_id`).

### Following the board-written tables

`gateway_settings` and the five tables of the asset model are followed
subscribe-first: the core subscribes to all of them, then reads the current
rows with the SDK's `{"latest": True}` marker, so a row saved during startup
is not lost. It reads:

- `gateway_settings` and `connections` filtered on `gateway_id = DEVICE_KEY`;
- `asset_types` and `asset_type_datapoints` whole;
- `asset_instances` with `connection_id IN` this gateway's connections, and
  `asset_datapoints` with `asset_id IN` the assets on them (100 ids per
  read);
- again, the same way, for each connection or asset that becomes this
  gateway's later (a move, a new row), and by `asset_id` for an asset it
  wrote rows for but no longer finds on its connections (to tell a deleted
  asset from a moved one).

One read returns at most 10000 rows (`READ_LIMIT`, the SDK's limit); hitting
it is printed. Every row, read or delivered, is applied only when its `tsp`
is newer than the last row applied for that entity (rows within 1 ms count
as the same row: a read returns epoch milliseconds, an event ISO text), so an
older read never undoes a newer edit. `deleted` is null-safe like `enabled`:
only an explicit `true` deletes. The core keeps the latest connection, asset
and type rows of the whole project (the subscriptions deliver them all), and
the `asset_datapoints` rows only of the assets it serves.

Rows may arrive in any order: an asset before its connection, datapoint rows
before their asset. A row that concerns this gateway asks for a **reconcile
pass** (`Collector.reconcile`), which runs in the background, one at a time,
and once more when rows arrived during a pass. A pass is idempotent: it reads
what is missing, lets go of the assets this gateway no longer serves,
resolves every served asset, writes the states that follow from the rows,
and starts, restarts or stops the connection tasks. A pass that fails (a read
refused while the link is down) is retried after `RECONCILE_RETRY` (15 s) and
reported once. After applying a row that concerns this gateway the core
requests a refresh of the transforms mapped to that table (see
[Refreshing the app's transforms](#refreshing-the-apps-transforms)).

### Writing

- **Rows are made storable before they are buffered.** Measurements,
  resolved datapoints and asset states share one bounded buffer, and a row
  the platform cannot carry (a lone surrogate from a JSON escape,
  NaN/Infinity, an integer outside 64 bits, a set or other object) would
  stay at its head and block every connection's writes.
  `collector_core.storable` repairs such values instead of dropping the row —
  bad code points are escaped, non-finite floats become null, the rest become
  text — and the core reports the repair as a warning at most once an hour
  per asset, table and kind. Error reports go through the same repair, and
  `Collector.run` sets stdout/stderr to `backslashreplace`, so logging such
  text cannot end a connection's task. A healthy write path prints nothing.
- **A send never waits for the platform.** `_send` puts the row into the
  buffer and starts a drain as a task of its own; at most one drain runs and
  one waits behind it for the rows appended meanwhile. The SDK
  (ironflock >= 1.9) holds a table write for up to its `reconnect_window`
  (60 s) while the link is down, and a collection loop waiting for that
  would take one reading a minute during an outage.
- **A cancelled caller never takes buffered rows with it.** The drain is not
  part of the connection's collection task, which the core cancels whenever
  the connection's row changes, and the flush loop's drain runs shielded: the
  rows a drain took out of the shared buffer are written once, or re-queued
  if the write fails.
- **Latest entity rows are kept alive.** Table retention (`dropAfter`) drops
  whole chunks, the latest row of an entity included, so a resolved datapoint
  or an asset state that never changes would age out. Every
  `REASSERT_INTERVAL` (6 h) the core rewrites the full latest
  `resolved_datapoints` and `asset_status` rows it owns that are older than
  `Collector.reassert_after` (default 7 days). Rows of deleted assets and
  removed datapoints are not rewritten. Keep every app's `dropAfter` for
  those tables far above that. The board-written tables are not rewritten,
  so they have no `dropAfter`, and neither has `gateway_registry`.
- **Secrets never go into tables** (boards can read them). Credentials and
  certificates come from device environment or mounted volumes; tables hold
  only non-secret configuration.
- Protocol events/conditions (OPC UA events, BACnet alarms, MTConnect
  Condition) are modeled as string-valued datapoints; a dedicated events
  table is a possible later extension.

## The tables of v3

`assets`, `datapoints`, `datapoint_settings` and `assetstatus` were the data
model of v3, keyed by `gateway_id` and `asset_name`. IronFlock fixes a table's
entity key with the first release that contains the table, so the asset model
has tables of its own, and these four stay in every app's template
unchanged; no table is removed. This version never writes them. It reads them
only in the migration, and only for an app whose adapter implements
`migrate_asset`.

| v3 table | Identity | Successor in 4.0 | Read by 4.0 |
|---|---|---|---|
| `assets` | gateway_id, asset_name | `connections` and `asset_instances`; `datapoint_spec` becomes the asset's rows in `asset_datapoints` | in the migration |
| `datapoint_settings` | gateway_id, asset_name, datapoint_id | `asset_datapoints` (`enabled` has no successor) | in the migration |
| `datapoints` | gateway_id, asset_name, datapoint_id | `resolved_datapoints` | in the migration, and only by an app that kept its switches there (v2's layout) |
| `assetstatus` | gateway_id, asset_name | `asset_status` | never |

## Migration from the tables of v3

Installs in production run v3: one row of `assets` is one connection with its
datapoint spec, and the users' switches per datapoint are in
`datapoint_settings`. An update replaces tables and board for the whole
project at once, but each gateway gets the new code only when it is online.
So each gateway carries over its own old rows when it starts on 4.0
(`Collector.migrate_old_assets`; the rows are built by pure functions in
`collector_core/migration.py`). Nobody else does it. A gateway still on v3
keeps following the old tables and keeps collecting; its readings carry no
`asset_id`.

### What is read

- This gateway's latest rows of `assets` (`gateway_id` is its device key). An
  old asset is live when its latest row is not deleted; only live ones are
  carried over. Rows without a `gateway_id` or without an `asset_name` are
  skipped.
- This gateway's latest rows of the old switch table, which the adapter names
  in `migration_switch_table`: `datapoint_settings` (the default), or
  `datapoints` for an app on v2's layout, where a deleted row is a datapoint
  that is gone. With `None` no switch table is read.
- The rows the new tables already hold under the derived ids, deleted ones
  included (see [Written once, by row](#written-once-by-row)).

Nothing is read when the adapter does not override `migrate_asset`.
`datapoints` (as the catalog) and `assetstatus` are not migrated: the
resolver writes `resolved_datapoints` and the collector `asset_status`.

### What is written

Per live old asset, into the new tables. The old tables are never written.
Every row carries `configured_by: "migration"` and `deleted: false`.

| Row | Columns |
|---|---|
| one `connections` row | `connection_id` (derived), `name` = the old `asset_name`, `gateway_id`, `collect_interval` and `demo_mode` from the old row, and the app's connection columns. `enabled` is not set, so the connection runs |
| one `asset_instances` row | `asset_id` (derived), `name` = the old `asset_name`, `connection_id`, `enabled` = the old asset's `enabled`. No `asset_type_id` |
| the asset's rows in `asset_datapoints` | one per datapoint the app derives from the old row, under its old `datapoint_id`, with the datapoint columns the app gives. Every row has all datapoint columns, null where nothing is set |

- **Core columns win.** The core fills the ids, `name`, `gateway_id`,
  `collect_interval`, `enabled`, `demo_mode`, `configured_by`, `deleted` and
  `tsp`. A value the app's hook returns for one of them is dropped.
- **Switches.** The old switch row of a datapoint is merged onto its row:
  `change_detection`, and `demo_value` and `demo_variance` where the switch
  row sets them (they override the spec's).
- **The old `enabled` is not carried over by the core.** A datapoint that
  was switched off is migrated like any other and is collected from then on
  (decision C3), unless the app's hook returns it with `collect: false`. A
  user who does not want it switches it off (`collect: false`).
- **Switches of discovered datapoints.** A switch row of a datapoint the hook
  did not return becomes a row with the switch columns alone, when it sets
  one (`change_detection` true, a demo column). Only for an adapter that
  overrides `discover_datapoints`: without discovery no other source has the
  datapoint, and the row would add a datapoint without an address to the
  asset. For the same reason a datapoint that discovery no longer finds
  shows up as a datapoint of the asset alone, without an address; the user
  deletes the row.
- **No spec.** An old asset with an empty `datapoint_spec` becomes a
  connection and an asset without datapoint rows.
- **Braces.** The resolver takes `{name}` for an address parameter. So the
  core doubles the braces in `address` and in the text values of `protocol`
  after the hook (`resolver.escape_braces`), and an old address resolves to
  the text it was. A migrated asset has no `address_params`.
- **Datapoints the hook gets wrong.** A datapoint without a `datapoint_id` is
  left out. An id given twice is one datapoint, the later entry applied over
  the earlier one, column by column. Both are reported once, when the rows
  are written. Keys that are no datapoint columns are ignored.
- **What the hook leaves out.** Only the app can read its old spec, so only
  it knows which entries the old version skipped, or that a spec could not
  be read at all. The hook says so in `left_out`, a list of texts next to
  `connection` and `datapoints`. The core reports them with the asset's
  name, once, when it writes the asset's rows, in one message with the
  datapoints it left out itself. So an asset with a broken spec is still
  carried over, with the datapoints the old version collected.
- **Readings.** After the migration a reading carries the derived `asset_id`,
  the same `asset_name` as before (the asset keeps its name) and the same
  `gateway_id`. A filter on `gateway_id` and `asset_name` finds the readings
  from before and after. Renaming a migrated asset splits that history.
- **Names.** v3 keyed an asset by gateway and name, so two gateways may each
  bring an asset of the same name. The migration keeps both names.

### Migrated ids

The ids are name-based UUIDs of the app, the old `gateway_id` and the old
`asset_name`. A second run therefore writes the same ids, two gateways never
make the same id, and another app can compute the id of a migrated asset
from the keys of an old reading:

```python
from collector_core import migrated_asset_id, migrated_connection_id

migrated_asset_id("PLCCollector", 4711, "Press 1")       # 60deab48-3ca1-53f4-b0f6-47360b355ba0
migrated_connection_id("PLCCollector", 4711, "Press 1")  # 9d64998b-f13c-55ce-8f8c-25d640b80d50
```

The recipe is part of the contract and never changes:

```
namespace = 35a006a9-caee-42b2-ba2f-8282d6f4e6cb    (collector_core.MIGRATION_NAMESPACE)
id        = uuid5(uuid5(uuid5(uuid5(namespace, kind), app), gateway), asset_name)
```

- `uuid5(namespace, name)` is the name-based UUID of RFC 4122 (version 5,
  SHA-1) with `name` as UTF-8 text. Each result is the namespace of the next
  step, so the fields cannot run into each other.
- `kind` is `connection` for the `connection_id` and `asset` for the
  `asset_id`: the two ids of one old row differ.
- `app` is the app's technical name, exactly as the app passes it to
  `Collector(app_name=...)` (`PLCCollector` for the Industrial Collector).
  Upper and lower case matter.
- `gateway` is the old `gateway_id` as a whole number in decimal digits:
  `4711` for 4711, 4711.0 and "4711". No decimal point, no leading zeros.
- `asset_name` is the old name exactly as stored: not trimmed, case kept.
- The id is the UUID in its usual text form, lower case with hyphens.

### Written once, by row

Before a row is written, the core looks whether its table already has a row
with that key, deleted ones included, and skips it if so. There is no
"migration done" marker. This one rule gives:

- A second run writes nothing.
- An interrupted run is completed at the next start: only the missing rows
  are written.
- A row a user edited on the board after the migration is never written
  over.
- A migrated connection, asset or datapoint a user deleted does not come
  back. Nothing more is written for an old asset whose migrated asset is
  deleted.
- A datapoint a later release of the app derives from the old row, and an
  earlier one did not, is added at the next start.

A read that returns `READ_LIMIT` rows may have left rows out, and a row the
core does not see would be written over or carried over without its switch.
So the reads of the old switches and of the datapoint rows in place are done
again in parts (by asset) when they come back full, until every part is
complete.

### When it runs

- **At every start**, in `run`, after the subscriptions are active and
  before the first reconcile pass. So the first pass serves the migrated
  rows, and collection starts in the same run. A gateway whose rows are all
  in place does the reads, calls the hook and writes nothing.
- **Reads first.** Every read is done before the first write. A read that
  fails ends the pass with nothing written. The core never goes on without
  the switches: rows written without them would be skipped for good later.
- **Order of the writes.** Per old asset: its datapoint rows, then the asset,
  then the connection. A gateway serves an asset through its connection, so
  it never collects a half-written one.
- **Not through the outbound buffer.** The rows are configuration, not
  collected data. They are written directly, also with `store_data` false,
  and a failed write ends the pass. They are made storable first.
- **In force at once.** The rows are applied to the rows the core follows
  and a reconcile pass is requested, without waiting for the subscriptions.
  The subscriptions deliver them again; the same row is applied once.
- **A pass that fails** (the old rows cannot be read, the new rows cannot be
  written) does not stop the start. The gateway collects what the new tables
  hold and tries again after `MIGRATION_RETRY` (15 s); the wait doubles with
  every failed pass up to `MIGRATION_RETRY_MAX` (5 min). The failure is
  reported once. An old asset whose rows could not be written is taken last
  by the next pass, so a row the platform refuses holds up no other asset.
- **A hook that raises** for one old asset, or returns something that is not
  the expected shape, skips that asset. It is reported once per start with
  the asset's name and tried again at the next start. The other assets go
  on. For an asset that was carried over before, the error is only printed.
- **Reporting.** One info message per pass that wrote rows ("2 connections
  were carried over to the asset model."), and nothing when there was
  nothing to do.

### What an app supplies

```python
class MyAdapter(ProtocolAdapter):
    migration_switch_table = "datapoint_settings"   # the default

    def migrate_asset(self, old_asset):
        return {
            "connection": {"driver": old_asset.get("driver"), "host": old_asset.get("host")},
            "datapoints": [
                {"datapoint_id": tag["id"], "name": tag["name"], "unit": tag["units"],
                 "data_type": tag["data_type"], "address": tag["address"]}
                for tag in parse_spec(old_asset.get("datapoint_spec"))
            ],
        }

collector = Collector(device_name=DEVICE_NAME, device_key=DEVICE_KEY,
                      adapter=MyAdapter(), app_name="MyCollector")
```

- **`app_name`**, the app's technical name. It goes into the ids, so it is
  required when the adapter implements `migrate_asset` (the constructor
  raises `ValueError` without it) and must never change afterwards.
- **`migrate_asset(old_asset)`**, the mapping of one old `assets` row (with
  the app's columns) to the app's connection columns and the datapoints the
  row defines, with the contract's column names. `change_detection` may be
  given per datapoint; the switch row overrides it. Return None for an asset
  that is not carried over. `left_out`, a list of texts, says what of the old
  row the hook did not carry over and why; the core reports it once with the
  asset's name. The hook is called at every start for every live old asset,
  so it must be cheap and give the same result for the same row. It may be a
  coroutine function.
- **`migration_switch_table`**, where the old switches are (see
  [What is read](#what-is-read)). Another value is refused by the
  constructor.
- **The tables.** The app's template keeps the four v3 tables unchanged and
  has the tables of the asset model, with its connection columns on
  `connections`.

## The protocol seam

| v3 | 4.0 |
|---|---|
| `create_session(asset)`, one session and one task per asset | `create_session(connection)`, one session and one task per connection |
| `prepare_datapoints(asset, store)`, `DatapointStore` | gone; the core resolves the list and writes `resolved_datapoints`. `discover_datapoints(connection, asset)` returns what a device describes |
| `resolve_each_cycle` | gone; the core resolves when a followed row changes, and discovers again when a session raises `DatapointsChanged` |
| `read_values(datapoints)` returns `{datapoint_id: raw}` | `read_values(assets)` returns `{asset_id: {datapoint_id: raw}}` |
| `stream(datapoints_provider, interval)` yields `(datapoints, raw)` | `stream(assets_provider, interval)` yields `{asset_id: {datapoint_id: raw}}` |
| a datapoint dict has `id`, `name`, `units` | a datapoint dict is the resolved row: `datapoint_id`, `name`, `unit`, `data_type`, `scale`, `address`, `protocol`, ... |

### ProtocolAdapter (one instance per collector)

| Member | Kind | Purpose |
|---|---|---|
| `create_session(connection)` | abstract | Create the session of one connection (the `connections` row with the app's columns). **No I/O in constructors** — sessions are also created in demo mode. A failure counts as a failed connection |
| `format_value(asset, datapoint, raw)` | abstract | Raw protocol value → scalar for `value`. `asset` is the `asset_instances` row, `datapoint` the resolved row |
| `make_entry(asset, datapoint, raw)` | overridable | Build the full measurements entry, `{name, units, value}` by default (`units` from the row's `unit`, `name` falls back to the `datapoint_id`); the hook for per-reading quality/timestamps and live metadata |
| `discover_datapoints(connection, asset)` | overridable, async | Return the datapoints a device describes (an MTConnect probe, a BACnet object list, an IODD) as dicts with the contract's column names (`datapoint_id`, `name`, `unit`, `address`, `protocol`, ...); a literal brace in a text the core fills is written `{{` or `}}`. Default: `[]`, and the core never calls an adapter that does not override it. See [Discovery](#discovery) |
| `migrate_asset(old_asset)` | overridable | Say what one row of v3's `assets` becomes: `{"connection": {the app's connection columns}, "datapoints": [...]}`, or None for "not this one". Default: None for every asset, and the core never reads the old tables of an adapter that does not override it. See [Migration from the tables of v3](#migration-from-the-tables-of-v3) |
| `discovers_demo_connections` | class attribute | `True` makes the core discover a connection in demo mode too (the adapter answers without a device), and again when demo mode is switched on or off; `False` (default) never discovers a demo connection. See [Discovery](#discovery). Since 5.1.0 |
| `board_asset_namespace` | class attribute | A `uuid.UUID` turns on the asset of a connection saved on the board; `None` (default) leaves it off. Never changes once assets exist. See [The asset of a connection saved on the board](#the-asset-of-a-connection-saved-on-the-board). Since 5.1.0 |
| `board_asset(connection)` | overridable, may be async | The asset of that board-saved connection: its columns (`name`, `asset_type_id`, …) or `None` for none. Default `{"name": connection name}` |
| `board_asset_beside_others` | class attribute | `False` (default): any asset that is or ever was on a connection says it has its asset. `True`, only with a `board_asset` that answers `None` for every connection no form marked: only the asset with the derived id counts, so the asset is added also next to others. Since 5.1.0 |
| `asset_noun` | class attribute | What users call an asset of this app, in the core's texts. Default `"asset"`; its plural is made with -s. Since 5.1.0 |
| `label_connections_by_assets` | class attribute | `True` names a connection by its live assets' names in log lines and toasts, and no text users read speaks of a connection; `False` (default) names it by its own `name`. See [How users see a connection](#how-users-see-a-connection). Since 5.1.0 |
| `migration_switch_table` | class attribute | The old table with the users' switches per datapoint: `"datapoint_settings"` (default), `"datapoints"` for an app on v2's layout, `None` for an app without them |
| `apply_settings(settings_row)` | overridable | Consume this gateway's `gateway_settings` row (`{}` without one); called before the connections start and on every newer row |
| `start_background(collector)` | overridable | Spawn protocol background work (network discovery that writes a connection and an asset for a device it found) |

### ProtocolSession (one per connection task)

`assets`, as `read_values` and the provider of `stream` give it, is a list of
`{"asset": <asset_instances row>, "datapoints": [<resolved rows>]}`, one entry
per running asset of the connection that has at least one datapoint to
collect; a datapoint whose `collect` is false is not in the list. A
session may combine the reads of all of them (one request plan for a whole
bus). A connection has a task only while at least one such asset exists.

| Member | Kind | Purpose |
|---|---|---|
| `stream(assets_provider, interval)` | overridable async generator | Yields `{asset_id: {datapoint_id: raw}}` batches forever. **Default = poll loop** (provider → `read_values` → yield → sleep; no read while the provider returns nothing). Push protocols override: subscribe and yield one merged batch per window |
| `read_values(assets)` | default raises | Pull protocols implement; one poll cycle over all assets, raises when the connection failed |
| `demo_values(datapoints)` | overridable | Synthetic raw values for one asset in the **same shape** as the real path. **Default = the core's per-datapoint scalars**; override only for a richer raw shape |
| `demo_signal` | property | The session's `DemoSignal` (lazy, one per session; one walk per asset and datapoint). An override calls `self.demo_signal.value(dp)` for the number |
| `close()` | overridable | Idempotent teardown; always awaited by the core |

Failures:

- **An asset's value is an exception** (`{asset_id: DeviceReadError(...)}`):
  that asset goes offline with the error's text; the others stay online. An
  error while the core turns one asset's reading into entries
  (`format_value`, `make_entry`) counts the same way.
- **An asset missing from a batch** had no reading in it; its state stays.
- **An exception raised** by `create_session`, `read_values` or `stream` means
  the connection failed: every running asset on it goes offline, the core
  closes the session, waits one interval, creates a fresh session and
  restarts. A stream that returns restarts the same way, without the offline
  state.
- `DatapointsChanged` may be raised when the source's datapoint set changed
  (IO-Link hot-plug, OPC UA namespace change): the core closes the session,
  discovers the connection's running assets again (up to `DISCOVERY_WAIT`,
  see [Discovery](#discovery)) and opens a new one without backoff, and no
  asset goes offline. Raise only on an actually observed change.

Stream contract details:

- The provider returns the assets as they are at the call: an asset paused,
  added or moved away, a datapoint added or changed shows in the next call
  without a new session. A push override calls the provider once per window
  and subscribes again when the list changed, or raises `DatapointsChanged`.
  A newer `connections` row always means a new session.
- Raw keys of an asset must be ids of its datapoints; absent keys produce no
  entry (an asset whose map is empty writes no row). Assets the connection
  does not run any more are ignored.
- The core closes the generator with `aclose()`; keep `finally` blocks at
  yield points brief and put heavy teardown in `close()`.
- `stream` is not called in demo mode — the core paces `demo_values` itself,
  which is why it must work without any server.
- Push overrides must keep accumulation bounded (merge by datapoint id).

## Demo mode

`connections.demo_mode` makes the connection's assets produce synthetic data
instead of reading a device, so names, units, dashboards and alarm limits can
be checked before the hardware is reachable. The core creates the session
(no I/O) but never calls `stream`; it paces `demo_values(datapoints)` once per
running asset and interval, with the asset's resolved rows, and shapes the
values from their `demo_value` / `demo_variance`:

- **demo_value** — the value the reading sits at, in **engineering units**
  (adapters must not apply their raw-to-engineering `scale` on top of it). A
  boolean instead gives a state resting there.
- **demo_variance** — how far the reading may wander (±, same units; `0`
  pins it to a constant). For a boolean `demo_value` it is the per-sample
  chance of blipping out of the state. Null means ±10 % of `demo_value`;
  both null mean the 0–100 range.

The demo columns come through the asset's resolved list: from its type,
from discovery, or from its own rows in `asset_datapoints`, which override
them. Discovery takes part in demo mode only for an adapter that sets
`discovers_demo_connections` (see [Discovery](#discovery)); for every other
adapter the list of a demo connection's asset is its type's and its own rows,
plus what was discovered before demo mode was switched on. So several assets of one type on a demo connection all produce every
datapoint of the type, each with the type's demo columns unless its own row
says otherwise.

`collector_core.demo.DemoSignal` turns them into a **mean-reverting random
walk**: each sample steps from the previous one and is pulled back towards
`demo_value`, staying inside the band. Consecutive readings are therefore
correlated — a wandering line on a chart rather than a hairbrush, which is what
makes a demo dashboard judgeable at all. The walk is kept per asset and
datapoint, so two machines of one type on one connection wander on their own.
Unparsable settings fall back to the defaults instead of raising: one mistyped
datapoint must not take an asset's demo stream down.

Protocols whose raw value **is** the scalar need nothing — the default
`demo_values` already returns core-shaped values. A protocol with a richer raw
shape wraps the number:

```python
def demo_values(self, datapoints):
    return {dp["datapoint_id"]: {"value": self.demo_signal.value(dp),
                                 "quality": "good", "source_tsp": _now()}
            for dp in datapoints if dp.get("datapoint_id")}
```

Two rules for adapters: keep **one** `DemoSignal` for the session's lifetime
(the walk state lives in it — `self.demo_signal` handles this), and do not
apply `scale` to a demo value in `format_value`, since it is already in
engineering units.

## Per-protocol mapping

| | stream | read_values | DatapointsChanged | start_background | make_entry extras |
|---|---|---|---|---|---|
| MTConnect | default | HTTP `/current` (raises on fetch/parse failure) | – | – | – |
| Modbus | default | per-register reads, one request plan per connection | – | – | – |
| BACnet | default | batched ReadPropertyMultiple | – | Who-Is scan, creates connections and assets | status_flags, live metadata |
| IO-Link | default | one REST `getdatamulti` (pdin + ident + port status) | port ident ≠ snapshot → raise | – (v1) | port_status |
| OPC UA | **override**: subscription per connection, chunked monitored items, yield merged snapshot per window | not implemented | NamespaceArray mismatch on reconnect | – (v1) | source_tsp, status |
| Profinet | default (acyclic record polls); later cyclic sidecar override with downsampled yields | DCE/RPC record reads | – | DCP identify-all, creates connections and assets (needs raw sockets/host networking) | aggregates later |

## Distribution

Apps depend on this package via `requirements.txt`:

```
ironflock-collector-core @ git+https://github.com/IronFlockApps/collector_core.git@v4.0.0
```

Always pin a tag, never `@main`, for reproducible fleet builds. App Docker images
need the `git` binary for pip's git support (`apt-get install git` in the
Dockerfile). The package has zero runtime dependencies — the ironflock SDK
handle is injected by each app's `main.py`:

```python
collector = Collector(device_name=DEVICE_NAME, device_key=DEVICE_KEY, adapter=MyAdapter(),
                      app_name="MyCollector")  # app_name: for the migration from v3
ironflock = IronFlock(mainFunc=collector.run)
collector.set_ironflock(ironflock)
ironflock.run()
```

## Remote-access URLs (gateway_registry.url)

To surface a gateway's own web UIs (a config UI, a live viewer) for embedding
on a board, the app passes the ports it declares in its
`.ironflock/port-template.yml` to the collector, which resolves each to a public
tunnel URL via the SDK's `getRemoteAccessUrlForPort` and writes them to the
gateway row's `url` column at registration:

```python
collector = Collector(
    device_name=DEVICE_NAME,
    device_key=DEVICE_KEY,
    adapter=MyAdapter(),
    ports=Collector.load_ports_from_template(),  # reads .ironflock/port-template.yml
)
```

`ports` is a list of port specs — `{name, port, protocol?, main?,
remote_port_environment?}`, the same shape as the template's `ports:` entries;
pass a literal list instead of the helper if the app prefers not to depend on
PyYAML. The resolved `url` column is a JSON object **keyed by the port number**
(as a string) → `{name, protocol, main, local?, cloud?}`, so the frontend can
index a port directly. Each scope is a ready-to-use absolute URL (iframe `src`
for `http`/`https` ports), and a consumer picks one explicitly:

- `cloud: {url}` — the tunnel URL **exactly as the SDK's
  `getRemoteAccessUrlForPort` returns it**. The core composes no tunnel URL of
  its own: the label, the `secure-` prefix, a development run's `-dev` suffix,
  an instance device's `i{INSTANCE_KEY}-` route, the domains and the announced
  tcp/udp remote ports are the SDK's rules. Absent while the SDK knows no URL
  (no identity yet, a tcp/udp tunnel not up yet).
- `local: {ip, port, url}` — the LAN endpoint, from `DEVICE_LAN_IP` and
  `DEVICE_PORT_FOR_<port>`.

For example, a `{port: 55000, name: "Config UI", main: true}` spec on device 42
resolves to:

```json
{ "55000": { "name": "Config UI", "protocol": "http", "main": true,
             "cloud": { "url": "https://42-app-55000.app.ironflock.com" } } }
```

and, in a development run (`ENV` other than `PROD`), to the run's own tunnel
`https://42-app-55000-dev.app.ironflock.com`.

Resolution is best-effort and never blocks registration. Using this feature requires **`ironflock >= 1.5.3`** (the
`protocol` / `remote_port_environment` arguments), and **`>= 1.11.1`** for a
development run's `-dev` URL (older SDKs return the PROD install's URL there);
apps that declare no ports are unaffected and keep the old minimum.

## Refreshing the app's transforms

An app's board often shows a transform (a view in its data-template) over the
core's tables, such as a count of the assets per state over `asset_status`. A
transform reaches the board on its `schedule` tick, or at once when the app's
code calls the SDK's `refresh_transform` (ironflock >= 1.11.0). The app maps
each table to the transforms that read it, in bottom-up order (a transform
before the transforms that read it):

```python
collector = Collector(
    device_name=DEVICE_NAME,
    device_key=DEVICE_KEY,
    adapter=MyAdapter(),
    refresh_transforms={
        "asset_status": ["asset_status_counts", "asset_overview"],
        "asset_instances": ["asset_overview"],
        "gateway_registry": ["gateway_overview"],
    },
)
```

The core requests a refresh of a table's transforms:

- after it writes the table: each chunk a drain of the outbound buffer wrote
  (measurements, resolved_datapoints, asset_status, the keep-alive's
  rewrites included), the registration row, the rows of the migration;
- after it applies a row that concerns this gateway from a followed table
  (`gateway_settings`; `connections` and `asset_instances` when the row or
  the row it replaces is on this gateway; `asset_datapoints` of an asset it
  serves; every `asset_types` and `asset_type_datapoints` row): the container
  that follows a board-written table refreshes once it applied the change.
- with `refresh_for_other_gateways=True`, after every newer row of
  `connections`, `asset_instances` and `asset_datapoints` it receives, also
  of another gateway (kept as before; an `asset_datapoints` row of an asset
  it does not serve is not kept and refreshes all the same). A board that
  lists every gateway's connections or assets then shows a save for a
  gateway that is offline as soon as one gateway of the app is online. Each
  online gateway refreshes once per such row; a refresh that meets another
  gateway's (`URI_REFRESH_IN_PROGRESS`) is retried once.

With `store_data` false no data rows are written, so only the registration
and the applied rows refresh. An adapter that writes a table of its own (the
IO-Link adapter's `iodds`) maps it in `refresh_transforms` and calls
`collector.request_refresh("iodds")` after its writes.

`request_refresh` returns at once; the refreshes run as background tasks,
never inside collection or `_send`. A table's list is refreshed one transform
after the other, in its order. Requests coalesce: per table one pass over its
list runs and one more waits for the requests made meanwhile; per transform
one refresh is in flight and one waits, and two refreshes of the same
transform are at least `REFRESH_MIN_INTERVAL` (2 s) apart, so a mapping
driven by `measurements` cannot hammer the data backend. A refresh refused
with `URI_REFRESH_IN_PROGRESS` (a scheduled refresh holds the view) is retried
once after 2 s; any other failure is printed, never raised, and the
transform's schedule still runs. With an SDK that has no `refresh_transform`
nothing is refreshed, and the core says so once.
