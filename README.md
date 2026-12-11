# ironflock-collector-core

The shared, protocol-agnostic core of the IronFlock data collector app family
(MTConnect, Modbus, BACnet, IO-Link, OPC UA, Profinet).

It owns the IronFlock side of every collector: the gateway's registration,
following the users' gateway settings and the asset model live (connections,
assets, asset types and their datapoints), resolving each asset's datapoint
list into `resolved_datapoints`, one collection task and one session per
connection (polled or protocol-pushed), measurements assembly, asset
online/offline/paused state tracking, data-write gating, and refreshing the
app's transforms after its writes. Each collector app contributes only a
protocol adapter and its platform templates: the core owns the datapoint
list, the adapter owns the wire.

Version 4.0 is a breaking release. It replaces the model of v3 (one `assets`
row is one connection, keyed by `gateway_id` and `asset_name`) with the asset
model. See [Migrating from v3](#migrating-from-v3).

Version 5.0 takes type inheritance and the asset tree out of that model
before an app released on it: the columns `asset_types.parent_type_id` and
`asset_instances.parent_asset_id` leave the tables. See
[CHANGELOG.md](CHANGELOG.md).

See [ARCHITECTURE.md](ARCHITECTURE.md) for the core contract, the data model
and the per-protocol mapping. The canonical table structure every app must
provide in its backend ships as
[collector_core/data-template.yml](collector_core/data-template.yml).

## Tables

The chain is gateway, connection, asset, datapoint. A connection is what a
gateway dials; an asset is a machine or one of its parts, read through a
connection; an asset type says what a kind of machine has. Every table has
one writer (`gateway_id` is the gateway's `DEVICE_KEY` everywhere):

| Table | Written by |
| --- | --- |
| `gateway_registry` | the gateway about itself, at startup; the board writes only `{gateway_id, deleted: true}` |
| `gateway_settings` | the board (per-gateway settings: `store_data`, `buffer_size`, app columns) |
| `asset_types` | the board and the AI assistant (config_core) |
| `asset_type_datapoints` | the board and the AI assistant |
| `connections` | the board and the AI assistant; the gateway once per row it creates (migration, discovery) |
| `asset_instances` | the board and the AI assistant; the gateway once per row it creates |
| `asset_datapoints` | the board and the AI assistant; the gateway once, with an asset it migrates |
| `resolved_datapoints` | the gateway of the asset's connection (the complete datapoint list of an asset) |
| `asset_status` | the gateway of the asset's connection |
| `measurements` | the gateway |

`measurements` rows carry `asset_id`, `asset_name` and `gateway_id`, plus
`data`. The apps add their driver, endpoint and security columns to
`connections`, and nothing to the datapoint tables: what a protocol needs per
datapoint beyond `address` goes into the JSON column `protocol`.

The four tables of v3 (`assets`, `datapoints`, `datapoint_settings`,
`assetstatus`) stay in every app's template unchanged, and no table is
removed. IronFlock fixes a table's entity key with the first release that
contains the table, so the asset model has tables of its own. Gateways that
run 4.0 never write the four tables. They read `assets` and the switches
(`datapoint_settings`, or `datapoints` for an app on the older layout) only
in the migration, at their start.

## Usage in a collector app

```
# requirements.txt
ironflock-collector-core @ git+https://github.com/IronFlockApps/collector_core.git@v5.1.0
```

```python
from ironflock import IronFlock

from collector_core import Collector, ProtocolAdapter, ProtocolSession


class MySession(ProtocolSession):
    def __init__(self, connection):
        # No I/O here: sessions are also created in demo mode.
        self.connection = connection

    async def read_values(self, assets):
        # assets: [{"asset": <asset_instances row>,
        #           "datapoints": [<resolved_datapoints rows>]}, ...]
        # Returns {asset_id: {datapoint_id: raw_value}}. Raise when the
        # connection failed; return an exception as one asset's value when
        # only that asset failed.
        result = {}
        for entry in assets:
            asset = entry["asset"]
            result[asset["asset_id"]] = {
                dp["datapoint_id"]: await read_one(self.connection, dp["address"])
                for dp in entry["datapoints"]
            }
        return result


class MyAdapter(ProtocolAdapter):
    def create_session(self, connection):
        # `connection` is the connections row with the app's own columns.
        return MySession(connection)

    def format_value(self, asset, datapoint, raw_value):
        return raw_value


collector = Collector(
    device_name=DEVICE_NAME,
    device_key=DEVICE_KEY,
    adapter=MyAdapter(),
    app_name="MyCollector",
    # optional: transforms to refresh after the core writes or applies a
    # table, per table in bottom-up order (needs ironflock >= 1.11.0)
    refresh_transforms={
        "asset_status": ["asset_status_counts", "asset_overview"],
        "asset_instances": ["asset_overview"],
        "gateway_registry": ["gateway_overview"],
    },
)
ironflock = IronFlock(mainFunc=collector.run)
collector.set_ironflock(ironflock)
ironflock.run()
```

`read_one` stands for the app's own protocol call. A push protocol overrides
`ProtocolSession.stream(assets_provider, interval)` instead of implementing
`read_values`; see ARCHITECTURE.md, "The protocol seam".

Constructor arguments: `device_name`, `device_key`, `adapter`, `store_data`
(default when `gateway_settings` sets none), `on_error`, `ports` (remote-access
ports for the gateway's `url` column), `refresh_transforms`, `app_name`,
`refresh_for_other_gateways` (default `False`: also refresh after a row of
`connections`, `asset_instances` or `asset_datapoints` of another gateway,
for a board that lists every gateway's rows). An
adapter that writes a table of its own maps it in `refresh_transforms` and
calls `collector.request_refresh(table)` after writing.

`app_name` is the app's technical name, for example `PLCCollector`. It goes
into the ids of migrated rows, so it is required when the adapter implements
`migrate_asset`, and it must never change afterwards. An adapter may also
override `make_entry`, `discover_datapoints`, `migrate_asset`,
`apply_settings` and `start_background`, and a session `demo_values` and
`close`.

An adapter that discovers (`discover_datapoints`) is not asked for a
connection in demo mode, since there is no device. One that can answer
without a device, from what its demo mode replays, sets
`discovers_demo_connections = True` (since 5.1.0): the core then discovers
demo connections too, and again whenever demo mode is switched on or off, so
an asset gets the datapoints of its new source in the same save. A session
that finds what its asset's list does not hold yet, and needs no new
subscription for it, can have the asset discovered again without closing:
`collector.request_discovery(asset_id)` returns at once, coalesces repeated
requests and never raises; the next call of the session's assets provider
returns the new list (unreleased). See ARCHITECTURE.md, "Discovery".

When a board form creates a machine by saving one `connections` row, the
core can write the asset on it (since 5.1.0). The adapter sets
`board_asset_namespace` to a `uuid.UUID` of its own, which never changes
once assets exist. The asset's id is
`board_asset_id(namespace, connection_id)`. `board_asset(connection)` says
what the asset is, or `None` for a connection that gets none:

```python
import uuid

class MyAdapter(ProtocolAdapter):
    board_asset_namespace = uuid.UUID("…")   # the app's own, fixed forever
    asset_noun = "machine"                   # in the texts about it
    label_connections_by_assets = True       # toasts name the machine, not the connection

    def board_asset(self, connection):       # optional; this is the default
        return {"name": connection.get("name")}
```

The core writes the asset once, for a live connection of its gateway that
the board created (`configured_by: board` on its first row) and that never
had an asset. With `label_connections_by_assets` the toasts about a
connection use the names of its assets, so a renamed machine shows under
its new name, and no text of the core that users read speaks of a
connection (it says `asset_noun` instead). See ARCHITECTURE.md, "The asset
of a connection saved on the board" and "How users see a connection".

One more switch, for an app in which a connection is also a thing users
see and only some connections are saved as an asset (the Industrial
Collector):

```python
class MyAdapter(ProtocolAdapter):
    board_asset_namespace = uuid.UUID("…")
    board_asset_beside_others = True         # only the asset with the derived id counts

    def board_asset(self, connection):       # None for every connection no form marked
        if connection.get("new_asset") is not True:
            return None
        return {"name": connection.get("name")}
```

- `board_asset_beside_others`: a marked connection gets its asset also when
  another asset was put on it in the meantime (while the gateway was
  offline), so the machine the user saved does not get lost. Only with a
  `board_asset` that answers `None` for all other connections.

The gateway adds the asset and nothing else: it writes no row of
`connections`. A connection and its asset are two things users manage, and
deleting or renaming one leaves the other as it is.

A connection row that changes only the `name` does not restart the session
or the discovery, whoever wrote it: a new label is no reason to open the
device again. See ARCHITECTURE.md, "connections".

## Migrating from v3

Version 4.0 changes the data model, the protocol seam and what users edit.
In the app:

1. **Data template.** Take the tables of the asset model from the second
   block of [collector_core/data-template.yml](collector_core/data-template.yml):
   `asset_types`, `asset_type_datapoints`, `connections`, `asset_instances`,
   `asset_datapoints`, `resolved_datapoints` and `asset_status`. Add
   `asset_id` to `measurements`. Put the app's driver, endpoint and security
   columns on `connections`. Keep `assets`, `datapoints`,
   `datapoint_settings` and `assetstatus` unchanged (the template's
   descriptions say they are tables of v3); no table is removed.
2. **The adapter seam.** What changes for the adapter and its session:

   | v3 | 4.0 |
   | --- | --- |
   | `create_session(asset)`, one session and task per asset | `create_session(connection)`, one session and task per connection |
   | `prepare_datapoints(asset, store)` and `DatapointStore` | removed. The core resolves the list and writes `resolved_datapoints`. The optional `discover_datapoints(connection, asset)` returns the datapoints a device describes |
   | `resolve_each_cycle` | removed. The core resolves when a followed row changes, and discovers again when a session raises `DatapointsChanged` |
   | `read_values(datapoints)` returns `{datapoint_id: raw}` | `read_values(assets)` returns `{asset_id: {datapoint_id: raw}}` |
   | `stream(datapoints_provider, interval)` yields `(datapoints, raw)` | `stream(assets_provider, interval)` yields `{asset_id: {datapoint_id: raw}}` |
   | a datapoint dict has `id`, `name`, `units` | a datapoint dict is the resolved row: `datapoint_id`, `name`, `unit`, `data_type`, `scale`, `address`, `protocol`, ... |
   | an exception raised by `read_values` or `stream` sets the asset offline | a raised exception means the connection failed: all its assets go offline. An exception returned as one asset's value (`{asset_id: DeviceReadError(...)}`) sets only that asset offline |

   `format_value(asset, datapoint, raw)` and `make_entry` keep their shape;
   `asset` is the `asset_instances` row, and `make_entry` still writes
   `units` into `measurements.data`. `assets` is a list of
   `{"asset": <asset_instances row>, "datapoints": [<resolved rows>]}`, one
   entry per running asset of the connection that has at least one datapoint.
3. **What moved where for users.**
   - `collect_interval` and `demo_mode` are on the connection.
   - `enabled` is on the connection and on the asset. There is no
     per-datapoint `enabled` switch any more.
   - `change_detection` is a column of `asset_datapoints`.
   - What the app's protocol needs per datapoint beyond `address` goes into
     the JSON column `protocol`.
   - Machines of one type share their addresses. A placeholder `{name}` in
     an address (or in a text value of `protocol`) takes its value from the
     asset's `address_params`. Write a literal brace as `{{` or `}}`.
4. **The migration of existing installs.** Pass `app_name` to `Collector`,
   and implement `migrate_asset(old_asset)` in the adapter. It maps one live
   row of the old `assets` table to the app's connection columns and the
   datapoints of its `datapoint_spec`, or returns None for an asset that is
   not carried over. It may add `left_out`, a list of texts that say what of
   the old row it did not carry over (an entry the old version skipped, a
   spec it could not read); the core reports them once with the asset's
   name. Set `migration_switch_table` to `"datapoints"` for an
   app whose switches are on the old `datapoints` table, or to `None` for an
   app without switches; the default is `"datapoint_settings"`. The core then
   does the rest:
   - It runs at every start of a gateway on 4.0, before the first reconcile
     pass. A gateway reads its own old rows only.
   - It writes a connection, an asset and the asset's datapoint rows per live
     old asset, with `configured_by: "migration"`, and writes a row only if
     its table has no row with that key yet (deleted ones count). So a second
     run writes nothing, an interrupted run is completed, and a row a user
     edited or deleted is left alone.
   - The ids are derived from the app name, the gateway id and the asset name,
     so they are the same on every run. `migrated_connection_id(app_name,
     gateway_id, asset_name)` and `migrated_asset_id(...)` (both exported)
     compute them, so another app can join old readings to a migrated asset.
   - The asset keeps its name, so a filter on `gateway_id` and `asset_name`
     finds the readings from before and after the migration.
   - The old `enabled` of a datapoint is not carried over: a datapoint that
     was switched off is collected after the migration, and a user deletes
     it from the asset if not wanted.
5. **The board and the assistant.** Forms and tools write the new tables
   (`connections`, `asset_instances`, `asset_types`, `asset_type_datapoints`,
   `asset_datapoints`). A board binds an asset's datapoint list to
   `resolved_datapoints` and an asset's state to `asset_status`. Transforms
   over `assetstatus` have to be repointed to `asset_status`, because the old
   table is no longer written by gateways on 4.0. Map the new tables in
   `refresh_transforms`.
6. **Mixed versions.** An app update changes the tables and the board for the
   whole project at once, but each gateway only when it is online. A gateway
   still on v3 keeps collecting on the old tables until it updates, and then
   migrates; its readings carry no `asset_id`. A gateway on 4.0 writes the
   version of the package into `gateway_registry.info.collector_core`; the
   key is absent on a v3 gateway, so a board can mark the gateways that are
   not updated yet.

Migrating from v2 is described in the README at the tag `v3.0.1`.

## Releasing a new version

There is no PyPI package: collector apps install the core straight from this Git
repo and pin a tag (always pin a tag, not `@main`, for reproducible builds):

```
ironflock-collector-core @ git+https://github.com/IronFlockApps/collector_core.git@v5.1.0
```

So a release is a version bump committed on `main` plus a matching `vX.Y.Z` tag,
after which each consuming app re-pins to the new tag. Keep the Git tag and the
`pyproject.toml` `version` identical.

### Versioning (semver)

Judge `MAJOR.MINOR.PATCH` by the contract the core exposes to apps — the
`ProtocolAdapter` / `ProtocolSession` interface (`collector_core/adapter.py`),
the `Collector` constructor and public methods, the canonical table schema
(`collector_core/data-template.yml`), and the columns the core reads:

- **PATCH** — internal fix, no contract change (e.g. a buffer-flush tweak).
- **MINOR** — backward-compatible addition (new optional adapter hook or column,
  a new opt-in capability).
- **MAJOR** — a breaking change apps must adapt to (renamed/removed adapter
  method, changed signature, newly required column, changed table shape).

### SDK version requirement

The core declares **zero dependencies** — the `ironflock` SDK handle is injected
by the app — but it does call methods on that handle. If a release starts using
a newer SDK method, record the new minimum here and in the release notes so apps
bump their own `ironflock` pin. **Current minimum: `ironflock >= 1.10.0`.**
Apps that pass **`refresh_transforms`** need **`ironflock >= 1.11.0`** for
`refresh_transform`; with an older SDK the core refreshes nothing (it says so
once) and the transforms follow their schedule.
From 1.9.0 the SDK rides out a platform restart in its table writes: a write
waits up to the SDK's `reconnect_window` (60 s) for the connection and is
retried while the data backend is not serving yet, so a router or data-backend
restart no longer counts as an outage here. 1.10.0 is the version the core is
tested against. (The core still runs on `ironflock >= 1.4.1`, the first with
`append_rows_to_table`, and `>= 1.5.3` for apps that pass `ports=`.) Apps that
pass `ports=` and run development installs need **`ironflock >= 1.11.1`**: the
gateway `url` column's `cloud` URL comes straight from the SDK's
`getRemoteAccessUrlForPort`, and only 1.11.1 gives a development run its own
`-dev` tunnel URL.

The SDK does not hold rows beyond that window: a write still failing after it
raises, and a write in flight when the link drops fails at once. The core's own
bounded buffer (`gateway_settings.buffer_size`) therefore stays the store for longer
outages, and the outage report on recovery comes from it.

### Steps

1. Pick the new version per semver above.
2. Bump `version` in `pyproject.toml`.
3. Update `README.md` / `ARCHITECTURE.md` if the contract changed, and add the
   release to `CHANGELOG.md`; note the new minimum `ironflock` version if it
   changed.
4. Commit on `main`, e.g. `Bulk buffer flush (v4.0.1)`.
5. Tag and push (tag == `pyproject.toml` version):

   ```bash
   git tag v5.1.0
   git push origin main --tags
   ```

   `just release X.Y.Z` does steps 2, 4 and 5: it runs the tests, bumps the
   version, commits, tags and pushes, and only from a clean `main`.

6. Re-pin each consuming app's `requirements.txt` to `@v5.1.0` (and bump its
   `ironflock` pin if this release raised the minimum), then redeploy.

### Re-pin the consuming apps

Every app that pins this repo — the collectors (`plc_collector`,
`iolink_collector`, `mtconnect_collector`, `bacnet_collector`,
`mqtt_collector`, `rest_collector`, `TRUMPF_QDS`, and `modbus_collector` and
`smartview`, which are still on v2) and `data_relay`, which imports
`collector_core.errors`. Find
them with `grep -rn collector_core.git ../*/requirements.txt ../*/*/requirements.txt`. An app keeps running on its old pinned tag
until you bump it, so apps can be migrated one at a time.

### Verify

In one app, install the new tag and smoke-test in demo mode before rolling out:

```bash
pip install --force-reinstall \
  "ironflock-collector-core @ git+https://github.com/IronFlockApps/collector_core.git@v5.1.0"
```

## LICENSE

Copyright 2026 Record Evolution GmbH
All rights reserved
