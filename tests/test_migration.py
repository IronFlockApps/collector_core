"""A gateway carries its rows of the v3 tables over to the asset model.

At every start, before the first reconcile pass, the core reads this
gateway's live rows of ``assets`` and its old per-datapoint switches and
writes, for each old asset, a connection, an asset without a type and the
asset's own datapoint rows, with ids derived from the old key. A row is
written only when its table has no row with that key yet, so a second run
writes nothing, an interrupted run is completed and nothing a user changed or
deleted afterwards is touched. The app's adapter says what its connection
columns and its datapoints are (``migrate_asset``).
"""

import asyncio
import json
import uuid
from datetime import datetime, timedelta, timezone

import pytest

import collector_core
from collector_core import collector as collector_module
from collector_core import migration
from collector_core.collector import Collector
from collector_core.migration import migrated_asset_id, migrated_connection_id
from fakes import (
    Adapter,
    FakeIF,
    asset,
    collector,
    connection,
    datapoint,
    ms,
    read_ones,
    start,
    stop,
    until,
)

APP = "TestCollector"
NEW_TABLES = ("connections", "asset_instances", "asset_datapoints")
OLD_TABLES = ("assets", "datapoints", "datapoint_settings", "assetstatus")


# ------------------------------------------------------------- an old app


def tag(dp, address=None, **extra):
    """One entry of a v3 datapoint spec, with v3's key names."""
    return {"id": dp, "name": dp.upper(), "units": "C", "address": address or f"DB1.{dp}", **extra}


def old_asset(name="Press 1", tsp=None, gateway_id=1, tags=None, **extra):
    """A row of v3's ``assets``: one connection with its spec."""
    tags = [tag("t")] if tags is None else tags
    return {"tsp": tsp or ms(1), "gateway_id": gateway_id, "asset_name": name,
            "datapoint_spec": json.dumps(tags), "collect_interval": 1,
            "driver": "s7", "host": "10.0.0.5", **extra}


def old_switch(asset_name="Press 1", dp="t", tsp=None, gateway_id=1, **extra):
    """A row of v3's ``datapoint_settings`` (or of v2's ``datapoints``)."""
    return {"tsp": tsp or ms(1), "gateway_id": gateway_id, "asset_name": asset_name,
            "datapoint_id": dp, **extra}


class Migrating(Adapter):
    """An app with installs on v3. Its old rows carry ``driver`` and
    ``host``, and a spec in JSON with v3's key names (``id``, ``units``)."""

    def __init__(self, read=read_ones, broken=()):
        super().__init__(read)
        self.broken = set(broken)
        self.asked = []

    def migrate_asset(self, old_asset):
        name = old_asset["asset_name"]
        self.asked.append(name)
        if name in self.broken:
            raise ValueError("the spec cannot be parsed")
        datapoints = []
        for entry in json.loads(old_asset.get("datapoint_spec") or "[]"):
            entry = dict(entry)
            datapoints.append({"datapoint_id": entry.pop("id", None),
                               "unit": entry.pop("units", None), **entry})
        return {"connection": {"driver": old_asset.get("driver"), "host": old_asset.get("host")},
                "datapoints": datapoints}


class Discovering(Migrating):
    """An app whose devices describe themselves."""

    async def discover_datapoints(self, connection, asset):
        return [{"datapoint_id": "rpm", "name": "Spindle speed", "address": "ns=2;s=rpm"},
                {"datapoint_id": "mode", "name": "Mode", "address": "ns=2;s=mode"}]


def migrating(fake, adapter=None, **kw):
    return collector(fake, adapter or Migrating(), app_name=APP, **kw)


def ids(name="Press 1", gateway_id=1):
    return (migrated_connection_id(APP, gateway_id, name), migrated_asset_id(APP, gateway_id, name))


def bare(row):
    return {column: value for column, value in row.items() if column != "tsp"}


def filled(row):
    """What a datapoint row sets: the row without ``tsp`` and without the
    columns that are ``None``."""
    return {column: value for column, value in bare(row).items() if value is not None}


def config_writes(fake):
    return [(table, row) for table, row in fake.written if table in NEW_TABLES]


def keys(fake, table):
    """The keys of all rows of a table users write, one entry per row."""
    columns = {"connections": ("connection_id",), "asset_instances": ("asset_id",),
               "asset_datapoints": ("asset_id", "datapoint_id")}[table]
    return [tuple(row[column] for column in columns) for row in fake.rows.get(table, [])]


def later(seconds=3600):
    """A tsp after everything this test wrote: a row the board saves now."""
    return (datetime.now(timezone.utc) + timedelta(seconds=seconds)).isoformat()


def _install():
    """A gateway on v3 with one connection of two datapoints, one of them
    stored on change."""
    return {
        "assets": [old_asset(tags=[tag("t"), tag("p", units="bar")])],
        "datapoint_settings": [old_switch(dp="t", change_detection=True)],
    }


async def _migrated(fake, adapter=None):
    """Start a gateway on the fake, wait for a reading, stop it."""
    c = migrating(fake, adapter)
    await start(c)
    await until(lambda: fake.writes("measurements"))
    await stop(c)
    return c


# -------------------------------------------------------------------- ids


def test_the_ids_never_change():
    # The recipe is part of the contract: these values are fixed for good.
    assert str(migration.MIGRATION_NAMESPACE) == "35a006a9-caee-42b2-ba2f-8282d6f4e6cb"
    assert migrated_connection_id("PLCCollector", 4711, "Press 1") == (
        "9d64998b-f13c-55ce-8f8c-25d640b80d50")
    assert migrated_asset_id("PLCCollector", 4711, "Press 1") == (
        "60deab48-3ca1-53f4-b0f6-47360b355ba0")


def test_the_recipe_is_a_chain_of_uuid5():
    for kind, derive in (("connection", migrated_connection_id), ("asset", migrated_asset_id)):
        value = uuid.uuid5(migration.MIGRATION_NAMESPACE, kind)
        for part in ("PLCCollector", "4711", "Füllanlage {3}"):
            value = uuid.uuid5(value, part)
        assert derive("PLCCollector", 4711, "Füllanlage {3}") == str(value)


def test_the_ids_are_stable_and_differ_by_kind_app_gateway_and_name():
    assert migrated_asset_id(APP, 4711, "Press 1") == migrated_asset_id(APP, 4711, "Press 1")
    assert migrated_connection_id(APP, 4711, "Press 1") == migrated_connection_id(APP, 4711, "Press 1")
    all_ids = {
        migrated_connection_id(APP, 4711, "Press 1"),
        migrated_asset_id(APP, 4711, "Press 1"),
        migrated_asset_id("OtherCollector", 4711, "Press 1"),
        migrated_asset_id(APP, 4712, "Press 1"),
        migrated_asset_id(APP, 4711, "Press 2"),
        migrated_asset_id(APP, 4711, "press 1"),   # a name is taken as it is
        migrated_asset_id(APP, 4711, "Press 1 "),
        migrated_asset_id(APP, 47, "11Press 1"),   # the fields do not run into each other
    }
    assert len(all_ids) == 8
    assert all(str(uuid.UUID(value)) == value and uuid.UUID(value).version == 5 for value in all_ids)


@pytest.mark.parametrize("gateway_id", [4711, 4711.0, "4711", "4711.0", " 4711 "])
def test_a_gateway_id_gives_one_id_in_every_form(gateway_id):
    assert migrated_asset_id(APP, gateway_id, "Press 1") == migrated_asset_id(APP, 4711, "Press 1")
    assert migrated_connection_id(APP, gateway_id, "Press 1") == (
        migrated_connection_id(APP, 4711, "Press 1"))


@pytest.mark.parametrize("app_name, gateway_id, asset_name", [
    ("", 1, "Press 1"), (None, 1, "Press 1"), (APP, None, "Press 1"), (APP, True, "Press 1"),
    (APP, 47.5, "Press 1"), (APP, "gw", "Press 1"), (APP, 1, ""), (APP, 1, "  "), (APP, 1, None),
])
def test_an_id_needs_an_app_a_whole_gateway_number_and_a_name(app_name, gateway_id, asset_name):
    with pytest.raises(ValueError):
        migrated_asset_id(app_name, gateway_id, asset_name)


def test_the_id_functions_are_public():
    assert collector_core.migrated_asset_id is migrated_asset_id
    assert collector_core.migrated_connection_id is migrated_connection_id
    assert collector_core.MIGRATION_NAMESPACE == migration.MIGRATION_NAMESPACE


# ------------------------------------------------------------ the mapping


async def test_one_old_asset_becomes_a_connection_an_asset_and_its_datapoints():
    fake = FakeIF(rows={
        "assets": [old_asset(collect_interval=5, demo_mode=True, enabled=False, tags=[
            tag("t", "DB1.DBD0", data_type="REAL", scale=0.1, demo_value=40, demo_variance=2),
            tag("p", "DB1.DBD4", units="bar", protocol={"word_order": "little"}),
        ])],
        "datapoint_settings": [
            old_switch(dp="t", change_detection=True, demo_value="55", enabled=True,
                       configured_by="board"),
            old_switch(dp="p", enabled=False, demo_variance=0.5),
        ],
    })
    c = migrating(fake)
    await start(c)
    await stop(c)
    cid, aid = ids()
    assert [bare(row) for row in fake.writes("connections")] == [{
        "connection_id": cid, "name": "Press 1", "gateway_id": 1, "collect_interval": 5,
        "demo_mode": True, "driver": "s7", "host": "10.0.0.5",
        "configured_by": "migration", "deleted": False,
    }]
    assert [bare(row) for row in fake.writes("asset_instances")] == [{
        "asset_id": aid, "name": "Press 1", "connection_id": cid, "enabled": False,
        "configured_by": "migration", "deleted": False,
    }]
    assert [filled(row) for row in fake.writes("asset_datapoints")] == [
        {"asset_id": aid, "datapoint_id": "t", "name": "T", "unit": "C", "data_type": "REAL",
         "scale": 0.1, "address": "DB1.DBD0", "demo_value": "55", "demo_variance": 2,
         "change_detection": True, "configured_by": "migration", "deleted": False},
        {"asset_id": aid, "datapoint_id": "p", "name": "P", "unit": "bar", "address": "DB1.DBD4",
         "protocol": {"word_order": "little"}, "demo_variance": 0.5,
         "configured_by": "migration", "deleted": False},
    ]
    assert all(row.get("tsp") for _, row in config_writes(fake))
    assert not {table for table, _ in fake.written} & set(OLD_TABLES)
    # the old switch paused the whole connection: now the asset is paused
    assert fake.statuses(aid) == ["paused"]
    infos = [r for r in fake.reported if r[1] == "info"]
    assert [r[2] for r in infos] == ["1 connection was carried over to the asset model."]
    assert "Press 1" in infos[0][0]


async def test_the_core_columns_win_over_the_hooks():
    class Greedy(Migrating):
        def migrate_asset(self, old_asset):
            return {"connection": {
                "host": "10.0.0.5", "connection_id": "mine", "name": "Mine", "gateway_id": 99,
                "collect_interval": 99, "enabled": False, "demo_mode": True,
                "configured_by": "board", "deleted": True, "tsp": ms(1), "latest_flag": True,
            }}

    fake = FakeIF(rows={"assets": [old_asset(collect_interval=None)]})
    c = migrating(fake, Greedy())
    await start(c)
    await stop(c)
    cid, aid = ids()
    (row,) = fake.writes("connections")
    assert bare(row) == {"host": "10.0.0.5", "connection_id": cid, "name": "Press 1",
                         "gateway_id": 1, "configured_by": "migration", "deleted": False}
    assert row["tsp"] != ms(1)
    assert [bare(row) for row in fake.writes("asset_instances")] == [{
        "asset_id": aid, "name": "Press 1", "connection_id": cid,
        "configured_by": "migration", "deleted": False,
    }]
    assert not fake.writes("asset_datapoints")


async def test_a_migrated_asset_collects_in_the_same_start():
    fake = FakeIF(rows=_install())
    c = await _migrated(fake)
    cid, aid = ids()
    assert [s.connection["connection_id"] for s in c.adapter.sessions] == [cid]
    resolved = {row["datapoint_id"]: row for row in fake.writes("resolved_datapoints")}
    assert sorted(resolved) == ["p", "t"]
    assert resolved["t"]["source"] == "asset" and resolved["t"]["change_detection"] is True
    assert resolved["t"]["address"] == "DB1.t" and resolved["p"]["unit"] == "bar"
    assert fake.statuses(aid) == ["online"]
    # every row once: the rows that come back from the subscriptions change nothing
    assert len(fake.writes("resolved_datapoints")) == 2


async def test_the_rows_are_served_without_waiting_for_the_subscription():
    fake = FakeIF(rows=_install())
    fake.echo = False
    await _migrated(fake)
    _, aid = ids()
    (reading, *_) = fake.writes("measurements")
    assert reading["asset_id"] == aid and sorted(reading["data"]) == ["p", "t"]


async def test_a_reading_keeps_the_old_name_and_gateway():
    """End to end: old rows in, ``run()``, and the first reading is found by
    the old filter and carries the derived asset id."""
    fake = FakeIF(rows=_install())
    for row in fake.rows["assets"] + fake.rows["datapoint_settings"]:
        row["gateway_id"] = 4711.0  # as a numeric column may come back
    c = Collector(device_name="gw", device_key=4711, adapter=Migrating(), app_name=APP)
    c.set_ironflock(fake)
    task = asyncio.ensure_future(c.run())
    await until(lambda: fake.writes("measurements"))
    task.cancel()
    for background in list(c._background):
        background.cancel()
    await stop(c)
    reading = fake.writes("measurements")[0]
    assert reading["asset_id"] == migrated_asset_id(APP, 4711, "Press 1")
    assert reading["asset_name"] == "Press 1" and reading["gateway_id"] == 4711
    assert reading["data"] == {"t": {"name": "T", "units": "C", "value": 1},
                               "p": {"name": "P", "units": "bar", "value": 1}}
    assert [r[2] for r in fake.reported if r[1] == "info"] == [
        "1 connection was carried over to the asset model."]


# ------------------------------------------------------------ idempotence


async def test_a_second_run_writes_nothing():
    fake = FakeIF(rows=_install())
    await _migrated(fake)
    fake.written.clear()
    fake.reported.clear()
    second = await _migrated(fake)
    assert {table for table, _ in fake.written} == {"measurements"}
    assert not fake.reported
    assert second.adapter.asked == ["Press 1"]
    for table in NEW_TABLES:
        assert len(keys(fake, table)) == len(set(keys(fake, table))), table


@pytest.mark.parametrize("accepted", range(7))
async def test_an_interrupted_run_is_completed_at_the_next_start(accepted):
    """Two old assets are seven rows. Whatever number of them the platform
    took before the link broke, the next start writes exactly the others."""
    fake = FakeIF(rows={
        "assets": [old_asset("Press 1", tags=[tag("t"), tag("p")]), old_asset("Press 2")],
        "datapoint_settings": [old_switch("Press 2", "t", change_detection=True)],
    })
    fake.rows_until_refused = accepted
    first = migrating(fake)
    await start(first)
    await stop(first)
    assert len(config_writes(fake)) == accepted
    assert first._migration_pending() is False  # stopped; a running gateway tries again

    fake.rows_until_refused = None
    second = migrating(fake)
    await start(second)
    await until(lambda: {row["asset_id"] for row in fake.writes("measurements")}
                == {ids("Press 1")[1], ids("Press 2")[1]})
    await stop(second)
    assert sorted(keys(fake, "connections")) == sorted([(ids("Press 1")[0],), (ids("Press 2")[0],)])
    assert sorted(keys(fake, "asset_instances")) == sorted([(ids("Press 1")[1],), (ids("Press 2")[1],)])
    assert sorted(keys(fake, "asset_datapoints")) == sorted([
        (ids("Press 1")[1], "p"), (ids("Press 1")[1], "t"), (ids("Press 2")[1], "t")])
    (kept,) = [row for row in fake.rows["asset_datapoints"] if row["asset_id"] == ids("Press 2")[1]]
    assert kept["change_detection"] is True


async def test_an_asset_is_served_only_once_all_its_rows_are_written():
    # the datapoint rows first, then the asset, then the connection
    fake = FakeIF(rows=_install())
    c = migrating(fake)
    await start(c)
    await stop(c)
    assert [table for table, _ in config_writes(fake)] == [
        "asset_datapoints", "asset_datapoints", "asset_instances", "connections"]


async def test_a_row_edited_after_the_migration_stays():
    fake = FakeIF(rows=_install())
    await _migrated(fake)
    cid, aid = ids()
    fake.rows["connections"].append({"tsp": later(), "connection_id": cid, "name": "Line PLC",
                                     "gateway_id": 1, "collect_interval": 1, "host": "10.0.0.9",
                                     "configured_by": "board"})
    fake.rows["asset_instances"].append({"tsp": later(), "asset_id": aid, "name": "Press one",
                                         "connection_id": cid, "configured_by": "board"})
    fake.rows["asset_datapoints"].append({"tsp": later(), "asset_id": aid, "datapoint_id": "t",
                                          "name": "Oil temperature", "address": "DB9.t",
                                          "configured_by": "board"})
    fake.written.clear()
    second = await _migrated(fake)
    assert not config_writes(fake)
    assert second.connections[cid]["host"] == "10.0.0.9"
    reading = fake.writes("measurements")[0]
    assert reading["asset_name"] == "Press one"
    assert reading["data"]["t"]["name"] == "Oil temperature"
    assert second.resolved[aid]["t"]["address"] == "DB9.t"
    assert second.resolved[aid]["t"]["change_detection"] is False  # the board's row says so


async def test_a_deleted_migrated_asset_does_not_come_back():
    fake = FakeIF(rows=_install())
    await _migrated(fake)
    cid, aid = ids()
    fake.rows["asset_instances"].append({"tsp": later(), "asset_id": aid, "deleted": True})
    fake.written.clear()
    second = migrating(fake)
    await start(second)
    await stop(second)
    assert not config_writes(fake)
    assert aid not in second.resolved and not second.adapter.sessions
    assert not fake.writes("measurements")


async def test_a_deleted_migrated_connection_or_datapoint_does_not_come_back():
    fake = FakeIF(rows=_install())
    await _migrated(fake)
    cid, aid = ids()
    fake.rows["connections"].append({"tsp": later(), "connection_id": cid, "gateway_id": 1,
                                     "deleted": True})
    fake.rows["asset_datapoints"].append({"tsp": later(), "asset_id": aid, "datapoint_id": "p",
                                          "deleted": True})
    fake.written.clear()
    second = migrating(fake)
    await start(second)
    await stop(second)
    assert not config_writes(fake)
    assert not second.adapter.sessions


async def test_nothing_is_completed_for_an_asset_a_user_deleted():
    # a run was interrupted before the connection row; the user deleted the asset
    cid, aid = ids()
    fake = FakeIF(rows={**_install(),
                        "asset_instances": [{"tsp": ms(5), "asset_id": aid, "deleted": True}]})
    c = migrating(fake)
    await start(c)
    await stop(c)
    assert not config_writes(fake) and c.adapter.asked == []


async def test_a_datapoint_the_hook_derives_later_is_added():
    # a later release of the app parses one more datapoint of the old spec
    fake = FakeIF(rows={"assets": [old_asset(tags=[tag("t")])]})
    await _migrated(fake)
    fake.rows["assets"] = [old_asset(tags=[tag("t", name="changed"), tag("p")])]
    fake.written.clear()
    await _migrated(fake)
    _, aid = ids()
    assert [(table, row["datapoint_id"]) for table, row in config_writes(fake)] == [
        ("asset_datapoints", "p")]
    assert [row["name"] for row in fake.rows["asset_datapoints"] if row["datapoint_id"] == "t"] == ["T"]


# ------------------------------------------------------------ the old rows


async def test_an_old_asset_whose_latest_row_is_deleted_is_not_migrated():
    fake = FakeIF(rows={"assets": [
        old_asset("Gone", tsp=ms(1)), old_asset("Gone", tsp=ms(2), deleted=True),
        old_asset("Back", tsp=ms(1), deleted=True), old_asset("Back", tsp=ms(2), deleted=None),
    ]})
    c = migrating(fake)
    await start(c)
    await stop(c)
    assert [row["name"] for row in fake.writes("connections")] == ["Back"]
    assert c.adapter.asked == ["Back"]


@pytest.mark.parametrize("spec", [None, "", "[]"])
async def test_an_old_asset_without_a_spec_becomes_a_connection_and_an_asset(spec):
    fake = FakeIF(rows={"assets": [old_asset(datapoint_spec=spec)]})
    c = migrating(fake)
    await start(c)
    await stop(c)
    cid, aid = ids()
    assert [row["connection_id"] for row in fake.writes("connections")] == [cid]
    assert [row["asset_id"] for row in fake.writes("asset_instances")] == [aid]
    assert not fake.writes("asset_datapoints")
    assert not c.adapter.sessions  # nothing to read yet


async def test_rows_without_a_gateway_or_a_name_are_skipped():
    rows = [old_asset("No gateway", gateway_id=None), old_asset(None), old_asset("  "),
            old_asset("Other", gateway_id=2), old_asset("Mine")]
    assert list(migration.live_old_assets(rows, 1)) == ["Mine"]
    switches = [old_switch("Mine", "t"), old_switch("Mine", None), old_switch(None, "t"),
                old_switch("Mine", "x", gateway_id=None), old_switch("Mine", "y", gateway_id=2)]
    assert {name: sorted(rows) for name, rows in migration.old_switches(switches, 1).items()} == {
        "Mine": ["t"]}

    fake = FakeIF(rows={"assets": rows})
    c = migrating(fake)
    await start(c)
    await stop(c)
    assert [row["name"] for row in fake.writes("connections")] == ["Mine"]
    assert c.adapter.asked == ["Mine"]


async def test_each_gateway_migrates_only_its_own_rows():
    fake = FakeIF(rows={
        "assets": [old_asset("Press 1", gateway_id=1), old_asset("Press 1", gateway_id=2),
                   old_asset("Mill", gateway_id=2)],
        "datapoint_settings": [old_switch("Press 1", "t", gateway_id=2, change_detection=True)],
    })
    one = migrating(fake)
    two = Collector(device_name="gw2", device_key=2, adapter=Migrating(), app_name=APP)
    two.set_ironflock(fake)
    await asyncio.gather(start(one), start(two))
    await until(lambda: len({row["asset_id"] for row in fake.writes("measurements")}) == 3)
    await stop(one)
    await stop(two)
    by_gateway = {}
    for row in fake.writes("connections"):
        by_gateway.setdefault(row["gateway_id"], []).append(row["name"])
    assert by_gateway == {1: ["Press 1"], 2: ["Mill", "Press 1"]}
    for table in NEW_TABLES:
        assert len(keys(fake, table)) == len(set(keys(fake, table))), table
    assert ids("Press 1", 1)[1] != ids("Press 1", 2)[1]
    assert [s.connection["gateway_id"] for s in one.adapter.sessions] == [1]
    assert sorted(two.resolved) == sorted([ids("Press 1", 2)[1], ids("Mill", 2)[1]])
    assert two.resolved[ids("Press 1", 2)[1]]["t"]["change_detection"] is True
    assert one.resolved[ids("Press 1", 1)[1]]["t"]["change_detection"] is False
    readings = {(row["gateway_id"], row["asset_name"]) for row in fake.writes("measurements")}
    assert readings == {(1, "Press 1"), (2, "Press 1"), (2, "Mill")}


async def test_a_gateway_that_never_ran_v3_is_migrated():
    # It last ran a release from before v3: its assets rows have gateway_id,
    # and there is not one datapoint_settings row.
    fake = FakeIF(rows={"assets": [old_asset(tags=[tag("t"), tag("p")])]})
    await _migrated(fake)
    _, aid = ids()
    assert sorted(row["datapoint_id"] for row in fake.writes("asset_datapoints")) == ["p", "t"]
    assert all(row["change_detection"] is None for row in fake.writes("asset_datapoints"))
    assert sorted(fake.writes("measurements")[0]["data"]) == ["p", "t"]


# ----------------------------------------------------------- the switches


async def test_a_switched_off_old_datapoint_is_migrated_and_collected():
    fake = FakeIF(rows={
        "assets": [old_asset(tags=[tag("t"), tag("p")])],
        "datapoint_settings": [old_switch(dp="p", enabled=False)],
    })
    await _migrated(fake)
    rows = {row["datapoint_id"]: row for row in fake.writes("asset_datapoints")}
    assert sorted(rows) == ["p", "t"]
    assert not any("enabled" in row for row in rows.values())
    assert sorted(fake.writes("measurements")[0]["data"]) == ["p", "t"]


async def test_the_switches_of_an_app_on_the_v2_layout_are_read_from_datapoints():
    class OnV2Layout(Migrating):
        migration_switch_table = "datapoints"

    fake = FakeIF(rows={
        "assets": [old_asset(tags=[tag("t"), tag("p"), tag("q")])],
        "datapoints": [
            old_switch(dp="t", name="T", units="C", enabled=False, change_detection=True),
            old_switch(dp="p", name="P", units="C", enabled=True, change_detection=False),
            old_switch(dp="q", name="Q", change_detection=True, deleted=True),  # a datapoint that is gone
        ],
        "datapoint_settings": [old_switch(dp="p", change_detection=True)],  # not this app's table
    })
    await _migrated(fake, OnV2Layout())
    assert "datapoint_settings" not in {table for _, table in fake.log}
    rows = {row["datapoint_id"]: row for row in fake.writes("asset_datapoints")}
    assert rows["t"]["change_detection"] is True and rows["p"]["change_detection"] is False
    assert rows["q"]["change_detection"] is None
    assert not any("enabled" in row or "units" in row for row in rows.values())
    assert sorted(fake.writes("measurements")[0]["data"]) == ["p", "q", "t"]


async def test_an_app_without_switches_reads_no_switch_table():
    class NoSwitches(Migrating):
        migration_switch_table = None

    fake = FakeIF(rows={**_install(), "datapoints": [old_switch(dp="t", change_detection=True)]})
    await _migrated(fake, NoSwitches())
    assert not {table for _, table in fake.log} & {"datapoint_settings", "datapoints"}
    assert all(row["change_detection"] is None for row in fake.writes("asset_datapoints"))


async def test_the_hooks_change_detection_is_kept_unless_the_switch_row_says_otherwise():
    fake = FakeIF(rows={
        "assets": [old_asset(tags=[tag("t", change_detection=True), tag("p", change_detection=True)])],
        "datapoint_settings": [old_switch(dp="p", change_detection=False)],
    })
    await _migrated(fake)
    rows = {row["datapoint_id"]: row for row in fake.writes("asset_datapoints")}
    assert rows["t"]["change_detection"] is True and rows["p"]["change_detection"] is False


async def test_the_switch_of_a_discovered_datapoint_becomes_a_row_of_its_own():
    fake = FakeIF(rows={
        "assets": [old_asset(tags=[])],
        "datapoint_settings": [
            old_switch(dp="rpm", change_detection=True, demo_value="900", enabled=False),
            old_switch(dp="mode", demo_variance=0.2),
            old_switch(dp="idle", enabled=False),            # says nothing that is carried over
            old_switch(dp="load", change_detection=False),   # the same
        ],
    })
    c = migrating(fake, Discovering())
    await start(c)
    _, aid = ids()
    await until(lambda: c.resolved.get(aid, {}).get("rpm", {}).get("source") == "discovered")
    await stop(c)
    assert [filled(row) for row in fake.writes("asset_datapoints")] == [
        {"asset_id": aid, "datapoint_id": "mode", "demo_variance": 0.2,
         "configured_by": "migration", "deleted": False},
        {"asset_id": aid, "datapoint_id": "rpm", "change_detection": True, "demo_value": "900",
         "configured_by": "migration", "deleted": False},
    ]
    rpm = c.resolved[aid]["rpm"]
    assert rpm["source"] == "discovered" and rpm["change_detection"] is True
    assert rpm["name"] == "Spindle speed" and rpm["demo_value"] == "900"


async def test_without_discovery_the_switch_of_an_unknown_datapoint_is_dropped():
    # The datapoint left the spec, its switch row stayed. Carried over, it
    # would be a datapoint without an address.
    fake = FakeIF(rows={
        "assets": [old_asset(tags=[tag("t")])],
        "datapoint_settings": [old_switch(dp="removed", change_detection=True, demo_value="1")],
    })
    c = await _migrated(fake)
    _, aid = ids()
    assert [row["datapoint_id"] for row in fake.writes("asset_datapoints")] == ["t"]
    assert sorted(c.resolved[aid]) == ["t"]


# ---------------------------------------------------------------- the hook


async def _run(fake, adapter, prepare=None, **kw):
    """Run the collector's startup (background loops stubbed) and stop it."""
    c = collector(fake, adapter, **kw)

    async def idle(*args):
        pass

    c._flush_loop = c._reassert_loop = c.register_gateway = idle
    c.adapter.start_background = idle
    if prepare is not None:
        prepare(c)
    task = asyncio.ensure_future(c.run())
    await asyncio.sleep(0.01)
    task.cancel()
    await stop(c)
    return c


async def test_an_app_without_the_hook_never_reads_the_old_tables():
    fake = FakeIF(rows={**_install(), "connections": [connection("c1")],
                        "asset_instances": [asset("a1")], "asset_datapoints": [datapoint()]})
    c = await _run(fake, Adapter())
    assert not {table for _, table in fake.log} & set(OLD_TABLES)
    assert not config_writes(fake)
    assert c.adapter.sessions and await c.migrate_old_assets() == []


async def test_run_migrates_before_it_applies_the_configuration():
    fake = FakeIF(rows=_install())
    seen = []

    def spy_on_reconcile(c):
        reconcile = c.reconcile

        async def spy():
            seen.append(len(fake.writes("connections")))
            await reconcile()

        c.reconcile = spy

    c = await _run(fake, Migrating(), prepare=spy_on_reconcile, app_name=APP)
    assert seen[0] == 1  # the first pass already serves the migrated connection
    assert c.adapter.sessions and fake.writes("measurements")
    assert [r[1] for r in fake.reported] == ["info"]  # and not "no connections configured"


async def test_an_app_with_the_hook_needs_its_name():
    with pytest.raises(ValueError, match="app_name"):
        collector(FakeIF(), Migrating())
    with pytest.raises(ValueError, match="app_name"):
        collector(FakeIF(), Migrating(), app_name=" ")
    assert collector(FakeIF(), Adapter()).app_name is None  # nothing to migrate: no name needed


def test_an_unknown_switch_table_is_refused():
    class Typo(Migrating):
        migration_switch_table = "datapoint_setting"

    with pytest.raises(ValueError, match="migration_switch_table"):
        collector(FakeIF(), Typo(), app_name=APP)


async def test_a_hook_that_raises_skips_that_asset_only():
    fake = FakeIF(rows={"assets": [old_asset("Press 1"), old_asset("Press 2"), old_asset("Press 3")]})
    c = migrating(fake, Migrating(broken={"Press 2"}))
    await start(c)
    await until(lambda: len({row["asset_id"] for row in fake.writes("measurements")}) == 2)
    await c.migrate_old_assets()  # another pass in the same run
    await stop(c)
    assert sorted(row["name"] for row in fake.writes("connections")) == ["Press 1", "Press 3"]
    assert c._migration_pending() is False  # not tried again before the next start
    warnings = [r for r in fake.reported if r[1] == "warn"]
    assert len(warnings) == 1  # once, with its name
    assert warnings[0][0].startswith("Press 2: ") and "the spec cannot be parsed" in warnings[0][0]
    assert warnings[0][2].startswith("'Press 2' could not be carried over")
    assert [r[2] for r in fake.reported if r[1] == "info"] == [
        "2 connections were carried over to the asset model."]

    # the next start, with the app fixed, carries it over
    fake.written.clear()
    fake.reported.clear()
    second = migrating(fake)
    await start(second)
    await stop(second)
    assert [row["name"] for row in fake.writes("connections")] == ["Press 2"]
    assert not [r for r in fake.reported if r[1] == "warn"]


async def test_a_hook_that_fails_for_a_migrated_asset_is_not_reported():
    fake = FakeIF(rows=_install())
    await _migrated(fake)
    fake.written.clear()
    fake.reported.clear()
    await _migrated(fake, Migrating(broken={"Press 1"}))
    assert not config_writes(fake) and not fake.reported


@pytest.mark.parametrize("result", [None, "nothing", {"connection": "s7"}, {"datapoints": "t"}])
async def test_an_asset_the_hook_does_not_map_is_left_alone(result):
    class Odd(Migrating):
        def migrate_asset(self, old_asset):
            return result if old_asset["asset_name"] == "Odd" else super().migrate_asset(old_asset)

    fake = FakeIF(rows={"assets": [old_asset("Odd"), old_asset("Press 1")]})
    c = migrating(fake, Odd())
    await start(c)
    await stop(c)
    assert [row["name"] for row in fake.writes("connections")] == ["Press 1"]
    warnings = [r for r in fake.reported if r[1] == "warn"]
    assert len(warnings) == (0 if result is None else 1)  # None means "not this one"


async def test_the_hook_may_be_a_coroutine():
    class Slow(Migrating):
        async def migrate_asset(self, old_asset):
            await asyncio.sleep(0)
            return Migrating.migrate_asset(self, old_asset)

    fake = FakeIF(rows=_install())
    await _migrated(fake, Slow())
    assert len(fake.writes("asset_datapoints")) == 2


async def test_datapoints_without_an_id_are_left_out_and_a_double_id_is_one_datapoint():
    class Sloppy(Migrating):
        def migrate_asset(self, old_asset):
            return {"datapoints": [
                {"datapoint_id": "t", "name": "T", "address": "DB1.DBD0", "protocol": {"a": 1}},
                {"name": "no id", "address": "DB1.DBD4"},
                {"datapoint_id": "", "address": "DB1.DBD8"},
                "not a datapoint",
                {"datapoint_id": "t", "unit": "C", "address": "DB1.DBD12", "protocol": {"b": 2},
                 "path": "an old column"},
                {"datapoint_id": 7, "address": "DB1.DBD16"},
            ]}

    fake = FakeIF(rows={"assets": [old_asset()]})
    c = migrating(fake, Sloppy())
    await start(c)
    await stop(c)
    _, aid = ids()
    assert [filled(row) for row in fake.writes("asset_datapoints")] == [
        {"asset_id": aid, "datapoint_id": "t", "name": "T", "unit": "C", "address": "DB1.DBD12",
         "protocol": {"a": 1, "b": 2}, "configured_by": "migration", "deleted": False},
        {"asset_id": aid, "datapoint_id": "7", "address": "DB1.DBD16",
         "configured_by": "migration", "deleted": False},
    ]
    warnings = [r for r in fake.reported if r[1] == "warn"]
    assert len(warnings) == 1 and warnings[0][2] == (
        "'Press 1' was carried over to the asset model, but not all of its datapoints.")
    assert "3 datapoint(s) without a datapoint_id" in warnings[0][0] and ": t" in warnings[0][0]

    # said when the rows are written, not at every later start
    fake.reported.clear()
    second = migrating(fake, Sloppy())
    await start(second)
    await stop(second)
    assert not fake.reported


async def test_what_the_hook_left_out_of_an_old_row_is_reported_once_with_the_assets_name():
    """The app reads the old spec; only it knows which entries the old
    version skipped, or that the spec could not be read at all."""
    class Partial(Migrating):
        def migrate_asset(self, old_asset):
            mapping = super().migrate_asset(old_asset)
            name = old_asset["asset_name"]
            if name == "Press 1":
                mapping["left_out"] = ["duplicate name: T", "", None, "entry without an address"]
                mapping["datapoints"].append({"name": "no id"})
            elif name == "Press 2":
                mapping = {**mapping, "datapoints": [], "left_out": "the spec is not valid YAML"}
            return mapping

    fake = FakeIF(rows={"assets": [old_asset("Press 1"), old_asset("Press 2"), old_asset("Press 3")]})
    c = migrating(fake, Partial())
    await start(c)
    await stop(c)
    # every asset is carried over, with what the hook did return
    assert sorted(row["name"] for row in fake.writes("connections")) == ["Press 1", "Press 2", "Press 3"]
    assert sorted(row["name"] for row in fake.writes("asset_instances")) == ["Press 1", "Press 2", "Press 3"]
    assert [row["asset_id"] for row in fake.writes("asset_datapoints")] == [
        ids("Press 1")[1], ids("Press 3")[1]]
    warnings = sorted(r for r in fake.reported if r[1] == "warn")
    assert [w[2] for w in warnings] == [
        "'Press 1' was carried over to the asset model, but not all of its datapoints.",
        "'Press 2' was carried over to the asset model, but not all of its datapoints."]
    # the hook's texts first, in its order, then what the core left out
    assert warnings[0][0] == (
        "Press 1: carried over to the asset model, but: duplicate name: T; "
        "entry without an address; 1 datapoint(s) without a datapoint_id were left out")
    assert warnings[1][0] == (
        "Press 2: carried over to the asset model, but: the spec is not valid YAML")

    # said when the rows are written, not at every later start
    fake.reported.clear()
    second = migrating(fake, Partial())
    await start(second)
    await stop(second)
    assert not fake.reported


@pytest.mark.parametrize("left_out", [{"t": "why"}, 7])
async def test_left_out_of_the_wrong_shape_skips_the_asset_like_any_wrong_mapping(left_out):
    class Odd(Migrating):
        def migrate_asset(self, old_asset):
            return {**super().migrate_asset(old_asset), "left_out": left_out}

    fake = FakeIF(rows={"assets": [old_asset()]})
    c = migrating(fake, Odd())
    await start(c)
    await stop(c)
    assert not config_writes(fake)
    warnings = [r for r in fake.reported if r[1] == "warn"]
    assert len(warnings) == 1 and "left_out" in warnings[0][0]


async def test_braces_in_an_old_address_stay_literal():
    fake = FakeIF(rows={"assets": [old_asset(tags=[
        tag("t", "ns=2;s={Line}.Temp", protocol={"path": "{a}/b}", "slave_id": 3}),
        tag("p", "DB1.DBD4", protocol='{"topic": "plant/{line}"}'),
    ])]})
    c = await _migrated(fake)
    _, aid = ids()
    rows = {row["datapoint_id"]: row for row in fake.writes("asset_datapoints")}
    assert rows["t"]["address"] == "ns=2;s={{Line}}.Temp"
    assert rows["t"]["protocol"] == {"path": "{{a}}/b}}", "slave_id": 3}
    assert rows["p"]["protocol"] == {"topic": "plant/{{line}}"}
    # resolved, the old texts are back, and nothing asks for a parameter
    assert c.resolved[aid]["t"]["address"] == "ns=2;s={Line}.Temp"
    assert c.resolved[aid]["t"]["protocol"] == {"path": "{a}/b}", "slave_id": 3}
    assert c.resolved[aid]["p"]["protocol"] == {"topic": "plant/{line}"}
    assert not c._resolve_detail[aid]


# ---------------------------------------------------------------- failures


@pytest.mark.parametrize("table", ["assets", "datapoint_settings"])
async def test_a_refused_read_of_the_old_tables_aborts_and_is_tried_again(table, fast_sleep):
    fake = FakeIF(rows=_install())
    fake.fail_reads.add(table)
    c = migrating(fake)
    await start(c)
    await until(lambda: len([q for q in fake.queries if q[0] == table]) >= 3)
    # never without the switches: such rows would be skipped for good later
    assert not config_writes(fake) and c._migration_pending()
    fake.fail_reads.clear()
    await until(lambda: fake.writes("measurements"))
    await stop(c)
    assert c._migration_pending() is False
    warnings = [r for r in fake.reported if r[1] == "warn"]
    assert len(warnings) == 1 and "keeps trying" in warnings[0][2]
    (row,) = [row for row in fake.writes("asset_datapoints") if row["datapoint_id"] == "t"]
    assert row["change_detection"] is True
    assert len(fake.writes("connections")) == 1


@pytest.mark.parametrize("table", NEW_TABLES)
async def test_no_row_is_written_before_every_read_succeeded(table):
    fake = FakeIF(rows=_install())
    c = migrating(fake)
    await c.follow_asset_model()
    fake.fail_reads.add(table)
    with pytest.raises(RuntimeError, match="refused"):
        await c.migrate_old_assets()
    assert not fake.written


async def test_a_refused_write_is_tried_again(fast_sleep):
    fake = FakeIF(rows=_install())
    fake.fail_writes.add("asset_instances")
    c = migrating(fake)
    await start(c)
    await until(lambda: len([q for q in fake.queries if q[0] == "assets"]) >= 3)
    assert c._migration_pending() and not c.adapter.sessions
    assert not fake.writes("connections")  # the connection comes last
    fake.fail_writes.clear()
    await until(lambda: fake.writes("measurements"))
    await stop(c)
    for table in NEW_TABLES:
        assert len(keys(fake, table)) == len(set(keys(fake, table))), table
    assert [r[1] for r in fake.reported] == ["warn", "info"]


async def test_an_asset_the_platform_refuses_does_not_hold_up_the_others(fast_sleep):
    class Refusing(FakeIF):
        async def append_to_table(self, table, row):
            if table == "asset_instances" and row.get("name") == "Press 1":
                raise RuntimeError("row refused")
            await super().append_to_table(table, row)

    fake = Refusing(rows={"assets": [old_asset("Press 1"), old_asset("Press 2")]})
    c = migrating(fake)
    await start(c)
    # the first pass stops at Press 1; the next one takes it last
    await until(lambda: [row["asset_name"] for row in fake.writes("measurements")][:1] == ["Press 2"])
    await stop(c)
    assert [row["name"] for row in fake.writes("connections")] == ["Press 2"]
    assert len([r for r in fake.reported if r[1] == "warn"]) == 1


@pytest.mark.parametrize("echo", [True, False])
async def test_the_gateway_collects_what_it_has_while_the_migration_waits(echo, fast_sleep):
    fake = FakeIF(rows={**_install(), "connections": [connection("c1")],
                        "asset_instances": [asset("a1")], "asset_datapoints": [datapoint()]})
    fake.echo = echo  # a later pass serves its rows too without the subscription
    fake.fail_reads.add("assets")
    c = migrating(fake)
    await start(c)
    await until(lambda: fake.writes("measurements"))
    assert {row["asset_id"] for row in fake.writes("measurements")} == {"a1"}
    assert c._migration_pending()
    fake.fail_reads.clear()
    _, aid = ids()
    await until(lambda: aid in {row["asset_id"] for row in fake.writes("measurements")})
    await stop(c)


async def test_a_waiting_migration_is_not_reported_as_no_connections():
    fake = FakeIF(rows=_install())
    fake.fail_reads.add("assets")
    c = await _run(fake, Migrating(), app_name=APP)
    assert c._migration_pending() is False  # cancelled by stop
    assert [r[1] for r in fake.reported] == ["warn"]
    assert "could not carry over" in fake.reported[0][2]


async def test_forward_only_gateways_migrate_too():
    fake = FakeIF(rows=_install())
    c = migrating(fake, store_data=False)
    await start(c)
    await until(lambda: c.adapter.reads)
    await stop(c)
    assert {table for table, _ in fake.written} == set(NEW_TABLES)
    assert len(fake.writes("asset_datapoints")) == 2
    _, aid = ids()
    assert sorted(c.resolved[aid]) == ["p", "t"]


async def test_a_full_read_is_read_again_in_parts(monkeypatch):
    """One read returns at most READ_LIMIT rows. The migration decides by its
    reads what it writes, so it never works with a short one."""
    monkeypatch.setattr(collector_module, "READ_LIMIT", 3)
    tags = [tag("a"), tag("b")]
    fake = FakeIF(rows={
        "assets": [old_asset("M1", tags=tags), old_asset("M2", tags=tags)],
        "datapoint_settings": [old_switch(name, dp, change_detection=True)
                               for name in ("M1", "M2") for dp in ("a", "b")],
    })
    first = migrating(fake)
    await first.follow_asset_model()
    assert await first.migrate_old_assets() == ["M1", "M2"]
    rows = fake.writes("asset_datapoints")
    assert len(rows) == 4 and all(row["change_detection"] is True for row in rows)
    by_name = [f for table, params in fake.queries if table == "datapoint_settings"
               for f in params["filterAnd"] if f.get("column") == "asset_name"]
    assert sorted(f["value"] for f in by_name) == [["M1"], ["M1", "M2"], ["M2"]]

    # the four datapoint rows in place do not fit into one read either
    fake.written.clear()
    second = migrating(fake)
    await second.follow_asset_model()
    assert await second.migrate_old_assets() == []
    assert not fake.written


async def test_rows_that_do_not_fit_into_one_read_stop_the_pass(monkeypatch):
    monkeypatch.setattr(collector_module, "READ_LIMIT", 2)
    fake = FakeIF(rows={"assets": [old_asset(tags=[tag("a"), tag("b")])]})
    c = migrating(fake)
    await c.follow_asset_model()
    assert await c.migrate_old_assets() == ["Press 1"]
    fake.written.clear()
    with pytest.raises(RuntimeError, match="more rows"):
        await c.migrate_old_assets()
    assert not fake.written


# ------------------------------------------------------------- the planning


def test_every_datapoint_row_of_an_asset_has_the_same_columns():
    # An asset's rows are one bulk write: a row that sets little has the
    # columns of a row that sets much, None where nothing is set.
    mapping = {"datapoints": [
        {"datapoint_id": "t", "name": "T", "unit": "C", "data_type": "REAL", "scale": 0.1,
         "semantic": "temperature", "values": {"0": "off"}, "description": "d", "demo_value": 1,
         "demo_variance": 2, "address": "DB1.DBD0", "protocol": {"a": 1}, "collect": True, "change_detection": True},
        {"datapoint_id": "p"},
    ]}
    switches = {"rpm": {"change_detection": True}}
    plan = migration.migrated_rows(APP, 1, old_asset(), mapping, switches, discovers=True)
    assert [row["datapoint_id"] for row in plan.datapoints] == ["t", "p", "rpm"]
    columns = [list(row) for row in plan.datapoints]
    assert columns[0] == columns[1] == columns[2] == [
        "asset_id", "datapoint_id", "name", "unit", "data_type", "scale", "semantic", "values",
        "description", "demo_value", "demo_variance", "address", "protocol", "collect", "change_detection",
        "configured_by", "deleted"]
    assert None not in plan.datapoints[0].values()
    _, aid = ids()
    assert filled(plan.datapoints[1]) == {
        "asset_id": aid, "datapoint_id": "p", "configured_by": "migration", "deleted": False}


def test_migrated_rows_is_a_pure_function_of_the_old_rows():
    old = old_asset("Press 1", enabled=True, demo_mode=False, collect_interval="10")
    mapping = {"connection": {"driver": "s7"},
               "datapoints": [{"datapoint_id": "t", "address": "DB1.DBD0", "demo_value": 0,
                               "scale": 0, "name": " "}]}
    plan = migration.migrated_rows(APP, 1, old, mapping, {"t": {"demo_variance": 0}})
    again = migration.migrated_rows(APP, 1, old, mapping, {"t": {"demo_variance": 0}})
    assert (plan.connection, plan.asset, plan.datapoints) == (
        again.connection, again.asset, again.datapoints)
    cid, aid = ids()
    assert plan.connection == {"driver": "s7", "connection_id": cid, "name": "Press 1",
                               "gateway_id": 1, "collect_interval": "10", "demo_mode": False,
                               "configured_by": "migration", "deleted": False}
    assert plan.asset["enabled"] is True
    # zero is a value, blank text is none
    assert [filled(row) for row in plan.datapoints] == [
        {"asset_id": aid, "datapoint_id": "t", "address": "DB1.DBD0", "demo_value": 0,
         "scale": 0, "demo_variance": 0, "configured_by": "migration", "deleted": False}]
    assert plan.datapoints[0]["name"] is None
    assert plan.left_out == [] and plan.ignored == []
    assert "tsp" not in plan.connection and "tsp" not in plan.asset
