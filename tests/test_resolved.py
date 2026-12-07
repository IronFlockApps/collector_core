"""The resolved datapoint list and the asset state the gateway writes.

The resolver is a pure function over rows (its sources are tested in
test_resolver.py and test_discovery.py). The core writes a
``resolved_datapoints`` row only when it changed, a deleted row for a
datapoint that left the list, and ``asset_status`` per asset on transitions
and when the name, the connection or the resolver's message changed.
"""

from collector_core import resolver
from collector_core.resolver import DATAPOINT_COLUMNS, Resolution
from fakes import (
    FakeIF,
    asset,
    collector,
    connection,
    datapoint,
    iso,
    ms,
    settle,
    start,
    stop,
    until,
)


def _model():
    return {
        "connections": [connection("c1")],
        "asset_instances": [asset("a1")],
        "asset_datapoints": [datapoint("a1", "t"), datapoint("a1", "p", unit="bar")],
    }


# ---------------------------------------------------------------- resolver


def test_an_untyped_assets_list_is_its_own_live_rows():
    rows = {
        "t": {"asset_id": "a1", "datapoint_id": "t", "name": "Temp", "unit": "C", "scale": 0.1,
              "values": {"0": "off"}, "protocol": {"word_order": "big"}, "address": "DB1.DBW0",
              "change_detection": None, "configured_by": "board", "tsp": ms(1)},
        "gone": {"asset_id": "a1", "datapoint_id": "gone", "deleted": True},
    }
    # Type rows are there, but the asset has no type.
    result = resolver.resolve({"asset_id": "a1", "asset_type_id": None}, rows,
                              types={"T": {"asset_type_id": "T"}},
                              type_datapoints={"T": {"x": {"datapoint_id": "x"}}})
    assert result.detail == "" and list(result.datapoints) == ["t"]
    row = result.datapoints["t"]
    assert set(row) == {"asset_id", "datapoint_id", "change_detection", "source", *DATAPOINT_COLUMNS}
    assert row["source"] == "asset" and row["change_detection"] is False
    assert row["scale"] == 0.1 and row["protocol"] == {"word_order": "big"}
    assert row["values"] == {"0": "off"} and row["address"] == "DB1.DBW0"


def test_an_asset_without_rows_has_an_empty_list():
    assert resolver.resolve({"asset_id": "a1"}, {}).datapoints == {}


# ------------------------------------------------------------- what is written


async def test_resolved_rows_carry_the_gateway_and_the_connection():
    fake = FakeIF(rows=_model())
    c = collector(fake)
    await start(c)
    await stop(c)
    rows = {row["datapoint_id"]: row for row in fake.writes("resolved_datapoints")}
    assert sorted(rows) == ["p", "t"]
    t = rows["t"]
    assert t["asset_id"] == "a1" and t["gateway_id"] == 1 and t["connection_id"] == "c1"
    assert t["source"] == "asset" and t["deleted"] is False and t["unit"] == "C"
    assert t["change_detection"] is False and "tsp" in t
    assert "configured_by" not in t


async def test_only_rows_that_changed_are_written():
    fake = FakeIF(rows=_model())
    c = collector(fake)
    await start(c)
    assert len(fake.writes("resolved_datapoints")) == 2
    await fake.deliver("asset_datapoints", datapoint("a1", "t", tsp=iso(5)))  # same content
    await settle(c)
    assert len(fake.writes("resolved_datapoints")) == 2
    await fake.deliver("asset_datapoints", datapoint("a1", "t", tsp=iso(6), unit="K"))
    await settle(c)
    await stop(c)
    rows = fake.writes("resolved_datapoints")
    assert len(rows) == 3 and rows[-1]["datapoint_id"] == "t" and rows[-1]["unit"] == "K"


async def test_a_datapoint_that_leaves_the_list_gets_a_deleted_row():
    fake = FakeIF(rows=_model())
    c = collector(fake)
    await start(c)
    await fake.deliver("asset_datapoints", datapoint("a1", "p", tsp=iso(5), deleted=True))
    await settle(c)
    await stop(c)
    last = fake.writes("resolved_datapoints")[-1]
    assert last["datapoint_id"] == "p" and last["deleted"] is True and last["unit"] == "bar"
    assert sorted(c.resolved["a1"]) == ["t"]


async def test_a_restart_rewrites_nothing_that_is_unchanged():
    fake = FakeIF(rows=_model())
    c = collector(fake)
    await start(c)
    await until(lambda: fake.statuses("a1") == ["online"])
    await stop(c)
    written = len(fake.written)

    again = collector(fake)  # the same platform, a new process
    await again.load_own_rows()
    await again.follow_asset_model()
    again._ready = True
    await again.reconcile()
    await settle(again)
    await until(lambda: len(again.adapter.reads) >= 1)
    await stop(again)
    assert [table for table, _ in fake.written[written:] if table != "measurements"] == []
    assert sorted(again.resolved["a1"]) == ["p", "t"]


async def test_a_restart_writes_what_changed_while_the_gateway_was_down():
    fake = FakeIF(rows=_model())
    c = collector(fake)
    await start(c)
    await stop(c)
    fake.rows["asset_datapoints"].append(datapoint("a1", "p", tsp=ms(9), deleted=True))
    fake.rows["asset_datapoints"].append(datapoint("a1", "new", tsp=ms(9)))
    written = len(fake.written)

    again = collector(fake)
    await start(again)
    await stop(again)
    rows = [row for table, row in fake.written[written:] if table == "resolved_datapoints"]
    assert sorted((row["datapoint_id"], row["deleted"]) for row in rows) == [
        ("new", False), ("p", True)]


async def test_forward_only_writes_nothing_but_keeps_the_list():
    fake = FakeIF(rows=_model())
    c = collector(fake)
    c.store_data = False
    await start(c)
    await stop(c)
    assert fake.written == []
    assert sorted(c.resolved["a1"]) == ["p", "t"]


# ------------------------------------------------------------- leaving assets


async def test_a_deleted_asset_gets_deleted_rows_and_a_final_status():
    fake = FakeIF(rows=_model())
    c = collector(fake)
    await start(c)
    await until(lambda: fake.statuses("a1") == ["online"])
    await fake.deliver("asset_instances", asset("a1", tsp=iso(5), deleted=True))
    await settle(c)
    await stop(c)
    deleted = [row for row in fake.writes("resolved_datapoints") if row["deleted"]]
    assert sorted(row["datapoint_id"] for row in deleted) == ["p", "t"]
    final = fake.writes("asset_status")[-1]
    assert final["deleted"] is True and final["detail"] == "The asset was deleted."
    assert final["asset_id"] == "a1" and final["connection_id"] == "c1"
    assert c.resolved == {} and c._status == {} and c.connection_tasks == {}


async def test_an_asset_deleted_while_the_gateway_was_down():
    fake = FakeIF(rows=_model())
    c = collector(fake)
    await start(c)
    await until(lambda: fake.statuses("a1") == ["online"])
    await stop(c)
    fake.rows["asset_instances"].append(asset("a1", tsp=ms(9), deleted=True))
    written = len(fake.written)

    again = collector(fake)
    await start(again)
    rows = fake.written[written:]
    assert sorted(row["datapoint_id"] for table, row in rows if table == "resolved_datapoints") == ["p", "t"]
    assert all(row["deleted"] for _, row in rows)
    assert [table for table, _ in rows].count("asset_status") == 1


async def test_an_asset_that_moved_away_while_the_gateway_was_down_is_left_alone():
    fake = FakeIF(rows=_model())
    c = collector(fake)
    await start(c)
    await stop(c)
    fake.rows["connections"].append(connection("c9", gateway_id=2))
    fake.rows["asset_instances"].append(asset("a1", tsp=ms(9), connection_id="c9"))
    written = len(fake.written)

    again = collector(fake)
    await start(again)
    assert fake.written[written:] == []
    assert again.resolved == {} and again._status == {}
    # The asset's row was looked up by its id, since its connection is not
    # this gateway's.
    assert ("asset_instances", "asset_id") in [
        (table, f["column"]) for table, params in fake.queries
        for f in params["filterAnd"] if "column" in f
    ]


async def test_an_asset_without_a_connection_has_no_list_and_no_state():
    fake = FakeIF(rows=_model())
    c = collector(fake)
    await start(c)
    await until(lambda: fake.statuses("a1") == ["online"])
    await fake.deliver("asset_instances", asset("a1", tsp=iso(5), connection_id=None))
    await settle(c)
    await stop(c)
    assert all(row["deleted"] for row in fake.writes("resolved_datapoints")[-2:])
    final = fake.writes("asset_status")[-1]
    assert final["deleted"] is True and final["detail"] == "The asset has no connection."


async def test_a_deleted_connection_sets_its_assets_offline():
    fake = FakeIF(rows=_model())
    c = collector(fake)
    await start(c)
    await until(lambda: fake.statuses("a1") == ["online"])
    task = c.connection_tasks["c1"]
    await fake.deliver("connections", connection("c1", tsp=iso(5), deleted=True))
    await settle(c)
    await stop(c)
    assert task.done() and c.adapter.closed == ["c1"]
    last = fake.writes("asset_status")[-1]
    assert last["status"] == "offline" and last["detail"] == "The connection was deleted."
    assert last["deleted"] is False
    assert not [row for row in fake.writes("resolved_datapoints") if row["deleted"]]


async def test_moving_an_asset_between_own_connections_rewrites_its_rows():
    fake = FakeIF(rows={**_model(), "connections": [connection("c1"), connection("c2")]})
    c = collector(fake)
    await start(c)
    await until(lambda: fake.statuses("a1") == ["online"])
    await fake.deliver("asset_instances", asset("a1", tsp=iso(5), connection_id="c2"))
    await settle(c)
    await stop(c)
    rows = fake.writes("resolved_datapoints")
    assert [row["connection_id"] for row in rows[-2:]] == ["c2", "c2"]
    assert fake.writes("asset_status")[-1]["connection_id"] == "c2"
    assert fake.writes("asset_status")[-1]["status"] == "online"


# ---------------------------------------------------------------- status


async def test_a_renamed_asset_gets_its_status_row_again():
    fake = FakeIF(rows=_model())
    c = collector(fake)
    await start(c)
    await until(lambda: fake.statuses("a1") == ["online"])
    await fake.deliver("asset_instances", asset("a1", tsp=iso(5), name="Packer 1"))
    await settle(c)
    await stop(c)
    last = fake.writes("asset_status")[-1]
    assert last["asset_name"] == "Packer 1" and last["status"] == "online"
    assert fake.statuses("a1") == ["online", "online"]


async def test_the_status_row_has_the_contracts_columns():
    fake = FakeIF(rows=_model())
    c = collector(fake)
    await start(c)
    await until(lambda: fake.statuses("a1") == ["online"])
    await stop(c)
    (row,) = fake.writes("asset_status")
    assert set(row) == {"tsp", "asset_id", "asset_name", "gateway_id", "connection_id", "status",
                        "detail", "resolve_detail", "deleted"}
    assert row["gateway_id"] == 1 and row["resolve_detail"] == "" and row["deleted"] is False


async def test_a_list_that_cannot_be_built_keeps_the_last_one_and_says_why(monkeypatch):
    fake = FakeIF(rows=_model())
    c = collector(fake)
    await start(c)
    await until(lambda: fake.statuses("a1") == ["online"])
    real = resolver.resolve
    monkeypatch.setattr(resolver, "resolve",
                        lambda *a, **k: Resolution(None, "The address parameter db is missing."))
    await fake.deliver("asset_datapoints", datapoint("a1", "t", tsp=iso(5), unit="K"))
    await settle(c)
    assert c.resolved["a1"]["t"]["unit"] == "C"  # the last list stays in use
    last = fake.writes("asset_status")[-1]
    assert last["resolve_detail"] == "The address parameter db is missing."
    assert last["status"] == "online"

    monkeypatch.setattr(resolver, "resolve", real)
    await fake.deliver("asset_datapoints", datapoint("a1", "p", tsp=iso(6)))
    await settle(c)
    await stop(c)
    assert c.resolved["a1"]["t"]["unit"] == "K"
    assert fake.writes("asset_status")[-1]["resolve_detail"] == ""


async def test_a_resolver_that_raises_is_reported_on_the_asset(monkeypatch):
    def broken(*args, **kwargs):
        raise ValueError("cycle in the type chain")

    monkeypatch.setattr(resolver, "resolve", broken)
    fake = FakeIF(rows=_model())
    c = collector(fake)
    await start(c)
    await stop(c)
    (row,) = fake.writes("asset_status")
    assert row["status"] == "offline"
    assert row["resolve_detail"] == "The datapoint list could not be built: cycle in the type chain"
    assert fake.writes("resolved_datapoints") == [] and c.connection_tasks == {}
