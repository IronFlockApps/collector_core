"""The board-written tables are followed the way the platform expects.

``gateway_settings`` and the five tables of the asset model are subscribed
first, then read with the latest marker; a row applies only when its tsp is
newer than the one in force for its entity, and a NULL ``deleted`` is a live
row. A gateway serves the connections that name it and the assets on them,
whatever order their rows arrive in, and lets go of what moves to another
gateway without writing for it again.
"""

import asyncio

import pytest

from collector_core import resolver
from collector_core.collector import DEFAULT_BUFFER_SIZE, FOLLOWED_KEYS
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
        "asset_datapoints": [datapoint("a1", "t")],
    }


# ------------------------------------------------------------- reading rules


async def test_the_followed_tables_are_subscribed_before_any_is_read():
    fake = FakeIF(rows=_model())
    c = collector(fake)
    await start(c)
    await stop(c)
    subscribed = [table for kind, table in fake.log if kind == "subscribe"]
    assert set(subscribed) == set(FOLLOWED_KEYS)
    last_subscribe = max(i for i, (kind, _) in enumerate(fake.log) if kind == "subscribe")
    for i, (kind, table) in enumerate(fake.log):
        if kind == "read" and table in FOLLOWED_KEYS:
            assert i > last_subscribe, table


async def test_reads_use_the_latest_marker_and_no_deleted_predicate():
    fake = FakeIF(rows=_model())
    c = collector(fake)
    await start(c)
    await stop(c)
    for table, params in fake.queries:
        filters = params["filterAnd"]
        assert {"latest": True} in filters, table
        assert not any(f.get("column") in ("latest_flag", "deleted") for f in filters), table


async def test_reads_ask_for_this_gateway_and_what_it_serves():
    fake = FakeIF(rows=_model())
    c = collector(fake)
    await start(c)
    await stop(c)
    predicates = {
        table: [f for f in params["filterAnd"] if "column" in f] for table, params in fake.queries
    }
    own = [{"column": "gateway_id", "operator": "=", "value": 1}]
    assert predicates["connections"] == own
    assert predicates["resolved_datapoints"] == own
    assert predicates["asset_status"] == own
    assert predicates["asset_types"] == [] and predicates["asset_type_datapoints"] == []
    assert predicates["asset_instances"] == [
        {"column": "connection_id", "operator": "IN", "value": ["c1"]}
    ]
    assert predicates["asset_datapoints"] == [
        {"column": "asset_id", "operator": "IN", "value": ["a1"]}
    ]


async def test_the_core_does_not_follow_the_old_tables_or_its_own():
    fake = FakeIF(rows=_model())
    c = collector(fake)
    await start(c)
    await until(lambda: fake.writes("measurements"))
    await stop(c)
    touched = {table for _, table in fake.log}
    assert not touched & {"assets", "datapoints", "datapoint_settings", "assetstatus"}
    assert ("subscribe", "resolved_datapoints") not in fake.log
    assert ("subscribe", "asset_status") not in fake.log
    written = {table for table, _ in fake.written}
    assert written <= {"resolved_datapoints", "asset_status", "measurements"}


async def test_rows_without_a_deleted_flag_are_live():
    fake = FakeIF(rows={
        "connections": [connection("c1")],
        "asset_instances": [asset("a1", deleted=None), asset("a2", deleted=True),
                            asset("a3", deleted=False)],
        "asset_datapoints": [datapoint("a1"), datapoint("a2"), datapoint("a3"),
                             datapoint("a1", "p", deleted=None)],
    })
    c = collector(fake)
    await start(c)
    await stop(c)
    assert sorted(c.resolved) == ["a1", "a3"]
    assert sorted(c.resolved["a1"]) == ["p", "t"]


# ------------------------------------------------------------- the tsp rule


async def test_the_same_row_from_the_read_and_the_event_is_applied_once():
    c = collector()
    assert c._apply_row("connections", connection("c1", tsp=ms(3)))
    assert not c._apply_row("connections", connection("c1", tsp=iso(3)))
    assert c._apply_row("connections", connection("c1", tsp=iso(4)))


async def test_an_older_read_never_replaces_a_newer_event():
    async def edited_meanwhile(fake):
        await fake.deliver("connections", connection("c1", tsp=iso(9), enabled=True))

    async def renamed_meanwhile(fake):
        await fake.deliver("asset_instances", asset("a1", tsp=iso(9), name="New"))

    fake = FakeIF(
        rows={"connections": [connection("c1", enabled=False)],
              "asset_instances": [asset("a1", name="Old")],
              "asset_datapoints": [datapoint()]},
        during_read={"connections": edited_meanwhile, "asset_instances": renamed_meanwhile},
    )
    c = collector(fake)
    await start(c)
    assert c.connections["c1"]["enabled"] is True
    assert c.asset_instances["a1"]["name"] == "New"
    assert "c1" in c.connection_tasks
    await until(lambda: fake.writes("measurements"))
    await stop(c)
    assert {row["asset_name"] for row in fake.writes("measurements")} == {"New"}
    assert "paused" not in fake.statuses("a1")


async def test_an_older_event_after_a_newer_one_is_dropped():
    fake = FakeIF(rows=_model())
    c = collector(fake)
    await start(c)
    await fake.deliver("asset_datapoints", datapoint(tsp=iso(5), unit="bar"))
    await fake.deliver("asset_datapoints", datapoint(tsp=iso(3), unit="psi"))
    await settle(c)
    await stop(c)
    assert c.resolved["a1"]["t"]["unit"] == "bar"
    assert [row["unit"] for row in fake.writes("resolved_datapoints")] == ["C", "bar"]


async def test_rows_without_their_key_are_skipped():
    c = collector()
    assert not c._apply_row("connections", {"tsp": ms(1), "gateway_id": 1})
    assert not c._apply_row("asset_instances", {"tsp": ms(1), "asset_id": "", "name": "x"})
    assert not c._apply_row("asset_type_datapoints", {"tsp": ms(1), "asset_type_id": "T"})
    assert c.connections == {} and c.asset_instances == {} and c.asset_type_datapoints == {}


# --------------------------------------------------------------- arrival order


async def test_an_asset_and_its_datapoints_before_their_connection():
    fake = FakeIF()
    c = collector(fake)
    await start(c)
    await fake.deliver("asset_instances", asset("a1", tsp=iso(2)))
    await fake.deliver("asset_datapoints", datapoint(tsp=iso(3)))
    await settle(c)
    assert c.connection_tasks == {} and fake.written == []
    await fake.deliver("connections", connection("c1", tsp=iso(4)))
    await settle(c)
    assert [row["datapoint_id"] for row in fake.writes("resolved_datapoints")] == ["t"]
    await until(lambda: fake.writes("measurements"))
    await stop(c)


async def test_datapoint_rows_before_their_asset():
    fake = FakeIF(rows={"connections": [connection("c1")]})
    c = collector(fake)
    await start(c)
    await fake.deliver("asset_datapoints", datapoint(tsp=iso(2)))
    await fake.deliver("asset_datapoints", datapoint(dp="p", tsp=iso(2)))
    await settle(c)
    assert "a1" not in c.asset_datapoints  # not this gateway's yet: not kept
    await fake.deliver("asset_instances", asset("a1", tsp=iso(3)))
    await settle(c)
    assert sorted(c.resolved["a1"]) == ["p", "t"]
    await until(lambda: fake.writes("measurements"))
    await stop(c)


async def test_a_datapoint_row_saved_while_the_asset_is_read_is_kept():
    async def saved_meanwhile(fake):
        await fake.deliver("asset_datapoints", datapoint(dp="new", tsp=iso(5)))

    fake = FakeIF(rows=_model(), during_read={"asset_datapoints": saved_meanwhile})
    c = collector(fake)
    await start(c)
    await stop(c)
    assert sorted(c.resolved["a1"]) == ["new", "t"]


# ---------------------------------------------------------------- types


async def test_type_rows_are_kept_and_the_assets_are_resolved_again(monkeypatch):
    calls = []
    real = resolver.resolve

    def recording(asset_row, own_rows, types=None, type_datapoints=None, discovered=None):
        calls.append((asset_row["asset_id"], dict(types), {k: dict(v) for k, v in type_datapoints.items()}))
        return real(asset_row, own_rows, types, type_datapoints, discovered)

    monkeypatch.setattr(resolver, "resolve", recording)
    fake = FakeIF(rows={**_model(), "asset_types": [{"tsp": ms(1), "asset_type_id": "T", "name": "Pump"}]})
    c = collector(fake)
    await start(c)
    assert c.asset_types["T"]["name"] == "Pump"
    calls.clear()
    await fake.deliver("asset_type_datapoints", {"tsp": iso(2), "asset_type_id": "T",
                                                 "datapoint_id": "flow", "unit": "l/min"})
    await settle(c)
    assert c.asset_type_datapoints["T"]["flow"]["unit"] == "l/min"
    assert calls and calls[-1][0] == "a1"
    assert calls[-1][2] == {"T": {"flow": c.asset_type_datapoints["T"]["flow"]}}
    calls.clear()
    await fake.deliver("asset_types", {"tsp": iso(3), "asset_type_id": "T", "name": "Pump 2"})
    await settle(c)
    assert calls and calls[-1][1]["T"]["name"] == "Pump 2"
    await stop(c)


# ---------------------------------------------------------- other gateways


async def test_another_gateways_connection_and_assets_are_not_served():
    fake = FakeIF(rows={
        "connections": [connection("c1", gateway_id=2)],
        "asset_instances": [asset("a1")],
        "asset_datapoints": [datapoint()],
    })
    c = collector(fake)
    await start(c)
    await fake.deliver("connections", connection("c2", tsp=iso(2), gateway_id=2))
    await fake.deliver("asset_instances", asset("a2", tsp=iso(2), connection_id="c2"))
    await settle(c)
    assert c.connection_tasks == {} and fake.written == []
    assert not [t for t, _ in fake.queries if t in ("asset_instances", "asset_datapoints")]


async def test_a_connection_moving_to_another_gateway_stops_and_writes_nothing_more():
    fake = FakeIF(rows=_model())
    c = collector(fake)
    await start(c)
    await until(lambda: fake.writes("measurements"))
    task = c.connection_tasks["c1"]
    await fake.deliver("connections", connection("c1", tsp=iso(5), gateway_id=2))
    await settle(c)
    await asyncio.wait({task}, timeout=1)
    assert task.cancelled() and c.connection_tasks == {}
    assert c.adapter.closed == ["c1"]
    written = len(fake.written)
    await asyncio.sleep(0.05)
    await settle(c)
    assert len(fake.written) == written
    assert not any(row.get("deleted") for _, row in fake.written)
    assert "a1" not in c.resolved and c._status == {}


async def test_an_asset_moving_to_another_gateways_connection_is_let_go():
    fake = FakeIF(rows={
        "connections": [connection("c1")],
        "asset_instances": [asset("a1"), asset("a2")],
        "asset_datapoints": [datapoint("a1"), datapoint("a2")],
    })
    c = collector(fake)
    await start(c)
    await until(lambda: len(c.adapter.reads) >= 1)
    await fake.deliver("connections", connection("c9", tsp=iso(2), gateway_id=2))
    await fake.deliver("asset_instances", asset("a1", tsp=iso(3), connection_id="c9"))
    await settle(c)
    written = len([row for _, row in fake.written if row.get("asset_id") == "a1"])
    provider = c._assets_provider("c1")
    assert [entry["asset"]["asset_id"] for entry in await provider()] == ["a2"]
    assert len(c.adapter.sessions) == 1  # the connection's session goes on
    await stop(c)
    assert len([row for _, row in fake.written if row.get("asset_id") == "a1"]) == written
    assert "a1" not in c.resolved and "a1" not in c.asset_datapoints


async def test_a_connection_moving_to_this_gateway_brings_its_assets():
    fake = FakeIF(rows={
        "connections": [connection("c1", gateway_id=2)],
        "asset_instances": [asset("a1")],
        "asset_datapoints": [datapoint()],
    })
    c = collector(fake)
    await start(c)
    assert c.connection_tasks == {}
    await fake.deliver("connections", connection("c1", tsp=iso(5), gateway_id=1))
    await settle(c)
    (row,) = fake.writes("resolved_datapoints")
    assert row["gateway_id"] == 1 and row["connection_id"] == "c1"
    await until(lambda: fake.writes("measurements"))
    await stop(c)


# --------------------------------------------------------- gateway_settings


async def test_no_settings_row_means_defaults():
    c = collector(store_data=True)
    c._apply_buffer_size(5)
    await c.load_gateway_settings()
    assert c.settings == {}
    assert c.store_data is True
    assert c._buffer.maxlen == DEFAULT_BUFFER_SIZE


async def test_the_settings_row_read_at_startup_applies():
    fake = FakeIF(rows={"gateway_settings": [{"tsp": ms(1), "gateway_id": 1,
                                              "store_data": False, "buffer_size": 20}]})
    c = collector(fake)
    await c.load_gateway_settings()
    assert c.settings["buffer_size"] == 20
    assert c.store_data is False and c._buffer.maxlen == 20


async def test_the_settings_read_does_not_undo_a_newer_row():
    async def saved_meanwhile(fake):
        await fake.deliver("gateway_settings", {"tsp": iso(9), "gateway_id": 1, "buffer_size": 50})

    fake = FakeIF(rows={"gateway_settings": [{"tsp": ms(1), "gateway_id": 1, "buffer_size": 20}]},
                  during_read={"gateway_settings": saved_meanwhile})
    c = collector(fake)
    await c.load_gateway_settings()
    assert c.settings["buffer_size"] == 50 and c._buffer.maxlen == 50
    assert [row["buffer_size"] for row in c.adapter.settings] == [50]  # only the newer row


async def test_a_live_settings_row_reaches_the_adapter_and_store_data():
    fake = FakeIF()
    c = collector(fake)
    await c.load_gateway_settings()
    await fake.deliver("gateway_settings", {"tsp": iso(3), "gateway_id": 1, "store_data": False,
                                            "iodd_autofetch": False})
    assert c.store_data is False
    assert c.adapter.settings == [c.settings]
    # an older row (a late duplicate) changes nothing
    await fake.deliver("gateway_settings", {"tsp": iso(2), "gateway_id": 1, "store_data": True})
    assert c.store_data is False and len(c.adapter.settings) == 1


async def test_another_gateways_settings_are_ignored():
    fake = FakeIF(rows={"gateway_settings": [{"tsp": ms(1), "gateway_id": 2, "buffer_size": 5}]})
    c = collector(fake)
    await c.load_gateway_settings()
    await fake.deliver("gateway_settings", {"tsp": iso(2), "gateway_id": 2, "buffer_size": 5})
    assert c.settings == {} and c.adapter.settings == []
    assert c._buffer.maxlen == DEFAULT_BUFFER_SIZE


# --------------------------------------------------------------------- run


async def _run(fake):
    """Run the collector's startup (background loops stubbed) and stop it."""
    c = collector(fake)

    async def idle(*args):
        pass

    c._flush_loop = c._reassert_loop = c.register_gateway = idle
    c.adapter.start_background = idle
    task = asyncio.ensure_future(c.run())
    await asyncio.sleep(0.01)
    task.cancel()
    await stop(c)
    return c


async def test_run_applies_empty_settings_without_a_row():
    c = await _run(FakeIF())
    assert c.adapter.settings == [{}]


async def test_run_without_connections_says_so_once():
    fake = FakeIF()
    await _run(fake)
    infos = [r for r in fake.reported if r[1] == "info"]
    assert len(infos) == 1 and "add a connection and an asset" in infos[0][2]


async def test_run_starts_the_connections():
    fake = FakeIF(rows=_model())
    c = await _run(fake)
    assert fake.writes("resolved_datapoints") and c.adapter.sessions
    assert not [r for r in fake.reported if r[1] == "info"]


@pytest.mark.parametrize("table", ["asset_instances", "asset_datapoints"])
async def test_a_refused_read_is_retried_and_reported_once(table, fast_sleep):
    fake = FakeIF(rows=_model())
    fake.fail_reads.add(table)
    c = collector(fake)
    await c.load_own_rows()
    await c.follow_asset_model()
    c._ready = True
    c._request_reconcile()
    await until(lambda: len([q for q in fake.queries if q[0] == table]) >= 3)
    fake.fail_reads.clear()
    await until(lambda: "c1" in c.connection_tasks)
    await stop(c)
    warnings = [r for r in fake.reported if r[1] == "warn"]
    assert len(warnings) == 1 and "keeps trying" in warnings[0][2]


async def test_the_session_gets_only_the_datapoints_to_collect():
    fake = FakeIF(rows={
        "connections": [connection("c1")],
        "asset_instances": [asset("a1"), asset("a2")],
        "asset_datapoints": [datapoint("a1", "t"), datapoint("a1", "p", collect=False),
                             datapoint("a2", "t", collect=False)],
    })
    c = collector(fake)
    await start(c)
    await settle(c)
    entries = await c._assets_provider("c1")()
    assert [(e["asset"]["asset_id"], [dp["datapoint_id"] for dp in e["datapoints"]]) for e in entries] == [
        ("a1", ["t"])]
    written = {(row["asset_id"], row["datapoint_id"]): row["collect"] for row in fake.writes("resolved_datapoints")}
    assert written == {("a1", "t"): True, ("a1", "p"): False, ("a2", "t"): False}
    await stop(c)
