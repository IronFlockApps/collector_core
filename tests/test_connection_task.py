"""One collection task and one protocol session per running connection.

The session reads the datapoints of all running assets on its connection. A
failed connection sets every asset on it offline; an exception as one asset's
value sets only that asset offline. Pausing a connection stops its task;
pausing an asset leaves it out of what the session reads.
"""

import asyncio

from collector_core.adapter import DatapointsChanged
from collector_core.errors import DeviceConnectionError, DeviceReadError
from fakes import (
    Adapter,
    FakeIF,
    asset,
    collector,
    connection,
    datapoint,
    iso,
    read_ones,
    settle,
    start,
    stop,
    until,
)


def _two_assets(**connection_columns):
    return {
        "connections": [connection("c1", **connection_columns)],
        "asset_instances": [asset("a1"), asset("a2")],
        "asset_datapoints": [datapoint("a1", "t"), datapoint("a1", "p", unit="bar"),
                             datapoint("a2", "t")],
    }


async def test_one_session_per_connection_reads_all_its_assets():
    fake = FakeIF(rows={
        "connections": [connection("c1"), connection("c2")],
        "asset_instances": [asset("a1"), asset("a2"), asset("a3", connection_id="c2")],
        "asset_datapoints": [datapoint("a1"), datapoint("a2"), datapoint("a3")],
    })
    c = collector(fake)
    await start(c)
    await until(lambda: len(c.adapter.reads) >= 2)
    await stop(c)
    assert sorted(s.connection["connection_id"] for s in c.adapter.sessions) == ["c1", "c2"]
    reads = dict(c.adapter.reads)
    assert [entry["asset"]["asset_id"] for entry in reads["c1"]] == ["a1", "a2"]
    assert [entry["asset"]["asset_id"] for entry in reads["c2"]] == ["a3"]
    (dp,) = reads["c1"][0]["datapoints"]
    assert dp["datapoint_id"] == "t" and dp["unit"] == "C" and dp["source"] == "asset"
    assert dp["asset_id"] == "a1" and dp["connection_id"] == "c1"


async def test_every_reading_carries_the_three_keys():
    fake = FakeIF(rows=_two_assets())
    c = collector(fake)
    await start(c)
    await until(lambda: len(fake.writes("measurements")) >= 2)
    await stop(c)
    rows = fake.writes("measurements")
    assert {row["asset_id"] for row in rows} == {"a1", "a2"}
    for row in rows:
        assert set(row) == {"tsp", "asset_id", "asset_name", "gateway_id", "data"}
        assert row["gateway_id"] == 1
        assert row["asset_name"] == row["asset_id"].upper()
    by_asset = {row["asset_id"]: row["data"] for row in rows}
    assert by_asset["a1"] == {"t": {"name": "T", "units": "C", "value": 1},
                              "p": {"name": "P", "units": "bar", "value": 1}}


async def test_a_dropped_connection_sets_every_asset_offline(fast_sleep):
    state = {"down": True}

    def read(assets):
        if state["down"]:
            raise DeviceConnectionError("refused", user_message="The PLC cannot be reached.")
        return read_ones(assets)

    fake = FakeIF(rows=_two_assets())
    c = collector(fake, Adapter(read))
    await start(c)
    await until(lambda: len(c.adapter.sessions) >= 3)  # rebuilt after every failure
    assert fake.statuses("a1") == ["offline"] and fake.statuses("a2") == ["offline"]
    offline = [row for row in fake.writes("asset_status") if row["status"] == "offline"]
    assert {row["detail"] for row in offline} == {"refused"}
    assert {row["connection_id"] for row in offline} == {"c1"}
    assert len(c.adapter.closed) >= 2  # every failed session was closed
    assert [r[2] for r in fake.reported] == ["The PLC cannot be reached."]  # once per outage

    state["down"] = False
    await until(lambda: fake.statuses("a1")[-1:] == ["online"] and fake.statuses("a2")[-1:] == ["online"])
    await stop(c)
    assert [r[2] for r in fake.reported][1:] == ["The connection 'C1' is back online."]


async def test_one_failing_asset_does_not_take_the_others_down():
    def read(assets):
        values = read_ones(assets)
        values["a1"] = DeviceReadError("bad reply", user_message="A1 answers garbage.")
        return values

    fake = FakeIF(rows=_two_assets())
    c = collector(fake, Adapter(read))
    await start(c)
    await until(lambda: fake.statuses("a2") == ["online"])
    await stop(c)
    assert fake.statuses("a1") == ["offline"]
    (status,) = [row for row in fake.writes("asset_status") if row["asset_id"] == "a1"]
    assert status["detail"] == "bad reply"
    assert {row["asset_id"] for row in fake.writes("measurements")} == {"a2"}
    assert [r[2] for r in fake.reported] == ["A1 answers garbage."]
    assert len(c.adapter.sessions) == 1  # the connection stays up


async def test_an_asset_missing_from_a_result_keeps_its_state(fast_sleep):
    def read(assets):
        return {"a2": {"t": 5}}

    fake = FakeIF(rows=_two_assets())
    c = collector(fake, Adapter(read))
    await start(c)
    await until(lambda: len(c.adapter.reads) >= 3)
    await stop(c)
    assert fake.statuses("a1") == [] and fake.statuses("a2") == ["online"]


async def test_values_of_unknown_assets_and_datapoints_are_ignored():
    def read(assets):
        return {"a1": {"t": 2, "ghost": 3}, "elsewhere": {"t": 4}}

    fake = FakeIF(rows=_two_assets())
    c = collector(fake, Adapter(read))
    await start(c)
    await until(lambda: fake.writes("measurements"))
    await stop(c)
    (row,) = fake.writes("measurements")[:1]
    assert row["asset_id"] == "a1" and list(row["data"]) == ["t"]


# ------------------------------------------------------------------ pausing


async def test_pausing_the_connection_stops_its_task_and_pauses_every_asset():
    fake = FakeIF(rows=_two_assets())
    c = collector(fake)
    await start(c)
    await until(lambda: fake.statuses("a2") == ["online"])
    task = c.connection_tasks["c1"]
    await fake.deliver("connections", connection("c1", tsp=iso(5), enabled=False))
    await settle(c)
    await asyncio.wait({task}, timeout=1)
    assert task.cancelled() and c.connection_tasks == {}
    assert c.adapter.closed == ["c1"]
    assert fake.statuses("a1")[-1] == "paused" and fake.statuses("a2")[-1] == "paused"

    await fake.deliver("connections", connection("c1", tsp=iso(6), enabled=None))
    await settle(c)
    await until(lambda: fake.statuses("a1")[-1] == "online")
    await stop(c)


async def test_pausing_one_asset_leaves_it_out(fast_sleep):
    fake = FakeIF(rows=_two_assets())
    c = collector(fake)
    await start(c)
    await until(lambda: fake.statuses("a1") == ["online"])
    await fake.deliver("asset_instances", asset("a1", tsp=iso(5), enabled=False))
    await settle(c)
    reads = len(c.adapter.reads)
    await until(lambda: len(c.adapter.reads) >= reads + 2)
    await stop(c)
    assert fake.statuses("a1") == ["online", "paused"]
    _, last = c.adapter.reads[-1]
    assert [entry["asset"]["asset_id"] for entry in last] == ["a2"]
    assert len(c.adapter.sessions) == 1  # the session was not rebuilt


async def test_a_connection_whose_assets_are_all_paused_has_no_task():
    fake = FakeIF(rows={**_two_assets(),
                        "asset_instances": [asset("a1", enabled=False), asset("a2", enabled=False)]})
    c = collector(fake)
    await start(c)
    assert c.connection_tasks == {} and c.adapter.sessions == []
    assert fake.statuses("a1") == ["paused"] and fake.statuses("a2") == ["paused"]


async def test_an_asset_without_datapoints_starts_no_task_until_it_has_one():
    fake = FakeIF(rows={"connections": [connection("c1")], "asset_instances": [asset("a1")]})
    c = collector(fake)
    await start(c)
    assert c.connection_tasks == {}
    await fake.deliver("asset_datapoints", datapoint(tsp=iso(2)))
    await settle(c)
    assert "c1" in c.connection_tasks
    await until(lambda: fake.writes("measurements"))
    await stop(c)


# --------------------------------------------------------- session lifecycle


async def test_a_newer_connection_row_restarts_the_session_after_the_old_one_closed():
    fake = FakeIF(rows=_two_assets())
    c = collector(fake)
    await start(c)
    await until(lambda: c.adapter.reads)
    await fake.deliver("connections", connection("c1", tsp=iso(5), host="10.0.0.2"))
    await settle(c)
    await until(lambda: len(c.adapter.sessions) == 2)
    await stop(c)
    assert c.adapter.sessions[1].connection["host"] == "10.0.0.2"
    assert c.adapter.closed[0] == "c1"


async def test_a_failing_create_session_is_retried(fast_sleep):
    adapter = Adapter()
    real = adapter.create_session
    failures = [RuntimeError("bad session config")]

    def create_session(conn):
        if failures:
            raise failures.pop()
        return real(conn)

    adapter.create_session = create_session
    fake = FakeIF(rows=_two_assets())
    c = collector(fake, adapter)
    await start(c)
    await until(lambda: fake.statuses("a1")[-1:] == ["online"])
    await stop(c)
    assert fake.statuses("a1") == ["offline", "online"]


async def test_datapoints_changed_opens_a_new_session_without_going_offline(fast_sleep):
    raised = []

    def read(assets):
        if not raised:
            raised.append(1)
            raise DatapointsChanged()
        return read_ones(assets)

    fake = FakeIF(rows=_two_assets())
    c = collector(fake, Adapter(read))
    await start(c)
    await until(lambda: fake.statuses("a1") == ["online"])
    await stop(c)
    assert len(c.adapter.sessions) >= 2
    assert "offline" not in fake.statuses("a1") and fake.reported == []


async def test_a_reading_that_ends_after_a_move_writes_nothing():
    gate = asyncio.Event()

    class SlowAdapter(Adapter):
        def create_session(self, conn):
            session = super().create_session(conn)

            async def read_values(assets):
                await gate.wait()
                return read_ones(assets)

            session.read_values = read_values
            return session

    fake = FakeIF(rows=_two_assets())
    c = collector(fake, SlowAdapter())
    await start(c)
    await asyncio.sleep(0.01)  # the read waits at the gate
    # The task is replaced: keep the old one alive past the move, as if its
    # cancellation came late.
    task = c.connection_tasks.pop("c1")
    await fake.deliver("connections", connection("c1", tsp=iso(5), gateway_id=2))
    await settle(c)
    gate.set()
    await asyncio.sleep(0.01)
    task.cancel()
    await asyncio.wait({task}, timeout=1)
    assert fake.writes("measurements") == [] and fake.writes("asset_status") == []


# --------------------------------------------------------------- demo mode


async def test_demo_mode_paces_demo_values_per_asset_without_io():
    fake = FakeIF(rows={
        "connections": [connection("c1", demo_mode=True)],
        "asset_instances": [asset("a1"), asset("a2")],
        "asset_datapoints": [datapoint("a1", demo_value="75", demo_variance=0),
                             datapoint("a2", demo_value=True, demo_variance=0)],
    })
    c = collector(fake)
    await start(c)
    await until(lambda: len(fake.writes("measurements")) >= 2)
    await stop(c)
    assert c.adapter.reads == []  # no I/O
    assert len(c.adapter.sessions) == 1
    values = {row["asset_id"]: row["data"]["t"]["value"] for row in fake.writes("measurements")}
    assert values == {"a1": 75.0, "a2": True}
    assert fake.statuses("a1") == ["online"]


# ---------------------------------------------------------- change detection


async def test_change_detection_comes_from_the_resolved_row(fast_sleep):
    fake = FakeIF(rows={**_two_assets(),
                        "asset_datapoints": [datapoint("a1", "t", change_detection=True),
                                             datapoint("a1", "p")]})
    c = collector(fake)
    await start(c)
    await until(lambda: len(fake.writes("measurements")) >= 3)
    await stop(c)
    rows = fake.writes("measurements")
    assert set(rows[0]["data"]) == {"t", "p"}
    assert all(set(row["data"]) == {"p"} for row in rows[1:])
    assert c.resolved["a1"]["t"]["change_detection"] is True


async def test_a_changed_datapoint_row_is_a_new_change_detection_baseline():
    c = collector()
    a1 = asset("a1")
    c.resolved["a1"] = {"t": {"datapoint_id": "t", "name": "T", "unit": "C",
                              "change_detection": True}}
    sent = []

    async def send(table, payload):
        sent.append(payload["data"])

    c._send = send
    assert await c._publish_asset(a1, {"t": 1})
    assert await c._publish_asset(a1, {"t": 1})  # reached, but nothing to write
    assert sent == [{"t": {"name": "T", "units": "C", "value": 1}}]
    c._last_values.pop(("a1", "t"))  # what a new resolved row does
    await c._publish_asset(a1, {"t": 1})
    assert len(sent) == 2


async def test_a_datapoint_that_is_not_collected_is_not_read_and_not_written():
    c = collector()
    a1 = asset("a1")
    c.asset_instances["a1"] = a1
    c.resolved["a1"] = {
        "t": {"datapoint_id": "t", "name": "T", "unit": "C", "collect": True},
        "p": {"datapoint_id": "p", "name": "P", "unit": "bar", "collect": False},
    }
    sent = []

    async def send(table, payload):
        sent.append(payload["data"])

    c._send = send
    assert await c._publish_asset(a1, {"t": 1, "p": 2})
    assert list(sent[0]) == ["t"]
    assert not await c._publish_asset(a1, {"p": 2})  # only a point it does not collect
    assert len(sent) == 1
