"""Discovered datapoints: the adapter's ``discover_datapoints`` is the second
source of an asset's list.

The core asks for them when an asset starts to run, when its connection row
or its address parameters change and after ``DatapointsChanged``; not for
paused assets, and in demo mode only for an adapter that sets
``discovers_demo_connections``. A failed discovery keeps the list found
before and says why in ``resolve_detail``; a restart keeps the discovered
rows until the first discovery has finished.
"""

import asyncio

from collector_core.adapter import DatapointsChanged
from collector_core.errors import DeviceConnectionError
from fakes import (
    Adapter,
    FakeIF,
    asset,
    asset_type,
    collector,
    connection,
    datapoint,
    iso,
    read_ones,
    settle,
    start,
    stop,
    type_datapoint,
    until,
)


class Discovering(Adapter):
    """Finds ``found[asset_id]`` (a list, or an exception to raise) on the
    device; waits at ``gate`` when one is set."""

    def __init__(self, found=None, read=read_ones, gate=None):
        super().__init__(read)
        self.found = dict(found or {})
        self.gate = gate
        self.calls = []

    async def discover_datapoints(self, connection, asset):
        self.calls.append((connection["connection_id"], asset["asset_id"]))
        if self.gate is not None:
            await self.gate.wait()
        found = self.found.get(asset["asset_id"], [])
        if isinstance(found, Exception):
            raise found
        return found


def rpm(**extra):
    return {"datapoint_id": "rpm", "name": "Spindle speed", "unit": "1/min",
            "address": "ns=2;s=rpm", **extra}


def mode():
    return {"datapoint_id": "mode", "name": "Mode", "address": "ns=2;s=mode"}


def _model(**connection_columns):
    return {
        "connections": [connection("c1", **connection_columns)],
        "asset_instances": [asset("a1")],
    }


def _resolved(fake):
    return [(row["datapoint_id"], row["source"], row["deleted"])
            for row in fake.writes("resolved_datapoints")]


async def test_an_asset_with_only_discovered_datapoints_is_collected():
    fake = FakeIF(rows=_model())
    c = collector(fake, Discovering({"a1": [rpm(), mode(), {"name": "no id"}]}))
    await start(c)
    await until(lambda: fake.writes("measurements"))
    await stop(c)
    assert c.adapter.calls == [("c1", "a1")]
    assert _resolved(fake) == [("rpm", "discovered", False), ("mode", "discovered", False)]
    assert fake.writes("resolved_datapoints")[0]["address"] == "ns=2;s=rpm"
    assert set(fake.writes("measurements")[0]["data"]) == {"rpm", "mode"}
    assert fake.statuses("a1") == ["online"]


async def test_type_discovered_and_own_rows_merge():
    fake = FakeIF(rows={
        **_model(),
        "asset_types": [asset_type("T")],
        "asset_type_datapoints": [type_datapoint("T", "state", name="State", address="{plc}.state")],
        "asset_instances": [asset("a1", asset_type_id="T", address_params={"plc": "line1"})],
        "asset_datapoints": [datapoint("a1", "rpm", name="Speed", unit=None)],
    })
    c = collector(fake, Discovering({"a1": [rpm()]}))
    await start(c)
    await until(lambda: c.adapter.calls and "rpm" in c.resolved.get("a1", {}))
    await stop(c)
    rows = {row["datapoint_id"]: row for row in fake.writes("resolved_datapoints")}
    assert rows["state"]["source"] == "type" and rows["state"]["address"] == "line1.state"
    assert rows["rpm"]["source"] == "discovered"
    assert rows["rpm"]["name"] == "Speed" and rows["rpm"]["unit"] == "1/min"


async def test_more_than_500_discovered_datapoints_are_cut_and_reported():
    found = [{"datapoint_id": f"d{i:03}", "address": f"a{i}"} for i in range(700)]
    fake = FakeIF(rows=_model())
    c = collector(fake, Discovering({"a1": found}))
    await start(c)
    await until(lambda: fake.writes("measurements"))
    await stop(c)
    assert len(c.resolved["a1"]) == 500 and "d499" in c.resolved["a1"]
    assert len(fake.writes("resolved_datapoints")) == 500
    details = {row["resolve_detail"] for row in fake.writes("asset_status")}
    assert details == {"Discovery found 700 datapoints; the first 500 were kept."}


async def test_a_failed_discovery_keeps_the_list_and_is_tried_when_the_session_starts(fast_sleep):
    state = {"down": False}

    def read(assets):
        if state["down"]:
            state["down"] = False
            raise DeviceConnectionError("refused")
        return read_ones(assets)

    fake = FakeIF(rows={**_model(), "asset_datapoints": [datapoint("a1", "t")]})
    adapter = Discovering({"a1": [rpm()]}, read=read)
    c = collector(fake, adapter)
    await start(c)
    await until(lambda: "rpm" in c.resolved.get("a1", {}))
    written = len(fake.writes("resolved_datapoints"))

    # The connection row changes: the session restarts and discovery runs
    # again, and fails.
    adapter.found["a1"] = RuntimeError("probe refused")
    await fake.deliver("connections", connection("c1", tsp=iso(5), host="10.0.0.9"))
    await until(lambda: "a1" in c._discovery_errors)
    await settle(c)
    assert sorted(c.resolved["a1"]) == ["rpm", "t"]  # the list found before
    assert len(fake.writes("resolved_datapoints")) == written
    last = fake.writes("asset_status")[-1]
    assert last["resolve_detail"] == "Discovery failed: probe refused"
    assert last["status"] == "online"
    measured = len(fake.writes("measurements"))
    await until(lambda: len(fake.writes("measurements")) > measured + 2)  # collection goes on
    calls = len(adapter.calls)
    assert fake.reported == []

    # The next session start tries again, and it works.
    adapter.found["a1"] = [rpm(), mode()]
    state["down"] = True
    await until(lambda: len(adapter.calls) > calls and "mode" in c.resolved["a1"])
    await settle(c)
    await stop(c)
    assert fake.writes("asset_status")[-1]["resolve_detail"] == ""


async def test_a_discovery_that_fails_while_the_connection_has_no_task_tries_again(fast_sleep):
    fake = FakeIF(rows=_model())
    adapter = Discovering({"a1": DeviceConnectionError("no route to host")})
    c = collector(fake, adapter)
    await start(c)
    await until(lambda: len(adapter.calls) >= 3)
    assert c.connection_tasks == {}
    assert fake.writes("asset_status")[-1]["resolve_detail"] == "Discovery failed: no route to host"
    adapter.found["a1"] = [rpm()]
    await until(lambda: fake.writes("measurements"))
    await stop(c)
    assert fake.writes("asset_status")[-1]["resolve_detail"] == ""


async def test_a_restart_keeps_the_discovered_rows_until_discovery_has_finished():
    fake = FakeIF(rows={**_model(), "asset_datapoints": [datapoint("a1", "rpm", name="Speed")]})
    c = collector(fake, Discovering({"a1": [rpm(address="{{raw}}/rpm"), mode()]}))
    await start(c)
    await until(lambda: "mode" in c.resolved.get("a1", {}))
    await until(lambda: fake.statuses("a1") == ["online"])
    await stop(c)
    assert c.resolved["a1"]["rpm"]["address"] == "{raw}/rpm"
    written = len(fake.written)

    gate = asyncio.Event()
    again = collector(fake, Discovering({"a1": [rpm(address="{{raw}}/rpm"), mode()]}, gate=gate))
    await start(again)
    await until(lambda: len(again.adapter.reads) >= 1)
    assert again.adapter.calls == [("c1", "a1")]  # discovery has not finished
    assert sorted(again.resolved["a1"]) == ["mode", "rpm"]
    assert again.resolved["a1"]["rpm"]["name"] == "Speed"
    gate.set()
    await until(lambda: "a1" in again._discovery_done)
    await settle(again)
    await stop(again)
    assert [table for table, _ in fake.written[written:] if table != "measurements"] == []


async def test_a_restart_removes_what_discovery_no_longer_finds():
    fake = FakeIF(rows=_model())
    c = collector(fake, Discovering({"a1": [rpm(), mode()]}))
    await start(c)
    await until(lambda: "mode" in c.resolved.get("a1", {}))
    await stop(c)
    written = len(fake.writes("resolved_datapoints"))

    again = collector(fake, Discovering({"a1": [rpm()]}))
    await start(again)
    await until(lambda: "a1" in again._discovery_done)
    await settle(again)
    await stop(again)
    assert _resolved(fake)[written:] == [("mode", "discovered", True)]


async def test_datapoints_changed_discovers_again_before_the_new_session(fast_sleep):
    raised = []

    def read(assets):
        if not raised:
            raised.append(1)
            adapter.found["a1"] = [rpm(), mode()]
            raise DatapointsChanged()
        return read_ones(assets)

    adapter = Discovering({"a1": [rpm()]}, read=read)
    fake = FakeIF(rows=_model())
    c = collector(fake, adapter)
    await start(c)
    await until(lambda: len(adapter.sessions) >= 2 and len(adapter.reads) >= 2)
    await stop(c)
    assert len(adapter.calls) == 2
    _, entries = adapter.reads[1]
    assert sorted(dp["datapoint_id"] for dp in entries[0]["datapoints"]) == ["mode", "rpm"]
    assert "offline" not in fake.statuses("a1")


async def test_no_discovery_in_demo_mode_or_for_paused_assets():
    fake = FakeIF(rows={
        "connections": [connection("c1", demo_mode=True), connection("c2")],
        "asset_instances": [asset("a1"), asset("a2", connection_id="c2", enabled=False)],
        "asset_datapoints": [datapoint("a1", "t"), datapoint("a2", "t")],
    })
    adapter = Discovering({"a1": [rpm()], "a2": [rpm()]})
    c = collector(fake, adapter)
    await start(c)
    await until(lambda: fake.writes("measurements"))
    assert adapter.calls == []
    await fake.deliver("asset_instances", asset("a2", tsp=iso(5), connection_id="c2", enabled=True))
    await settle(c)
    await until(lambda: adapter.calls == [("c2", "a2")])
    await stop(c)


class DemoDiscovering(Discovering):
    """An adapter that says what a demo connection has without a device."""

    discovers_demo_connections = True

    async def discover_datapoints(self, connection, asset):
        self.demo_flags = getattr(self, "demo_flags", [])
        self.demo_flags.append(bool(connection.get("demo_mode")))
        return await super().discover_datapoints(connection, asset)


async def test_an_adapter_that_asks_for_it_discovers_demo_connections(fast_sleep):
    fake = FakeIF(rows={
        "connections": [connection("c1", demo_mode=True)],
        "asset_instances": [asset("a1")],
    })
    adapter = DemoDiscovering({"a1": [rpm(), mode()]})
    c = collector(fake, adapter)
    await start(c)
    # The asset has no row of its own: its list is what discovery found,
    # and the demo loop produces values for it.
    await until(lambda: fake.writes("measurements"))
    await stop(c)
    assert adapter.calls == [("c1", "a1")] and adapter.demo_flags == [True]
    assert sorted(c.resolved["a1"]) == ["mode", "rpm"]
    assert set(fake.writes("measurements")[0]["data"]) == {"mode", "rpm"}
    assert adapter.reads == []                        # demo mode never reads the device


async def test_switching_demo_mode_on_or_off_discovers_again():
    fake = FakeIF(rows=_model())
    adapter = DemoDiscovering({"a1": [rpm()]})
    c = collector(fake, adapter)
    await start(c)
    await until(lambda: len(adapter.calls) == 1)
    await fake.deliver("connections", connection("c1", tsp=iso(5), demo_mode=True))
    await settle(c)
    await until(lambda: len(adapter.calls) == 2)
    await fake.deliver("connections", connection("c1", tsp=iso(6), demo_mode=False))
    await settle(c)
    await until(lambda: len(adapter.calls) == 3)
    await stop(c)
    assert adapter.demo_flags == [False, True, False]


async def test_without_asking_switching_demo_mode_on_keeps_the_list_as_in_5_0():
    fake = FakeIF(rows=_model())
    adapter = Discovering({"a1": [rpm()]})
    c = collector(fake, adapter)
    await start(c)
    await until(lambda: len(adapter.calls) == 1)
    await fake.deliver("connections", connection("c1", tsp=iso(5), demo_mode=True))
    await settle(c)
    await until(lambda: len(fake.writes("measurements")) >= 1)
    await stop(c)
    assert adapter.calls == [("c1", "a1")]
    assert sorted(c.resolved["a1"]) == ["rpm"]


async def test_datapoints_changed_in_demo_mode_discovers_again_for_an_adapter_that_asks(fast_sleep):
    class Changing(DemoDiscovering):
        def create_session(self, connection):
            session = super().create_session(connection)
            adapter = self

            def demo_values(datapoints):
                if len(adapter.calls) == 1:
                    adapter.found["a1"] = [rpm(), mode()]
                    raise DatapointsChanged()
                return {dp["datapoint_id"]: 1 for dp in datapoints}

            session.demo_values = demo_values
            return session

    fake = FakeIF(rows={
        "connections": [connection("c1", demo_mode=True)],
        "asset_instances": [asset("a1")],
    })
    adapter = Changing({"a1": [rpm()]})
    c = collector(fake, adapter)
    await start(c)
    await until(lambda: any(set(row["data"]) == {"rpm", "mode"}
                            for row in fake.writes("measurements")))
    await stop(c)
    assert len(adapter.calls) == 2
    assert "offline" not in fake.statuses("a1")


async def test_address_parameters_and_the_connection_row_trigger_discovery_a_rename_does_not():
    fake = FakeIF(rows=_model())
    adapter = Discovering({"a1": [rpm()]})
    c = collector(fake, adapter)
    await start(c)
    await until(lambda: len(adapter.calls) == 1)
    await fake.deliver("asset_instances", asset("a1", tsp=iso(5), name="Lathe"))
    await settle(c)
    await fake.deliver("asset_instances", asset("a1", tsp=iso(6), name="Lathe",
                                                address_params={"port": 2}))
    await settle(c)
    await until(lambda: len(adapter.calls) == 2)
    await fake.deliver("connections", connection("c1", tsp=iso(7), host="10.0.0.2"))
    await settle(c)
    await until(lambda: len(adapter.calls) == 3)
    await stop(c)
    assert len(adapter.calls) == 3


async def test_an_adapter_without_discovery_is_never_asked(monkeypatch):
    from collector_core import resolver

    seen = []
    real = resolver.resolve

    def recording(asset_row, own_rows, types=None, type_datapoints=None, discovered=None):
        seen.append(discovered)
        return real(asset_row, own_rows, types, type_datapoints, discovered)

    monkeypatch.setattr(resolver, "resolve", recording)
    fake = FakeIF(rows={**_model(), "asset_datapoints": [datapoint("a1", "t")]})
    c = collector(fake)
    await start(c)
    await until(lambda: fake.writes("measurements"))
    await stop(c)
    assert seen and set(seen) == {None}
    assert c._discovery_tasks == {} and c._discovery_keys == {}
