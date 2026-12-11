"""``Collector.request_discovery``: an adapter asks for one running asset to
be discovered again while its session stays open.

The discovery runs in the background like the others (under the
connection's lock, applied by a reconcile pass), so the session's assets
provider returns the new list from its next call on. Requests coalesce, the
call never raises, and there is nothing to do for an asset the core does not
run, in demo mode (unless the adapter discovers demo connections) or for an
adapter that does not discover.
"""

import asyncio

from collector_core.adapter import DatapointsChanged
from collector_core.errors import DeviceConnectionError
from conftest import _real_sleep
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


class Discovering(Adapter):
    """Finds ``found[asset_id]`` (a list, or an exception to raise); waits at
    ``gate`` when one is set."""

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
        return list(found)


def dp(datapoint_id):
    return {"datapoint_id": datapoint_id, "name": datapoint_id.title(),
            "address": f"plant/{datapoint_id}"}


def _model(**connection_columns):
    return {
        "connections": [connection("c1", **connection_columns)],
        "asset_instances": [asset("a1")],
    }


def _listed(entries):
    return sorted(d["datapoint_id"] for entry in entries for d in entry["datapoints"])


async def _done(c, asset_id="a1"):
    """Wait for the asked-for discovery of the asset and the pass applying it."""
    task = c._discovery_requests.get(asset_id)
    if task is not None:
        await asyncio.wait({task}, timeout=2)
    await settle(c)


async def _stop(c):
    for task in list(c._discovery_requests.values()):
        task.cancel()
    await stop(c)


async def test_the_session_stays_open_and_reads_the_new_list(fast_sleep):
    fake = FakeIF(rows=_model())
    adapter = Discovering({"a1": [dp("rpm")]})
    c = collector(fake, adapter)
    await start(c)
    await until(lambda: len(adapter.reads) >= 1)

    adapter.found["a1"] = [dp("rpm"), dp("mode")]
    assert c.request_discovery("a1") is True
    await _done(c)
    reads = len(adapter.reads)
    await until(lambda: len(adapter.reads) > reads)
    await _stop(c)

    assert len(adapter.sessions) == 1 and adapter.closed == ["c1"]
    assert adapter.calls == [("c1", "a1"), ("c1", "a1")]
    assert _listed(adapter.reads[-1][1]) == ["mode", "rpm"]
    assert sorted(c.resolved["a1"]) == ["mode", "rpm"]
    assert any(set(row["data"]) == {"mode", "rpm"} for row in fake.writes("measurements"))
    assert "offline" not in fake.statuses("a1")


async def test_it_returns_at_once_and_coalesces_requests_made_before_the_device_is_asked():
    fake = FakeIF(rows=_model())
    adapter = Discovering({"a1": [dp("rpm")]})
    c = collector(fake, adapter)
    await start(c)
    await until(lambda: len(adapter.calls) == 1)
    await settle(c)

    # The connection's lock is held (by another discovery, say): three
    # requests wait behind it and are answered by ONE discovery.
    lock = c._discovery_locks["c1"]
    await lock.acquire()
    results = [c.request_discovery("a1") for _ in range(3)]
    assert results == [True, True, True]
    await _real_sleep(0)
    assert len(adapter.calls) == 1
    lock.release()
    await _done(c)
    await _stop(c)
    assert len(adapter.calls) == 2


async def test_a_request_while_the_device_is_asked_discovers_once_more_after_it():
    gate = asyncio.Event()
    fake = FakeIF(rows=_model())
    adapter = Discovering({"a1": [dp("rpm")]})
    c = collector(fake, adapter)
    await start(c)
    await until(lambda: len(adapter.calls) == 1)
    await settle(c)

    adapter.gate = gate
    c.request_discovery("a1")
    await until(lambda: len(adapter.calls) == 2)        # the device is being asked
    adapter.found["a1"] = [dp("rpm"), dp("mode")]       # ... and something new appears
    assert c.request_discovery("a1") is True
    assert c.request_discovery("a1") is True
    gate.set()
    await _done(c)
    await _stop(c)
    assert len(adapter.calls) == 3                      # once more, not twice more
    assert sorted(c.resolved["a1"]) == ["mode", "rpm"]


async def test_a_discovery_the_core_started_is_followed_by_the_one_asked_for():
    """A discovery already talking to the device when the request comes may
    have missed what the request is about: the asked-for one runs after it
    (the connection's lock), it is not merged into it."""
    gate = asyncio.Event()
    fake = FakeIF(rows=_model())
    adapter = Discovering({"a1": [dp("rpm")]}, gate=gate)
    c = collector(fake, adapter)
    await start(c)
    await until(lambda: len(adapter.calls) == 1)        # the core's first discovery
    adapter.found["a1"] = [dp("rpm"), dp("mode")]
    assert c.request_discovery("a1") is True
    gate.set()
    await _done(c)
    await _stop(c)
    assert len(adapter.calls) == 2
    assert sorted(c.resolved["a1"]) == ["mode", "rpm"]


async def test_nothing_to_discover_returns_false_and_asks_nothing():
    fake = FakeIF(rows={
        "connections": [connection("c1"), connection("c2", enabled=False),
                        connection("c3", demo_mode=True), connection("c4", gateway_id=2)],
        "asset_instances": [asset("a1"), asset("paused", enabled=False),
                            asset("on-paused", connection_id="c2"),
                            asset("demo", connection_id="c3"),
                            asset("elsewhere", connection_id="c4"),
                            asset("gone", deleted=True)],
        "asset_datapoints": [datapoint("a1", "t"), datapoint("demo", "t")],
    })
    adapter = Discovering({})
    c = collector(fake, adapter)
    await start(c)
    await until(lambda: ("c1", "a1") in adapter.calls)
    await settle(c)
    calls = list(adapter.calls)
    for asset_id in ("unknown", "paused", "on-paused", "demo", "elsewhere", "gone", None, 7,
                     ["a", "list"], {"a": 1}):
        assert c.request_discovery(asset_id) is False, asset_id
    await settle(c)
    await _stop(c)
    assert adapter.calls == calls and c._discovery_requests == {}


async def test_an_adapter_that_does_not_discover_is_never_asked():
    fake = FakeIF(rows={**_model(), "asset_datapoints": [datapoint("a1", "t")]})
    c = collector(fake, Adapter())
    await start(c)
    assert c.request_discovery("a1") is False
    await _stop(c)
    assert c._discovery_requests == {} and c._discovery_tasks == {}


async def test_demo_connections_are_discovered_only_for_an_adapter_that_asks():
    class DemoDiscovering(Discovering):
        discovers_demo_connections = True

    for adapter, expected in ((Discovering({"a1": [dp("rpm")]}), False),
                              (DemoDiscovering({"a1": [dp("rpm")]}), True)):
        fake = FakeIF(rows=_model(demo_mode=True))
        c = collector(fake, adapter)
        await start(c)
        await settle(c)
        before = len(adapter.calls)
        assert c.request_discovery("a1") is expected
        await _done(c)
        await _stop(c)
        assert len(adapter.calls) == before + (1 if expected else 0)


async def test_a_failed_discovery_keeps_the_list_and_the_session_and_can_be_asked_again(fast_sleep):
    fake = FakeIF(rows=_model())
    adapter = Discovering({"a1": [dp("rpm")]})
    c = collector(fake, adapter)
    await start(c)
    await until(lambda: len(adapter.reads) >= 1)

    adapter.found["a1"] = DeviceConnectionError("browse refused")
    assert c.request_discovery("a1") is True
    await _done(c)
    assert sorted(c.resolved["a1"]) == ["rpm"]
    assert c._discovery_errors["a1"] == "Discovery failed: browse refused"
    assert fake.writes("asset_status")[-1]["resolve_detail"] == "Discovery failed: browse refused"
    assert len(adapter.sessions) == 1                   # the session was not ended

    adapter.found["a1"] = [dp("rpm"), dp("mode")]
    assert c.request_discovery("a1") is True
    await _done(c)
    reads = len(adapter.reads)
    await until(lambda: len(adapter.reads) > reads)
    await _stop(c)
    assert sorted(c.resolved["a1"]) == ["mode", "rpm"]
    assert fake.writes("asset_status")[-1]["resolve_detail"] == ""
    assert len(adapter.sessions) == 1
    assert _listed(adapter.reads[-1][1]) == ["mode", "rpm"]


async def test_pausing_or_deleting_the_asset_stops_the_discovery_asked_for():
    for change in ({"enabled": False}, {"deleted": True}, {"connection_id": "c9"}):
        gate = asyncio.Event()
        fake = FakeIF(rows=_model())
        adapter = Discovering({"a1": [dp("rpm")]})
        c = collector(fake, adapter)
        await start(c)
        await until(lambda: len(adapter.calls) == 1)
        await settle(c)
        adapter.gate = gate
        adapter.found["a1"] = [dp("rpm"), dp("mode")]
        c.request_discovery("a1")
        await until(lambda: len(adapter.calls) == 2)
        task = c._discovery_requests["a1"]
        await fake.deliver("asset_instances", asset("a1", tsp=iso(5), **change))
        await settle(c)
        await asyncio.wait({task}, timeout=1)
        assert task.cancelled(), change
        gate.set()
        await settle(c)
        await _stop(c)
        assert "mode" not in c._discovered.get("a1", []), change
        assert c._discovery_requests == {}


async def test_with_datapoints_changed_both_discoveries_run_one_after_the_other(fast_sleep):
    """A session that ends with DatapointsChanged while an asked-for
    discovery runs: the core's rediscovery waits for the connection's lock,
    both finish, and the new session gets the list."""
    gate = asyncio.Event()
    raised = []

    def read(assets):
        if adapter.gate is gate and not raised:
            raised.append(1)
            raise DatapointsChanged()
        return read_ones(assets)

    fake = FakeIF(rows=_model())
    adapter = Discovering({"a1": [dp("rpm")]}, read=read)
    c = collector(fake, adapter)
    await start(c)
    await until(lambda: len(adapter.reads) >= 1)
    adapter.gate = gate
    adapter.found["a1"] = [dp("rpm"), dp("mode")]
    c.request_discovery("a1")
    await until(lambda: len(adapter.calls) == 2 and raised)
    await _real_sleep(0)
    gate.set()
    await until(lambda: len(adapter.sessions) >= 2)
    await _done(c)
    reads = len(adapter.reads)
    await until(lambda: len(adapter.reads) > reads)
    await _stop(c)
    assert len(adapter.calls) == 3                      # asked for, then the core's own
    assert _listed(adapter.reads[-1][1]) == ["mode", "rpm"]
    assert "offline" not in fake.statuses("a1")


async def test_a_session_that_ends_while_the_discovery_runs_gets_its_result(fast_sleep):
    gate = asyncio.Event()
    failed = []

    def read(assets):
        if adapter.gate is gate and not failed:
            failed.append(1)
            raise DeviceConnectionError("link down")
        return read_ones(assets)

    fake = FakeIF(rows=_model())
    adapter = Discovering({"a1": [dp("rpm")]}, read=read)
    c = collector(fake, adapter)
    await start(c)
    await until(lambda: len(adapter.reads) >= 1)
    adapter.gate = gate
    adapter.found["a1"] = [dp("rpm"), dp("mode")]
    c.request_discovery("a1")
    await until(lambda: len(adapter.calls) == 2 and failed)
    gate.set()
    await _done(c)
    await until(lambda: len(adapter.sessions) >= 2)
    reads = len(adapter.reads)
    await until(lambda: len(adapter.reads) > reads)
    await _stop(c)
    assert sorted(c.resolved["a1"]) == ["mode", "rpm"]
    assert _listed(adapter.reads[-1][1]) == ["mode", "rpm"]


async def test_a_running_session_is_never_restarted_by_the_result():
    """Applying what was found changes the resolved list only; the task row
    stays the same object, so the session is not opened again."""
    fake = FakeIF(rows=_model())
    adapter = Discovering({"a1": [dp("rpm")]})
    c = collector(fake, adapter)
    await start(c)
    await until(lambda: "c1" in c.connection_tasks)
    task = c.connection_tasks["c1"]
    adapter.found["a1"] = [dp("rpm"), dp("mode")]
    c.request_discovery("a1")
    await _done(c)
    assert c.connection_tasks["c1"] is task
    await _stop(c)
