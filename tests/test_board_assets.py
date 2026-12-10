"""The asset of a connection saved on the board, and connections named by
their assets (board_assets.py, ``ProtocolAdapter.board_asset_namespace``,
``board_asset``, ``board_asset_beside_others`` and
``label_connections_by_assets``).

A board form saves one ``connections`` row; the gateway of the connection
adds its asset, once, with an id derived from the connection id. Off unless
the adapter opts in. After that the two are managed each on its own: the
gateway writes no row of ``connections``.
"""

import asyncio
import uuid
from datetime import datetime, timedelta, timezone

import pytest

from collector_core.board_assets import board_asset_id
from collector_core.resolver import is_deleted
from fakes import (
    Adapter,
    FakeIF,
    asset,
    collector,
    connection,
    datapoint,
    iso,
    ms,
    read_ones,
    settle,
    start,
    stop,
    until,
)

NS = uuid.UUID("e9b6dff3-03b2-416d-b4d8-71e7973901b1")
AID = board_asset_id(NS, "c1")


class BoardAdapter(Adapter):
    board_asset_namespace = NS
    asset_noun = "machine"


def saved(cid="c1", tsp=None, **extra):
    """A connection row as the board's New form saves it."""
    return connection(cid, tsp=tsp or iso(2), configured_by="board", **extra)


def added(fake):
    return fake.writes("asset_instances")


def soon(seconds=1):
    """A tsp after every row the gateway wrote in this test: a row users
    save from now on."""
    return (datetime.now(timezone.utc) + timedelta(seconds=seconds)).isoformat()


async def _started(fake, adapter=None):
    c = collector(fake, adapter or BoardAdapter())
    await start(c)
    return c


# --------------------------------------------------------------- the switch


async def test_off_by_default():
    fake = FakeIF()
    c = await _started(fake, Adapter())
    await fake.deliver("connections", saved())
    await settle(c)
    await stop(c)
    assert c.board_assets is None and added(fake) == []


def test_the_namespace_is_a_uuid():
    class Wrong(Adapter):
        board_asset_namespace = "e9b6dff3-03b2-416d-b4d8-71e7973901b1"

    with pytest.raises(ValueError):
        collector(FakeIF(), Wrong())


def test_the_id_is_derived_from_the_connection_and_the_namespace():
    assert board_asset_id(NS, "c1") == board_asset_id(NS, "c1") == str(uuid.uuid5(NS, "c1"))
    assert board_asset_id(NS, "c1") != board_asset_id(NS, "c2")
    assert board_asset_id(NS, "c1") != board_asset_id(uuid.uuid4(), "c1")


# ----------------------------------------------------------------- one save


async def test_one_save_adds_the_asset_and_it_is_collected():
    fake = FakeIF()
    c = await _started(fake)
    await fake.deliver("connections", saved(name="Mill 7"))
    await settle(c)
    (row,) = added(fake)
    assert {k: v for k, v in row.items() if k != "tsp"} == {
        "asset_id": AID, "name": "Mill 7", "connection_id": "c1", "asset_type_id": "",
        "enabled": True, "configured_by": "discovery", "deleted": False,
    }
    assert c.asset_instances[AID] == row  # served at once
    await fake.deliver("asset_datapoints", datapoint(AID, "t", tsp=iso(3)))
    await until(lambda: any(cid == "c1" for cid, _ in c.adapter.reads))
    await stop(c)
    assert len(added(fake)) == 1  # the echo is not a second asset


async def test_saved_while_the_gateway_was_offline_is_added_at_start():
    fake = FakeIF(rows={"connections": [saved(tsp=ms(2))]})
    c = await _started(fake)
    await stop(c)
    assert [row["asset_id"] for row in added(fake)] == [AID]


async def test_added_once_across_restarts_and_never_written_again():
    fake = FakeIF(rows={"connections": [saved(tsp=ms(2))]})
    c = await _started(fake)
    await fake.deliver("connections", saved(tsp=iso(5), name="Renamed"))
    await settle(c)
    await stop(c)
    again = await _started(fake)
    await stop(again)
    assert len(added(fake)) == 1


async def test_not_for_another_gateways_connection():
    fake = FakeIF()
    c = await _started(fake)
    await fake.deliver("connections", saved(gateway_id=2))
    await settle(c)
    await stop(c)
    assert added(fake) == []


async def test_not_for_a_connection_the_assistant_or_the_migration_wrote():
    fake = FakeIF()
    c = await _started(fake)
    for cid, by in (("c1", "agent"), ("c2", "migration")):
        await fake.deliver("connections", connection(cid, tsp=iso(2), configured_by=by))
        # a later board edit does not make it a board-saved connection
        await fake.deliver("connections", connection(cid, tsp=iso(3), configured_by="board"))
    await settle(c)
    await stop(c)
    assert added(fake) == []


async def test_not_again_after_the_asset_was_deleted_or_moved():
    fake = FakeIF(rows={
        "connections": [saved("c1", tsp=ms(2)), saved("c2", tsp=ms(2))],
        "asset_instances": [
            asset(AID, connection_id="c1", tsp=ms(3)),
            asset(AID, connection_id="c1", tsp=ms(4), deleted=True),
            # an asset that was on c2 and moved to another connection
            asset("x", connection_id="c2", tsp=ms(3)),
            asset("x", connection_id="c9", tsp=ms(4)),
        ],
    })
    c = await _started(fake)
    await stop(c)
    assert added(fake) == []


async def test_a_delete_still_on_its_way_wins_over_the_event():
    fake = FakeIF()
    c = await _started(fake)
    fake.rows["connections"] = [saved(tsp=ms(2)), saved(tsp=ms(3), deleted=True)]
    await c.board_assets.check("c1", saved(tsp=iso(2)))
    await stop(c)
    assert added(fake) == []


async def test_a_name_another_asset_has_is_kept_and_reported():
    fake = FakeIF(rows={"asset_instances": [asset("other", connection_id="c9", name="Mill 7")]})
    c = await _started(fake)
    await fake.deliver("connections", saved(name="Mill 7"))
    await settle(c)
    await stop(c)
    assert [row["name"] for row in added(fake)] == ["Mill 7"]
    assert ("'Mill 7' is also the name of another machine. Rename one of them."
            in [r[2] for r in fake.reported])


async def test_a_failed_read_writes_nothing_is_reported_once_and_tried_again():
    fake = FakeIF()
    c = await _started(fake)
    fake.fail_reads.add("connections")
    await fake.deliver("connections", saved(name="Mill 7"))
    await fake.deliver("connections", saved(tsp=iso(3), name="Mill 7"))
    await settle(c)
    assert added(fake) == []
    messages = [r[2] for r in fake.reported]
    assert messages.count("The machine 'Mill 7' could not be added yet. The gateway tries "
                          "again when the machine is saved again or at its next start.") == 1
    fake.fail_reads.discard("connections")
    await fake.deliver("connections", saved(tsp=iso(4), name="Mill 7"))
    await settle(c)
    await stop(c)
    assert [row["asset_id"] for row in added(fake)] == [AID]


# ---------------------------------------------------- the adapter decides


class NewAssetFormAdapter(BoardAdapter):
    """As the Industrial Collector: only a connection its "New asset" form
    saved gets an asset, with the name and type the form wrote."""

    async def board_asset(self, connection):
        if not connection.get("new_asset_name"):
            return None
        return {"name": connection["new_asset_name"],
                "asset_type_id": connection.get("new_asset_type_id") or "",
                "asset_id": "ignored", "configured_by": "ignored"}


async def test_the_adapter_decides_per_connection_and_what_the_asset_is():
    fake = FakeIF()
    c = await _started(fake, NewAssetFormAdapter())
    await fake.deliver("connections", saved("bus"))  # "New connection": none
    await fake.deliver("connections", saved("c1", new_asset_name="Press 4",
                                            new_asset_type_id="press"))
    await settle(c)
    (row,) = added(fake)
    assert row["asset_id"] == AID and row["configured_by"] == "discovery"
    assert row["name"] == "Press 4" and row["asset_type_id"] == "press"
    assert row["connection_id"] == "c1" and row["enabled"] is True
    # a later row of the connection without an asset asks again
    await fake.deliver("connections", saved("bus", tsp=iso(3), new_asset_name="Line 2"))
    await settle(c)
    await stop(c)
    assert [r["name"] for r in added(fake)] == ["Press 4", "Line 2"]


async def test_an_answer_may_pause_the_asset_and_an_empty_name_is_the_connections():
    class Paused(BoardAdapter):
        def board_asset(self, connection):
            return {"name": "", "enabled": False}

    fake = FakeIF()
    c = await _started(fake, Paused())
    await fake.deliver("connections", saved(name="Mill 7"))
    await settle(c)
    await stop(c)
    (row,) = added(fake)
    assert row["name"] == "Mill 7" and row["enabled"] is False


# ------------------------------------------------- labels after a rename


def _failing(state):
    def read(assets):
        if state["down"]:
            raise RuntimeError("refused")
        return read_ones(assets)
    return read


async def _outage(adapter_class, rows):
    state = {"down": False}
    fake = FakeIF(rows=rows)
    c = collector(fake, adapter_class(_failing(state)))
    await start(c)
    await until(lambda: fake.statuses("a1")[-1:] == ["online"])
    # the user renames the asset; the connection keeps its name
    await fake.deliver("asset_instances", asset("a1", tsp=iso(5), name="Mill 7"))
    await settle(c)
    state["down"] = True
    await until(lambda: fake.statuses("a1")[-1:] == ["offline"])
    state["down"] = False
    await until(lambda: fake.statuses("a1")[-1:] == ["online"])
    await stop(c)
    return [r[2] for r in fake.reported], [r[0] for r in fake.reported]


def _rows():
    return {"connections": [connection("c1", name="Old name")],
            "asset_instances": [asset("a1", name="Old name")],
            "asset_datapoints": [datapoint("a1")]}


async def test_connections_named_by_their_assets_show_the_new_name(fast_sleep):
    class Named(Adapter):
        label_connections_by_assets = True

    shown, technical = await _outage(Named, _rows())
    assert shown == ["'Mill 7' is not responding.", "'Mill 7' is back online."]
    assert not any("Old name" in text for text in shown + technical)


async def test_connections_keep_their_own_name_by_default(fast_sleep):
    shown, _ = await _outage(Adapter, _rows())
    assert shown == ["The connection 'Old name' is not responding.",
                     "The connection 'Old name' is back online."]


async def test_a_connection_label_lists_its_live_assets():
    class Named(Adapter):
        label_connections_by_assets = True

    fake = FakeIF(rows={
        "connections": [connection("c1", name="Bus")],
        "asset_instances": [asset("a2", name="Press"), asset("a1", name="Drill"),
                            asset("a3", name="Gone", deleted=True)],
    })
    c = collector(fake, Named())
    await start(c)
    await stop(c)
    assert c._connection_label("c1") == "Drill, Press"
    assert c._connection_label("c9") == "c9"



# ------------------------------------- only the asset the form saved counts


class MarkedAdapter(BoardAdapter):
    """As the Industrial Collector: its "New asset" form marks the
    connection it saves; only a marked one is an asset, and it gets it also
    next to other assets on the connection."""

    board_asset_beside_others = True

    def board_asset(self, connection):
        if connection.get("new_asset") is not True:
            return None
        return {"name": connection.get("name")}


def machine(cid="c1", tsp=None, **extra):
    """A connection row as that form saves it."""
    return saved(cid, tsp=tsp, new_asset=True, **{"name": "Mill 7", **extra})


def _waiting_with_a_further_asset():
    # saved while its gateway was offline; before it came back a further
    # machine was added on the connection's page
    return {"connections": [machine(tsp=ms(2))],
            "asset_instances": [asset("further", tsp=ms(3), configured_by="board")]}


async def test_a_waiting_machine_is_added_next_to_an_asset_put_on_its_connection():
    fake = FakeIF(rows=_waiting_with_a_further_asset())
    c = await _started(fake, MarkedAdapter())
    await stop(c)
    (row,) = added(fake)
    assert row["asset_id"] == AID and row["name"] == "Mill 7" and row["connection_id"] == "c1"
    # once: a second start finds its own asset
    again = await _started(fake, MarkedAdapter())
    await stop(again)
    assert len(added(fake)) == 1


async def test_with_the_default_hook_any_asset_on_the_connection_is_its_asset():
    # every connection saved on the board is one asset there: a connection
    # that has one, however it came, gets no second
    fake = FakeIF(rows=_waiting_with_a_further_asset())
    c = await _started(fake)
    await stop(c)
    assert added(fake) == []


async def test_a_machine_moved_to_this_gateway_is_added_next_to_what_is_on_it():
    fake = FakeIF()
    c = await _started(fake, MarkedAdapter())
    await fake.deliver("connections", machine(gateway_id=2))
    await fake.deliver("asset_instances", asset("further", tsp=iso(3), configured_by="board"))
    await settle(c)
    assert added(fake) == []
    # corrected on the board: this gateway is to add it
    await fake.deliver("connections", machine(tsp=iso(4)))
    await settle(c)
    await stop(c)
    assert [row["asset_id"] for row in added(fake)] == [AID]


async def test_only_its_own_asset_settles_a_marked_connection():
    other = board_asset_id(NS, "c2")
    fake = FakeIF(rows={
        "connections": [machine("c1", tsp=ms(2)), machine("c2", tsp=ms(2)),
                        saved("bus", tsp=ms(2))],
        "asset_instances": [
            # deleted
            asset(AID, connection_id="c1", tsp=ms(3)),
            asset(AID, connection_id="c1", tsp=ms(4), deleted=True),
            # moved to another connection
            asset(other, connection_id="c2", tsp=ms(3)),
            asset(other, connection_id="c9", tsp=ms(4)),
            # a bus several machines share: not marked, the adapter says None
            asset("m1", connection_id="bus", tsp=ms(3)),
        ],
    })
    c = await _started(fake, MarkedAdapter())
    await stop(c)
    assert added(fake) == []


async def test_a_marked_connection_the_assistant_or_the_migration_wrote_gets_none():
    fake = FakeIF()
    c = await _started(fake, MarkedAdapter())
    for cid, by in (("c1", "agent"), ("c2", "migration")):
        await fake.deliver("connections", connection(cid, tsp=iso(2), configured_by=by))
        # the assistant's asset, with an id of its own
        await fake.deliver("asset_instances", asset(f"a-{cid}", connection_id=cid, tsp=iso(2),
                                                    configured_by=by))
        # a later row from the board, even with the mark, does not make it
        # a connection the board created
        await fake.deliver("connections", connection(cid, tsp=iso(3), configured_by="board",
                                                     new_asset=True))
    await settle(c)
    await stop(c)
    again = await _started(fake, MarkedAdapter())
    await stop(again)
    assert added(fake) == []


# ------------------------------- a connection and its asset are two things


async def test_deleting_or_renaming_the_asset_never_touches_its_connection():
    fake = FakeIF()
    c = await _started(fake, MarkedAdapter())
    await fake.deliver("connections", machine())
    await settle(c)
    assert [r["asset_id"] for r in added(fake)] == [AID]
    # renamed, then deleted, each with the asset's own form
    await fake.deliver("asset_instances", {"tsp": soon(1), "asset_id": AID, "name": "Mill 8",
                                           "configured_by": "board"})
    await settle(c)
    await fake.deliver("asset_instances", {"tsp": soon(2), "asset_id": AID, "deleted": True,
                                           "configured_by": "board"})
    await settle(c)
    await stop(c)
    again = await _started(fake, MarkedAdapter())
    await stop(again)
    # the gateway wrote no row of connections: the connection is as saved
    assert fake.writes("connections") == []
    stored = fake.rows["connections"][-1]
    assert stored["name"] == "Mill 7" and not is_deleted(stored)
    assert len(added(fake)) == 1  # and the deleted asset is not added again


# ------------------------------------- a rename is no reason to reconnect


class Discovers(Adapter):
    def __init__(self, *args):
        super().__init__(*args)
        self.discovered = []

    async def discover_datapoints(self, connection, asset):
        self.discovered.append((connection["connection_id"], connection["name"]))
        return []


async def test_a_renamed_connection_keeps_its_session_and_any_other_row_restarts_it(fast_sleep):
    fake = FakeIF(rows=_rows())
    c = collector(fake, Discovers())
    await start(c)
    await until(lambda: c.adapter.reads and c.adapter.discovered)
    task = c.connection_tasks["c1"]
    # renamed on the board or by the assistant
    await fake.deliver("connections", connection("c1", tsp=iso(5), name="Hall 2",
                                                 configured_by="agent"))
    await settle(c)
    reads = len(c.adapter.reads)
    await until(lambda: len(c.adapter.reads) > reads + 2)
    assert c.connection_tasks["c1"] is task and len(c.adapter.sessions) == 1
    assert c.adapter.closed == [] and c.connections["c1"]["name"] == "Hall 2"
    assert c._connection_label("c1") == "Hall 2"
    # the session's row shows the new name, and nothing is discovered again
    assert c.adapter.sessions[0].connection["name"] == "Hall 2"
    assert c.adapter.discovered == [("c1", "Old name")]
    # saved again without a change: a new session, as before
    await fake.deliver("connections", connection("c1", tsp=iso(6), name="Hall 2",
                                                 configured_by="agent"))
    await until(lambda: len(c.adapter.sessions) == 2)
    # a rename together with another change: a new session
    await fake.deliver("connections", connection("c1", tsp=iso(7), name="Hall 3",
                                                 collect_interval=2))
    await until(lambda: len(c.adapter.sessions) == 3)
    await stop(c)
    assert c.adapter.sessions[-1].connection["name"] == "Hall 3"


# -------------------------------- texts for users who know only their assets


class Machines(Adapter):
    label_connections_by_assets = True
    asset_noun = "machine"


async def _run(fake, adapter):
    """``Collector.run`` up to its endless wait (background loops stubbed)."""
    c = collector(fake, adapter)

    async def idle(*args):
        pass

    c._flush_loop = c._reassert_loop = c.register_gateway = idle
    c.adapter.start_background = idle
    task = asyncio.ensure_future(c.run())
    await asyncio.sleep(0.01)
    task.cancel()
    await stop(c)
    return [r[2] for r in fake.reported if r[1] == "info"]


async def test_a_gateway_without_anything_to_read_says_so_in_the_users_words():
    class Hidden(Adapter):
        label_connections_by_assets = True

    assert await _run(FakeIF(), Machines()) == [
        "No machine configured yet — add a machine to start collecting."]
    assert await _run(FakeIF(), Hidden()) == [
        "No asset configured yet — add an asset to start collecting."]
    # an app whose users know connections
    assert await _run(FakeIF(), Adapter()) == [
        "No connections configured yet — add a connection and an asset to start collecting."]
    named = Adapter()
    named.asset_noun = "machine"
    assert "add a connection and an asset" in (await _run(FakeIF(), named))[0]


async def test_no_state_speaks_of_a_connection_where_users_know_none():
    fake = FakeIF(rows=_rows())
    c = collector(fake, Machines())
    await start(c)
    await until(lambda: fake.statuses("a1") == ["online"])
    await fake.deliver("connections", connection("c1", tsp=iso(5), name="Old name", deleted=True))
    await settle(c)
    last = fake.writes("asset_status")[-1]
    assert last["status"] == "offline" and last["detail"] == (
        "The address settings of this machine were deleted. Delete the machine and add it again.")
    await fake.deliver("asset_instances", asset("a1", tsp=iso(6), deleted=True))
    await settle(c)
    await stop(c)
    assert fake.writes("asset_status")[-1]["detail"] == "The machine was deleted."


async def test_the_migrations_toasts_count_the_users_assets():
    from test_migration import APP, Migrating, old_asset

    class Hidden(Migrating):
        label_connections_by_assets = True
        asset_noun = "machine"

    for names, said in ((["Press 1"], "1 machine was carried over to the asset model."),
                        (["Press 1", "Press 2"], "2 machines were carried over to the asset model.")):
        fake = FakeIF(rows={"assets": [old_asset(name) for name in names]})
        c = collector(fake, Hidden(), app_name=APP)
        await start(c)
        await stop(c)
        assert [r[2] for r in fake.reported if r[1] == "info"] == [said]
        assert c._user_text("its connections", "its {nouns}, {a} {noun}") == "its machines, a machine"

