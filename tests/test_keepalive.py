"""Latest entity rows are rewritten before table retention can drop them.

Retention drops whole chunks, the latest row of an entity included, so a
resolved datapoint or an asset status that never changes would age out after
the table's dropAfter: the board would lose the datapoint. The rewritten rows
are the list and the state in force.
"""

import time
from datetime import datetime, timedelta, timezone

import collector_core.collector as core
from fakes import FakeIF, asset, collector, connection, datapoint, settle, start, stop, until


def _old(days):
    return datetime.now(timezone.utc) - timedelta(days=days)


def _resolved(dp, tsp):
    return {"asset_id": "a1", "datapoint_id": dp, "gateway_id": 1, "connection_id": "c1",
            "name": dp, "unit": "C", "source": "asset", "change_detection": False, "collect": True,
            "deleted": False, "tsp": tsp, "latest_flag": True, "authid": "1", "device_key": 1}


def _model(resolved=(), status=()):
    return {
        "connections": [connection("c1")],
        "asset_instances": [asset("a1")],
        "asset_datapoints": [datapoint("a1", row["datapoint_id"], name=row["datapoint_id"])
                             for row in resolved],
        "resolved_datapoints": list(resolved),
        "asset_status": list(status),
    }


async def _loaded(fake):
    """A collector that read its own rows and the model, without tasks."""
    c = collector(fake)
    await c.load_own_rows()
    await c.follow_asset_model()
    c._ready = True
    await c.reconcile()
    await stop(c)
    fake.written.clear()
    return c


async def test_old_resolved_rows_are_rewritten_whatever_their_tsp_form():
    fake = FakeIF(rows=_model(resolved=[
        _resolved("iso", _old(10).isoformat()),                    # event / own write
        _resolved("ms", _old(10).timestamp() * 1000),               # history read (epoch ms)
        _resolved("dt", _old(10)),                                  # datetime
        _resolved("zulu", _old(10).strftime("%Y-%m-%dT%H:%M:%S.000Z")),
        _resolved("fresh", _old(1).isoformat()),
        _resolved("unknown", None),
    ]))
    c = await _loaded(fake)
    assert await c.reassert_stale_rows() == 4
    await settle(c)
    rows = fake.writes("resolved_datapoints")
    assert sorted(r["datapoint_id"] for r in rows) == ["dt", "iso", "ms", "zulu"]
    for r in rows:
        # The full row minus platform columns.
        assert r["unit"] == "C" and r["connection_id"] == "c1" and r["deleted"] is False
        assert not {"latest_flag", "authid", "device_key"} & set(r)
        assert core._epoch_seconds(r["tsp"]) > time.time() - 60


async def test_a_rewritten_row_is_not_rewritten_again_on_the_next_pass():
    fake = FakeIF(rows=_model(resolved=[_resolved("a", _old(30).isoformat())]))
    c = await _loaded(fake)
    assert await c.reassert_stale_rows() == 1
    assert await c.reassert_stale_rows() == 0


async def test_a_long_unchanged_status_is_rewritten():
    fake = FakeIF(rows=_model(resolved=[_resolved("t", _old(0).isoformat())]))
    c = collector(fake)
    await start(c)
    await until(lambda: fake.statuses("a1") == ["online"])
    await stop(c)
    fake.written.clear()
    assert await c.reassert_stale_rows() == 0  # fresh

    c._written_at[("asset_status", "a1")] -= c.reassert_after + 1  # age the last write
    assert await c.reassert_stale_rows() == 1
    await settle(c)
    (row,) = fake.writes("asset_status")
    assert row == {"tsp": row["tsp"], "asset_id": "a1", "asset_name": "A1", "gateway_id": 1,
                   "connection_id": "c1", "status": "online", "detail": "",
                   "resolve_detail": "", "deleted": False}


async def test_a_deleted_assets_rows_are_not_revived():
    fake = FakeIF(rows=_model(resolved=[_resolved("t", _old(30).isoformat())],
                              status=[{"asset_id": "a1", "asset_name": "A1", "gateway_id": 1,
                                       "connection_id": "c1", "status": "online",
                                       "tsp": _old(30).isoformat()}]))
    c = await _loaded(fake)
    await fake.deliver("asset_instances", asset("a1", tsp=_old(0).isoformat(), deleted=True))
    await settle(c)
    c.reassert_after = 0
    fake.written.clear()
    assert await c.reassert_stale_rows() == 0


async def test_a_removed_datapoint_is_not_revived():
    fake = FakeIF(rows=_model(resolved=[_resolved("t", _old(30).isoformat())]))
    c = await _loaded(fake)
    await fake.deliver("asset_datapoints", datapoint("a1", "t", tsp=_old(0).isoformat(), deleted=True))
    await settle(c)
    fake.written.clear()
    c.reassert_after = 0
    assert await c.reassert_stale_rows() == 0


async def test_forward_only_gateways_write_nothing():
    fake = FakeIF(rows=_model(resolved=[_resolved("a", _old(30).isoformat())]))
    c = await _loaded(fake)
    c.store_data = False
    assert await c.reassert_stale_rows() == 0
    await settle(c)
    assert fake.written == []


def test_the_threshold_stays_far_below_the_template_retention():
    # The core template drops resolved_datapoints and asset_status after 3
    # months; a row must be rewritten long before that even if a pass is
    # missed.
    assert core.REASSERT_AFTER + 2 * core.REASSERT_INTERVAL < 30 * 24 * 3600


async def test_a_resolved_row_from_before_collect_is_written_once_with_it():
    old = _resolved("t", _old(1).isoformat())
    del old["collect"]
    fake = FakeIF(rows=_model(resolved=[old]))
    c = collector(fake)
    await c.load_own_rows()
    await c.follow_asset_model()
    c._ready = True
    await c.reconcile()
    await stop(c)
    (row,) = fake.writes("resolved_datapoints")
    assert row["collect"] is True
