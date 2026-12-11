"""A fake IronFlock platform and a fake protocol for the collector tests.

``FakeIF`` keeps the rows of every table in the order they were written, the
board's as well as the gateway's, and answers ``getHistory`` the way the data
backend does: the ``latest`` marker keeps the last row of every entity (by the
table's key columns), then the predicates filter. ``deliver`` stores a row and
calls the table's subscription handlers, like a row the board saves. A row a
gateway writes to a table it subscribed to comes back the same way (``echo``).
An entity table stores a partial row as the platform does: a column the row
leaves out keeps the value of the entity's row before it, and the stored row
is what a read returns and a subscription delivers (``written`` keeps the
row as it was sent).
Several collectors may share one ``FakeIF``, as the gateways of one project.
"""

import asyncio
from datetime import datetime, timezone

from collector_core.adapter import ProtocolAdapter, ProtocolSession
from collector_core.collector import Collector

KEYS = {
    "gateway_settings": ("gateway_id",),
    "connections": ("connection_id",),
    "asset_instances": ("asset_id",),
    "asset_types": ("asset_type_id",),
    "asset_type_datapoints": ("asset_type_id", "datapoint_id"),
    "asset_datapoints": ("asset_id", "datapoint_id"),
    "resolved_datapoints": ("asset_id", "datapoint_id"),
    "asset_status": ("asset_id",),
    # the tables of v3, which the migration reads
    "assets": ("gateway_id", "asset_name"),
    "datapoints": ("gateway_id", "asset_name", "datapoint_id"),
    "datapoint_settings": ("gateway_id", "asset_name", "datapoint_id"),
}

_real_sleep = asyncio.sleep


def _matches(row, predicate):
    column, operator = predicate.get("column"), predicate.get("operator")
    value = row.get(column)
    if operator == "=":
        return value == predicate.get("value")
    if operator == "IN":
        return value in predicate.get("value")
    if operator == "IS NULL":
        return value is None
    raise AssertionError(f"operator {operator} not faked")


class FakeIF:
    def __init__(self, rows=None, during_read=None):
        self.rows = {table: list(table_rows) for table, table_rows in (rows or {}).items()}
        self.during_read = dict(during_read or {})
        self.handlers = {}
        self.log = []
        self.queries = []
        self.written = []
        self.reported = []
        self.fail_reads = set()
        # Writes: the tables that refuse a write, and the number of rows
        # still accepted before every write is refused (None: no limit).
        self.fail_writes = set()
        self.rows_until_refused = None
        # Whether a written row of a subscribed table is delivered to its
        # handler, as the platform does.
        self.echo = True

    # ----------------------------------------------------------- the board

    def _stored(self, table, row):
        """``row`` as the platform stores it: with the columns it leaves out
        carried over from the entity's row before it."""
        keys = KEYS.get(table)
        if not keys or not isinstance(row, dict):
            return row
        key = tuple(row.get(k) for k in keys)
        for previous in reversed(self.rows.get(table, [])):
            if tuple(previous.get(k) for k in keys) == key:
                missing = {k: v for k, v in previous.items() if k not in row}
                return {**missing, **row} if missing else row
        return row

    async def deliver(self, table, row):
        """The board saves a row: stored, then the subscriptions fire."""
        row = self._stored(table, row)
        self.rows.setdefault(table, []).append(row)
        await self._fire(table, row)

    async def _fire(self, table, row):
        for handler in list(self.handlers.get(table, ())):
            result = handler(row)
            if asyncio.iscoroutine(result):
                await result

    # ------------------------------------------------------------- the SDK

    async def subscribe_to_table(self, table, handler):
        self.log.append(("subscribe", table))
        self.handlers.setdefault(table, []).append(handler)

    async def getHistory(self, table, params):
        self.log.append(("read", table))
        self.queries.append((table, params))
        if table in self.fail_reads:
            raise RuntimeError(f"read of {table} refused")
        hook = self.during_read.pop(table, None)
        if hook is not None:
            await hook(self)
        rows = list(self.rows.get(table, []))
        filters = params.get("filterAnd", [])
        if any(f.get("latest") for f in filters):
            keys = KEYS[table]
            latest = {}
            for row in rows:
                latest[tuple(row.get(k) for k in keys)] = row
            rows = list(latest.values())
        for predicate in filters:
            if "column" in predicate:
                rows = [row for row in rows if _matches(row, predicate)]
        return rows[: params.get("limit", 10000)]

    async def append_to_table(self, table, row):
        if table in self.fail_writes:
            raise RuntimeError(f"write to {table} refused")
        if self.rows_until_refused is not None:
            if self.rows_until_refused <= 0:
                raise RuntimeError(f"write to {table} refused")
            self.rows_until_refused -= 1
        self.written.append((table, row))
        row = self._stored(table, row)
        self.rows.setdefault(table, []).append(row)
        if self.echo:
            await self._fire(table, row)

    async def append_rows_to_table(self, table, rows):
        for row in rows:
            await self.append_to_table(table, row)

    async def report_error(self, message, level="error", user_message=None, **kwargs):
        self.reported.append((message, level, user_message))

    # ------------------------------------------------------------ for tests

    def writes(self, table):
        return [row for written_table, row in self.written if written_table == table]

    def statuses(self, asset_id):
        return [row["status"] for row in self.writes("asset_status") if row["asset_id"] == asset_id]


class Session(ProtocolSession):
    def __init__(self, adapter, connection):
        self.adapter = adapter
        self.connection = connection

    async def read_values(self, assets):
        self.adapter.reads.append((self.connection["connection_id"], assets))
        return self.adapter.read(assets)

    async def close(self):
        self.adapter.closed.append(self.connection["connection_id"])


def read_ones(assets):
    """Every datapoint of every asset reads 1."""
    return {
        entry["asset"]["asset_id"]: {dp["datapoint_id"]: 1 for dp in entry["datapoints"]}
        for entry in assets
    }


class Adapter(ProtocolAdapter):
    def __init__(self, read=read_ones):
        self.read = read
        self.sessions = []
        self.reads = []
        self.closed = []
        self.settings = []

    def create_session(self, connection):
        session = Session(self, connection)
        self.sessions.append(session)
        return session

    def format_value(self, asset, datapoint, raw):
        return raw

    async def apply_settings(self, settings_row):
        self.settings.append(settings_row)


def collector(fake=None, adapter=None, **kw):
    c = Collector(device_name="gw", device_key=1, adapter=adapter or Adapter(), **kw)
    c.set_ironflock(fake if fake is not None else FakeIF())
    return c


async def start(c):
    """The asset-model part of ``Collector.run``."""
    await c.load_own_rows()
    await c.follow_asset_model()
    await c._migrate_at_start()
    c._ready = True
    await c.reconcile()
    await c.follow_board_assets()
    await settle(c)


async def settle(c):
    """Wait until no reconcile pass is pending, then for the drains and
    refreshes started so far."""
    for _ in range(100):
        task = c._reconciler
        if task is not None and not task.done():
            await asyncio.wait({task}, timeout=1)
        elif c._dirty and c._ready:
            await _real_sleep(0)
        else:
            break
    else:
        raise AssertionError("collector did not settle")
    pending = [t for t in c._draining | c._refreshing if not t.done()]
    if pending:
        await asyncio.wait(pending, timeout=3)
    await _real_sleep(0)


async def until(predicate, steps=500):
    for _ in range(steps):
        if predicate():
            return
        await _real_sleep(0)
    raise AssertionError("condition not reached")


async def stop(c):
    """Cancel the connection tasks, the discoveries and a waiting migration,
    and wait for the sessions to close."""
    tasks = list(c.connection_tasks.values())
    for connection_id in list(c.connection_tasks):
        c.stop_connection_task(connection_id)
    if c._migration_retry is not None and not c._migration_retry.done():
        c._migration_retry.cancel()
        tasks.append(c._migration_retry)
    for task in list(c._discovery_tasks.values()) + list(c._discovery_requests.values()):
        task.cancel()
        tasks.append(task)
    if tasks:
        await asyncio.wait(tasks, timeout=1)
    await settle(c)


# ---------------------------------------------------------------- rows

def ms(second):
    """A tsp as a history read returns it: epoch milliseconds."""
    return datetime(2026, 1, 1, 0, 0, second, tzinfo=timezone.utc).timestamp() * 1000


def iso(second):
    """The same moment as a table event carries it: ISO text."""
    return datetime(2026, 1, 1, 0, 0, second, tzinfo=timezone.utc).isoformat()


def connection(cid="c1", tsp=None, gateway_id=1, **extra):
    return {"tsp": tsp or ms(1), "connection_id": cid, "name": cid.upper(),
            "gateway_id": gateway_id, "collect_interval": 1, **extra}


def asset(aid="a1", tsp=None, connection_id="c1", **extra):
    return {"tsp": tsp or ms(1), "asset_id": aid, "name": aid.upper(),
            "connection_id": connection_id, **extra}


def datapoint(aid="a1", dp="t", tsp=None, **extra):
    return {"tsp": tsp or ms(1), "asset_id": aid, "datapoint_id": dp,
            "name": dp.upper(), "unit": "C", **extra}


def asset_type(tid="T", tsp=None, **extra):
    return {"tsp": tsp or ms(1), "asset_type_id": tid, "name": tid, **extra}


def type_datapoint(tid="T", dp="t", tsp=None, **extra):
    return {"tsp": tsp or ms(1), "asset_type_id": tid, "datapoint_id": dp, **extra}
