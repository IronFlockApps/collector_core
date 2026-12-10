"""The asset of a connection saved on the board.

A board form saves what the user enters in one row. When that row is a
connection, the gateway of the connection writes what else belongs to it,
the asset, once (``ProtocolAdapter.board_asset_namespace`` turns it on,
``ProtocolAdapter.board_asset`` says whether a connection gets one, and
which):

* for a connection of this gateway (``gateway_id``) that is live and was
  created on the board (its first row says ``configured_by: board``);
* when it has not got its asset yet. With the default ``board_asset``
  (every connection saved on the board is one asset) that is: no asset has
  ever been on it, no row of ``asset_instances``, deleted ones included,
  names the connection, and none has the derived id. For an adapter whose
  ``board_asset`` answers only for the connections a form saved as an asset
  (``board_asset_beside_others``) only the asset with the derived id counts,
  whether it exists or ever existed: an asset someone else put on the
  connection in the meantime, such as a further machine added while the
  gateway was offline, does not take the place of the one the user saved;
* with the id derived from the connection id (``board_asset_id``), the
  columns the adapter answers, ``enabled`` true unless it says otherwise and
  ``configured_by: discovery``, as a gateway writes an asset it found
  (ARCHITECTURE.md, "Rows a gateway writes into the users' tables"). The row
  is never written again.

A connection the AI assistant (``configured_by: agent``) or the migration
(``migration``) wrote was not created on the board, so the gateway leaves it
alone, also while the assistant's asset row is still on its way, and
whatever ``board_asset_beside_others`` says.

Triggers: every row of ``connections`` the core's subscription delivers, and
once at start the connections the core has read, which covers those saved
while the gateway was offline. Nothing polls. A failure is reported once per
connection and tried again with its next row or at the next start.

The gateway writes no row of ``connections`` here: a connection and its
asset are two things users manage, each deleted and renamed on its own.
"""

import asyncio
import inspect
import uuid
from datetime import datetime, timezone

from collector_core.resolver import is_deleted

CONFIGURED_BY = "discovery"
LATEST = {"latest": True}
# The rows of one connection, or the live assets of a project, that one read
# returns (the SDK's limit).
READ_LIMIT = 10000
# The columns of the asset row the core sets, whatever the adapter answers.
CORE_COLUMNS = ("tsp", "asset_id", "connection_id", "configured_by", "deleted")


def _now():
    return datetime.now(timezone.utc).isoformat()


def board_asset_id(namespace, connection_id):
    """The ``asset_id`` of the asset the gateway adds to the board's
    connection ``connection_id``: the same for every gateway, every start
    and every pass."""
    return str(uuid.uuid5(namespace, str(connection_id)))


def _when(row):
    """A row's tsp for ordering (reads give epoch ms, events ISO text)."""
    value = (row or {}).get("tsp")
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        return value / 1000.0 if value > 1e11 else float(value)
    try:
        return datetime.fromisoformat(str(value).replace("Z", "+00:00")).timestamp()
    except ValueError:
        return float("-inf")


def _blank(value):
    return value is None or (isinstance(value, str) and not value.strip())


class BoardAssets:
    """Adds the asset of every connection saved on the board for this
    gateway that the adapter gives one. Built by the ``Collector`` when the
    adapter sets ``board_asset_namespace``."""

    def __init__(self, collector, namespace):
        self._collector = collector
        self.namespace = namespace
        self._lock = asyncio.Lock()
        # Connections settled for this process: they have, or had, their
        # asset, or were not created on the board. Neither changes again.
        self._settled = set()
        self._reported = set()
        # Set once the connections read at start have been looked at; rows
        # delivered before are looked at by that first pass.
        self.started = False

    @property
    def _if(self):
        return self._collector.ironflock

    @property
    def _noun(self):
        return getattr(self._collector.adapter, "asset_noun", None) or "asset"

    @property
    def _beside_others(self):
        return getattr(self._collector.adapter, "board_asset_beside_others", False) is True

    def asset_id(self, connection_id):
        return board_asset_id(self.namespace, connection_id)

    async def start(self):
        """Look at the connections the core has read (the core's
        subscription to ``connections`` is active, so a row saved meanwhile
        is not missed) and add the assets that are missing."""
        for connection_id, row in list(self._collector.connections.items()):
            await self.check(connection_id, row)
        self.started = True

    async def on_row(self, row):
        """A row of ``connections`` the subscription delivered."""
        if self.started and isinstance(row, dict) and row.get("connection_id"):
            await self.check(row["connection_id"], row)

    async def check(self, connection_id, row):
        """Add the asset when ``row``, the connection's row just applied or
        read, is one of this gateway's live connections that needs one.
        Never raises: a failure is reported, and the next row of the
        connection or the next start tries again."""
        connection_id = str(connection_id)
        if connection_id in self._settled or not self._collector._is_own(row) or is_deleted(row):
            return
        try:
            async with self._lock:
                await self._check(connection_id)
        except asyncio.CancelledError:
            raise
        except Exception as e:
            await self._failed(connection_id, row, e)

    def _known_asset(self, connection_id):
        """Whether the rows in force already show the connection's asset
        (deleted ones included): the one with the derived id, and unless
        only that one counts (``board_asset_beside_others``) any asset on
        the connection."""
        assets = self._collector.asset_instances
        if self.asset_id(connection_id) in assets:
            return True
        if self._beside_others:
            return False
        return any(
            str(asset.get("connection_id")) == connection_id for asset in list(assets.values())
        )

    async def _check(self, connection_id):
        if connection_id in self._settled:
            return
        if self._known_asset(connection_id):
            self._settled.add(connection_id)
            return
        # The connection's rows decide, not the event: who created it, and
        # whether it is still this gateway's and live (a delete saved later
        # may still be on its way to the subscription).
        history = sorted(
            await self._if.getHistory(
                "connections",
                {
                    "limit": READ_LIMIT,
                    "filterAnd": [
                        {"column": "connection_id", "operator": "=", "value": connection_id}
                    ],
                },
            )
            or [],
            key=_when,
        )
        if not history:
            return
        if history[0].get("configured_by") != "board":
            self._settled.add(connection_id)
            return
        connection = {**history[-1], "connection_id": connection_id}
        if not self._collector._is_own(connection) or is_deleted(connection):
            return
        answer = self._collector.adapter.board_asset(connection)
        if inspect.isawaitable(answer):
            answer = await answer
        if answer is None:
            return  # this connection gets no asset, for now
        if await self._had_asset(connection_id):
            self._settled.add(connection_id)
            return
        row = self._row(connection, answer)
        clash = await self._name_clash(row["name"], row["asset_id"])
        await self._if.append_to_table("asset_instances", row)
        self._settled.add(connection_id)
        # Served at once; the subscription's echo of the same row is not
        # applied twice.
        if self._collector._apply_row("asset_instances", row):
            self._collector._request_reconcile()
        print(f"added the {self._noun} '{row['name']}' saved on the board (asset {row['asset_id']})")
        if clash:
            await self._collector.report_error(
                f"the new {self._noun} '{row['name']}' has the name of the asset {clash}",
                level="warn",
                asset_name=row["name"],
                user_message=(
                    f"'{row['name']}' is also the name of another {self._noun}. "
                    "Rename one of them."
                ),
            )

    def _row(self, connection, answer):
        connection_id = connection["connection_id"]
        row = {"enabled": True, "asset_type_id": ""}
        row.update({k: v for k, v in dict(answer).items() if k not in CORE_COLUMNS})
        if _blank(row.get("name")):
            row["name"] = connection.get("name") if not _blank(connection.get("name")) else connection_id
        row.update(
            {
                "tsp": _now(),
                "asset_id": self.asset_id(connection_id),
                "connection_id": connection_id,
                "configured_by": CONFIGURED_BY,
                "deleted": False,
            }
        )
        return row

    async def _had_asset(self, connection_id):
        """Whether any row of ``asset_instances`` ever had the derived id
        or, unless only that asset counts (``board_asset_beside_others``),
        ever named the connection: an asset deleted alone, or with its
        connection, or moved to another connection, still has its rows."""
        columns = [("asset_id", self.asset_id(connection_id))]
        if not self._beside_others:
            columns.insert(0, ("connection_id", connection_id))
        for column, value in columns:
            rows = await self._if.getHistory(
                "asset_instances",
                {"limit": 1, "filterAnd": [{"column": column, "operator": "=", "value": value}]},
            )
            if rows:
                return True
        return False

    async def _name_clash(self, name, asset_id):
        """The id of a live asset of the project named ``name``, if any. The
        board does not check names, so the asset is added all the same, and
        users are told. A failed read finds none."""
        try:
            rows = await self._if.getHistory(
                "asset_instances", {"limit": READ_LIMIT, "filterAnd": [LATEST]}
            )
        except Exception as e:
            print(f"could not check the name of the new {self._noun} '{name}': {e}")
            return None
        wanted = str(name).strip()
        for row in rows or []:
            if (
                not is_deleted(row)
                and str(row.get("name") or "").strip() == wanted
                and str(row.get("asset_id")) != asset_id
            ):
                return row.get("asset_id")
        return None

    async def _failed(self, connection_id, row, exc):
        name = (row or {}).get("name") or connection_id
        print(f"could not add the {self._noun} '{name}' saved on the board: {exc}")
        if connection_id in self._reported:
            return
        self._reported.add(connection_id)
        await self._collector.report_error(
            f"could not add the asset of the connection {connection_id}: {exc}",
            level="warn",
            asset_name=name,
            user_message=(
                f"The {self._noun} '{name}' could not be added yet. The gateway tries again "
                f"when the {self._noun} is saved again or at its next start."
            ),
        )
