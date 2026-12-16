"""Protocol-agnostic collector core.

Owns everything that is identical regardless of the wire protocol: registering
the gateway, following the board-written tables of the asset model
(``connections``, ``asset_instances``, ``asset_types``,
``asset_type_datapoints``, ``asset_datapoints``) and ``gateway_settings``
subscribe-first, resolving each asset's datapoint list and writing it to
``resolved_datapoints``, running one collection task and one protocol session
per connection (paced polling or protocol-pushed streams), assembling the
``measurements`` rows, tracking each asset's online/offline/paused state in
``asset_status``, writing to IronFlock, and refreshing the app's transforms
after its writes. All protocol specifics are delegated to an injected
``ProtocolAdapter`` (see ``collector_core.adapter``).

A gateway serves the connections whose ``gateway_id`` is its device key and
the assets on those connections. Data writes (measurements, resolved
datapoints, asset status) can be disabled per gateway via the ``store_data``
setting for forward-only deployments; configuration is still read live from
the platform.

At every start, before it applies the configuration, the core carries this
gateway's rows of the v3 tables over to the asset model, for an app whose
adapter says how (``migrate_old_assets``, ``collector_core.migration``).
"""

import asyncio
import inspect
import json
import os
import sys
import time
import traceback
from collections import deque
from contextlib import aclosing
from datetime import datetime, timezone
from importlib import metadata

import uuid

from collector_core import migration, resolver
from collector_core.adapter import (
    PLATFORM_COLUMNS,
    DatapointsChanged,
    ProtocolAdapter,
    emit_error,
)
from collector_core.board_assets import BoardAssets
from collector_core.errors import CollectorError
from collector_core.resolver import is_deleted
from collector_core.storable import storable

# Max data rows buffered locally while the cloud link is down, when the
# gateway_settings row sets no buffer_size. Oldest rows are dropped on overflow.
DEFAULT_BUFFER_SIZE = 10000

# How often the background flusher retries draining the buffer (seconds).
FLUSH_INTERVAL = 15

# Max rows per bulk insert, so catching up a large backlog is split into
# several capped requests instead of one oversized one.
BULK_CHUNK_MAX = 5000

# Sentinel for "no value seen yet" in the change-detection cache, so a genuine
# None reading is distinguished from a datapoint that has never been published.
_UNSET = object()

# Keeping entity rows alive. Table retention (dropAfter) drops whole chunks,
# the latest row of an entity included, so a resolved datapoint or an asset
# status that never changes ages out of its table and the board loses it. The
# core rewrites the latest resolved_datapoints and asset_status rows it owns
# once they are older than REASSERT_AFTER (seconds), checking every
# REASSERT_INTERVAL. Both must stay far below the shortest dropAfter an app
# gives those tables (the core template uses 3 months).
REASSERT_AFTER = 7 * 24 * 3600
REASSERT_INTERVAL = 6 * 3600

# A repaired (unstorable) row is reported at most once per asset, table and
# kind of repair in this window, so a device sending bad values every second
# produces one toast an hour, not one per row.
REPAIR_REPORT_INTERVAL = 3600

# Following the config tables. The core subscribes first and reads the current
# rows afterwards, so a row saved in between is not lost, and applies a row
# only when its tsp is newer than the last one applied for that entity. A row
# can arrive twice, from the read and from the subscription, with its tsp in
# two forms (epoch milliseconds from the read, ISO text from the event); rows
# within this many seconds of each other count as the same row.
SAME_ROW_WINDOW = 0.001

# The read filter for the current row of every entity (the data backend
# derives it from the table's maintainLatestFlagFor columns). The former
# physical latest_flag column no longer exists.
LATEST = {"latest": True}

# Refreshing the app's transforms after the core writes a table they read
# (see Collector.request_refresh). Two refreshes of one transform are at least
# REFRESH_MIN_INTERVAL seconds apart, so a mapping driven by measurements
# cannot hammer the data backend. A refresh refused with
# URI_REFRESH_IN_PROGRESS (a scheduled refresh holds the view) is retried once
# after REFRESH_RETRY_DELAY seconds.
REFRESH_MIN_INTERVAL = 2.0
REFRESH_RETRY_DELAY = 2.0
REFRESH_IN_PROGRESS = "URI_REFRESH_IN_PROGRESS"

# The most rows one read returns (the SDK's getHistory limit for a table).
# The core says so when a read hits the limit, since the rows beyond it are
# not read.
READ_LIMIT = 10000

# Ids per read with the IN operator (the assets of a set of connections, the
# datapoint rows of a set of assets).
IN_CHUNK = 100

# How long a restarted connection task waits for the task it replaces to close
# its session (seconds).
TASK_STOP_TIMEOUT = 10

# How long the core waits before it applies the configuration again after a
# pass failed (a read refused while the link is down), in seconds.
RECONCILE_RETRY = 15

# How long the core waits before it tries the migration from the v3 tables
# again after a pass failed (the old rows could not be read, the new rows
# could not be written), in seconds. The wait doubles with every failed pass,
# up to MIGRATION_RETRY_MAX: a pass reads the gateway's old rows again.
MIGRATION_RETRY = 15
MIGRATION_RETRY_MAX = 300

# How long a session that raised DatapointsChanged waits for the discovery
# of its assets before it opens again (seconds). A discovery that takes longer
# goes on, and its result reaches the session through the provider.
DISCOVERY_WAIT = 30

# The board-written tables of the asset model the core follows, with the
# columns that key their rows (maintainLatestFlagFor).
FOLLOWED_KEYS = {
    "asset_types": ("asset_type_id",),
    "asset_type_datapoints": ("asset_type_id", "datapoint_id"),
    "connections": ("connection_id",),
    "asset_instances": ("asset_id",),
    "asset_datapoints": ("asset_id", "datapoint_id"),
}

# The tables the core writes besides measurements and gateway_registry.
RESOLVED = "resolved_datapoints"
STATUS = "asset_status"


def _now():
    return datetime.now(timezone.utc).isoformat()


def _epoch_seconds(value):
    """A row's ``tsp`` as epoch seconds, or None when it cannot be read.

    History reads return timestamps as epoch milliseconds, the core's own
    writes and the table events carry ISO strings, and a test may pass a
    datetime; all three must agree for the keep-alive to judge a row's age.
    """
    if isinstance(value, bool) or value is None:
        return None
    if isinstance(value, datetime):
        moment = value if value.tzinfo else value.replace(tzinfo=timezone.utc)
        return moment.timestamp()
    if isinstance(value, (int, float)):
        return value / 1000.0 if value > 1e11 else float(value)
    text = str(value).strip()
    try:
        return _epoch_seconds(float(text))
    except ValueError:
        pass
    try:
        moment = datetime.fromisoformat(text.replace("Z", "+00:00"))
    except ValueError:
        return None
    return _epoch_seconds(moment)


def _collect_interval(connection):
    """The connection's ``collect_interval`` in whole seconds, at least 1. A
    missing or unreadable value means 1."""
    try:
        return max(int(float(connection.get("collect_interval") or 1)), 1)
    except (TypeError, ValueError, OverflowError):
        return 1


def _tolerate_unencodable_output(streams=None):
    """Let the process log any text, lone surrogates included.

    The core and its adapters print device-derived text (an exception quoting
    a payload, a datapoint name). In the app image stdout is strict UTF-8, so
    printing a lone surrogate raises UnicodeEncodeError — inside the very
    handler that reports a failed connection, which then ends its task.
    ``backslashreplace`` prints such a character as ``\\ud800`` instead.
    ``Collector.run`` is the app's main function, so the process is the
    core's to configure.
    """
    for stream in streams if streams is not None else (sys.stdout, sys.stderr):
        try:
            stream.reconfigure(errors="backslashreplace")
        except Exception:
            pass  # not a TextIOWrapper (pytest capture, a pipe wrapper): leave it


def outage_cause(exc):
    """Name the layer behind a failed platform write, for the outage log line.

    The collector only ever sees the exception the SDK raises, but its text
    often carries the platform's own error. The one worth telling apart is
    the platform's table service failing to reach *its* Postgres (pg-pool
    reporting ECONNREFUSED on port 5432): the gateway's link to the router
    is fine, and nothing on the gateway can fix it. Everything else stays
    the generic "link down" (router unreachable, auth, timeouts).
    """
    text = str(exc)
    if "ECONNREFUSED" in text and ("5432" in text or "pg-pool" in text):
        return "platform database unreachable (platform-side, not the gateway link)"
    return "link down"


class _TransformRefresh:
    """Refresh bookkeeping of one transform (see ``Collector.request_refresh``).

    ``requested`` counts the requests, ``completed`` is the request count the
    last finished refresh covered: a refresh that starts after a request
    covers it. One worker task at a time runs the refreshes, so at most one is
    in flight and the requests made meanwhile wait as one more refresh.
    """

    __slots__ = ("changed", "completed", "last", "requested", "worker")

    def __init__(self):
        self.requested = 0
        self.completed = 0
        self.last = None  # monotonic end of the last refresh
        self.worker = None
        self.changed = asyncio.Condition()


def _transform_lists(mapping):
    """``refresh_transforms`` as {table: [transform, ...]}; a single name may
    be given as a string."""
    lists = {}
    for table, names in (mapping or {}).items():
        if isinstance(names, str):
            names = [names]
        lists[table] = [name for name in names if name]
    return lists


def _strip(row):
    """``row`` without the columns the platform stamps onto rows it returns."""
    return {key: value for key, value in row.items() if key not in PLATFORM_COLUMNS}


def _enabled(row):
    """Null-safe pause switch: only an explicit false pauses, so rows and
    board forms that omit the column keep running."""
    return row.get("enabled") is not False


# The columns of a connection row that say nothing about how its device is
# reached or read: its label and who stamped the row when.
LABEL_COLUMNS = frozenset(("name", "configured_by", *PLATFORM_COLUMNS))


def _only_renamed(previous, row):
    """Whether ``row`` differs from ``previous``, the connection row in
    force, in its ``name`` and in nothing a session or a discovery works
    with. A row saved again without a change is not a rename: it restarts
    the session, as every other newer row does."""
    if _norm(previous.get("name")) == _norm(row.get("name")):
        return False
    return all(
        _norm(previous.get(column)) == _norm(row.get(column))
        for column in (set(previous) | set(row)) - LABEL_COLUMNS
    )


def _label(connection, connection_id=None):
    """A connection's name for log lines and toasts, its id without one."""
    return (connection or {}).get("name") or connection_id or (connection or {}).get("connection_id")


def _norm(value):
    """A value in a form that compares equal however the platform returned
    it: numeric columns may come back as float or text, JSON columns as an
    object or as JSON text."""
    if value is None or isinstance(value, bool):
        return value
    if isinstance(value, dict):
        return {str(key): _norm(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [_norm(item) for item in value]
    if isinstance(value, str):
        text = value.strip()
        if text[:1] in ("{", "["):
            try:
                return _norm(json.loads(text))
            except ValueError:
                pass
    try:
        return float(value)
    except (TypeError, ValueError, OverflowError):
        return str(value)


def _same_row(a, b):
    """Whether two rows of a table hold the same values, platform columns
    aside. A column one row leaves out counts as null."""
    if a is None or b is None:
        return a is b
    keys = (set(a) | set(b)) - set(PLATFORM_COLUMNS)
    return all(_norm(a.get(key)) == _norm(b.get(key)) for key in keys)


def _core_version():
    """The installed version of this package, or None when it runs from a
    source tree that was never installed."""
    try:
        return metadata.version("ironflock-collector-core")
    except metadata.PackageNotFoundError:
        return None


class Collector:
    def __init__(
        self,
        device_name,
        device_key,
        adapter,
        store_data=True,
        on_error=None,
        ports=None,
        refresh_transforms=None,
        app_name=None,
        refresh_for_other_gateways=False,
    ):
        self.device_name = device_name
        self.device_key = device_key
        self.adapter = adapter
        # The app's technical name (for the Industrial Collector
        # "PLCCollector"). The ids of the connections and assets the
        # migration makes from the v3 tables are derived from it, so it is
        # needed when the adapter implements migrate_asset and must never
        # change afterwards (collector_core.migration).
        self.app_name = app_name
        if self._adapter_migrates():
            if not isinstance(app_name, str) or not app_name.strip():
                raise ValueError(
                    "Collector needs app_name (the app's technical name) when the adapter "
                    "implements migrate_asset: the migrated ids are derived from it"
                )
            table = getattr(adapter, "migration_switch_table", None)
            if table is not None and table not in migration.SWITCH_TABLES:
                raise ValueError(
                    f"migration_switch_table is {table!r}; it is one of "
                    f"{', '.join(map(repr, migration.SWITCH_TABLES))} or None"
                )
        # The asset of a connection saved on the board (board_assets.py):
        # on when the adapter sets board_asset_namespace.
        namespace = getattr(adapter, "board_asset_namespace", None)
        if namespace is not None and not isinstance(namespace, uuid.UUID):
            raise ValueError(
                f"board_asset_namespace is {namespace!r}; it is a uuid.UUID or None"
            )
        self.board_assets = BoardAssets(self, namespace) if namespace is not None else None
        # Optional reporting hook so an implementation can own the report_error
        # call. Signature: on_error(message, *, level, user_message, asset_name);
        # may be sync or async. When None (default) the core reports directly to
        # the platform error-logs table via the injected SDK handle.
        self.on_error = on_error
        # The app's declared remote-access ports — the `ports:` list of its
        # .ironflock/port-template.yml (or any subset), each a dict with
        # ``port`` plus optional ``name``/``protocol``/``main``/
        # ``remote_port_environment``. Resolved to per-scope access URLs
        # (local / cloud) and written to the gateway row's ``url``
        # column at registration so boards can list/embed a gateway's web UIs
        # (iframe src) — consumers pick a scope explicitly. Empty (the default)
        # leaves the ``url`` column out. Use
        # ``Collector.load_ports_from_template()`` to read them from the template.
        self.ports = list(ports) if ports else []
        # App-provided extra gateway columns, merged into the registration row
        # (register_gateway), e.g. a cluster role the app declared in its
        # data-template. Core-owned columns (gateway_id, gateway_name, info,
        # url, deleted, tsp) always win over these.
        self.gateway_extra: dict = {}
        # The app's transforms (views in its data-template) to refresh after
        # the core writes, or applies a row of, a table they read:
        # {table: [transform, ...]}, each list in bottom-up order (a transform
        # before the ones that read it). Needs ironflock >= 1.11.0 for
        # refresh_transform; see request_refresh.
        self.refresh_transforms = refresh_transforms
        # Whether a row of connections, asset_instances or asset_datapoints
        # that concerns another gateway also refreshes the transforms over
        # its table. A board that lists every gateway's connections or
        # assets then follows a save for a gateway that is offline as soon
        # as any gateway of the app is online. Off by default: each online
        # gateway refreshes once per such row (coalesced, as every refresh).
        self.refresh_for_other_gateways = bool(refresh_for_other_gateways)
        # Default when the gateway_settings row has no store_data value. With
        # store_data False, configuration is still read live from the
        # platform but collected data is not written to it.
        self._default_store_data = store_data
        self.store_data = store_data
        self.ironflock = None
        # This gateway's row of gateway_settings in force ({} until the board
        # writes one).
        self.settings: dict = {}

        # The followed tables of the asset model, latest row per entity.
        # Connections, assets and types are kept for the whole project (the
        # subscriptions deliver them all, and a connection or an asset can
        # move to this gateway); datapoint rows only of the assets this
        # gateway serves.
        self.connections: dict[str, dict] = {}
        self.asset_instances: dict[str, dict] = {}
        self.asset_types: dict[str, dict] = {}
        self.asset_type_datapoints: dict[str, dict[str, dict]] = {}
        self.asset_datapoints: dict[str, dict[str, dict]] = {}
        # The resolved datapoint list in force per asset this gateway serves:
        # asset_id -> {datapoint_id: row as written to resolved_datapoints}.
        # Read from this gateway's own rows at startup, then kept by resolving.
        self.resolved: dict[str, dict[str, dict]] = {}
        # One collection task per running connection, and the connections
        # row each task was started with (a newer row restarts the task).
        self.connection_tasks: dict[str, asyncio.Task] = {}
        self._task_rows: dict[str, dict] = {}
        # The last asset_status row per asset (without tsp), and what the
        # resolver last said about the asset's list.
        self._status: dict[str, dict] = {}
        self._resolve_detail: dict[str, str] = {}
        # Discovery (adapter.discover_datapoints), per asset this gateway
        # runs: the list found last, the assets whose first discovery since
        # the start has finished, the text of the last failed discovery, what
        # the last discovery was started for (the connection row and the
        # address parameters), the running discovery tasks, the tasks waiting
        # to try again, and one lock per connection, so the discoveries of
        # one connection run one after the other. Discoveries an adapter asked
        # for (request_discovery) run in tasks of their own, and an asset
        # asked for again while its discovery already talks to the device is
        # discovered once more after it.
        self._discovered: dict[str, list] = {}
        self._discovery_done: set = set()
        self._discovery_errors: dict[str, str] = {}
        self._discovery_keys: dict[str, tuple] = {}
        self._discovery_tasks: dict[str, asyncio.Task] = {}
        self._discovery_waiting: set = set()
        self._discovery_locks: dict[str, asyncio.Lock] = {}
        self._discovery_requests: dict[str, asyncio.Task] = {}
        self._discovery_again: set = set()
        # (table, key) -> epoch seconds of the last write of a row the
        # gateway owns, for the keep-alive (REASSERT_AFTER).
        self._written_at: dict[tuple, float] = {}
        # Last value published per (asset_id, datapoint_id) for change
        # detection; only populated for change-detection datapoints.
        self._last_values: dict[tuple, object] = {}
        # Bookkeeping of the reads beyond the startup read: the connections
        # whose assets were read, the asset ids read by id, and the assets
        # whose asset_datapoints rows are kept (followed) and were read
        # (loaded).
        self._assets_read: set = set()
        self._looked_up: set = set()
        self._dp_followed: set = set()
        self._dp_loaded: set = set()
        # Connections reported down (one toast per outage), and assets that
        # went offline on their own (an exception as their value).
        self._connections_down: set = set()
        self._offline_by_asset: set = set()
        # Applying the configuration (see reconcile): one pass at a time;
        # a row applied meanwhile asks for another pass.
        self._reconcile_lock = asyncio.Lock()
        self._dirty = False
        self._ready = False
        self._reconciler = None
        self._reconcile_failed = False
        # The migration from the v3 tables (see migrate_old_assets): one pass
        # at a time; the task that tries again after a failed pass; whether
        # the failure was reported; the old assets whose skipping was
        # reported; and the old assets whose rows could not be written, which
        # the next pass takes last.
        self._migration_lock = asyncio.Lock()
        self._migration_retry = None
        self._migration_failure_reported = False
        self._migration_reported: set = set()
        self._migration_stuck: set = set()

        # Bounded FIFO of (table, payload) writes that could not be sent while
        # the cloud link was down; drained in order on reconnect.
        self._buffer = deque(maxlen=DEFAULT_BUFFER_SIZE)
        self._flush_lock = asyncio.Lock()
        self._draining = set()
        # Whether a background flush is scheduled but has not taken the
        # backlog yet (see _schedule_flush).
        self._flush_queued = False
        # Cloud-link outage bookkeeping, used to inform the operator once on
        # recovery (never during the outage, when reporting can't get through):
        # whether the last flush attempt failed, and how many buffered rows the
        # bounded buffer dropped (oldest-first) while the link was down.
        self._link_down = False
        self._dropped_rows = 0
        # (asset, table, repairs) -> monotonic time of its last report.
        self._repair_reported: dict[tuple, float] = {}
        # Overridable per instance (tests, apps with an unusually short
        # dropAfter); see REASSERT_AFTER.
        self.reassert_after = REASSERT_AFTER
        # (table, entity key) -> tsp (epoch seconds) of the last config row
        # applied, so an older or repeated row is not applied again.
        self._applied_tsp: dict[tuple, float] = {}
        # Transform refreshes (see request_refresh): per transform its
        # bookkeeping, per table whether a refresh of its list runs and
        # whether another was requested meanwhile, and the background tasks,
        # held until they end (the loop keeps tasks only weakly).
        self._transform_refresh: dict[str, _TransformRefresh] = {}
        self._table_refresh_running: set = set()
        self._table_refresh_pending: set = set()
        self._refreshing: set = set()
        self._refresh_unsupported_reported = False
        # Background loops started by run(), held until they end.
        self._background: set = set()

    @property
    def refresh_transforms(self):
        """{table: [transform, ...]}, see the constructor. Assigning normalizes
        it the same way, so a single name may be given as a string."""
        return self._refresh_transforms

    @refresh_transforms.setter
    def refresh_transforms(self, mapping):
        self._refresh_transforms = _transform_lists(mapping)

    def set_ironflock(self, ironflock):
        """Provide the IronFlock handle used for all table I/O. Must be called
        before ``run`` (which IronFlock invokes as its ``mainFunc``)."""
        self.ironflock = ironflock

    async def report_error(self, message, level="error", asset_name=None, user_message=None):
        """Surface an operational error to the operator. Best-effort (never raises).

        ``message`` is the technical text written to the error-logs ``msg`` column
        (the asset name is prefixed in, since the table has no asset column).
        ``user_message`` is the operator-facing line the board's toast shows — a
        friendly, self-contained sentence (already naming the asset); when None the
        toast falls back to the technical message. ``level`` follows the SDK
        convention (``error``/``warn``/``info``/``debug``); failures that stop data
        flowing use ``error`` (shown red by the toast).

        If an ``on_error`` hook was provided the implementation owns reporting: the
        hook is called with the resolved ``(message, level, user_message,
        asset_name)`` (awaited if it returns a coroutine). Otherwise the core writes
        to the platform error-logs table directly via the injected SDK handle."""
        text = f"{asset_name}: {message}" if asset_name else message
        if self.on_error is not None:
            try:
                result = self.on_error(
                    text, level=level, user_message=user_message, asset_name=asset_name
                )
                if asyncio.iscoroutine(result):
                    await result
            except Exception as e:
                print(f"on_error hook failed: {e}")
            return
        await emit_error(self.ironflock, text, level, user_message=user_message)

    async def report_exception(
        self, exc, *, level="error", asset_name=None, fallback_user_message=None
    ):
        """Report a caught exception through :meth:`report_error`.

        The technical text is ``str(exc)``. The toast's display line is the
        exception's ``user_message`` when it is a ``CollectorError`` (so adapters
        control the wording via the error they raise), otherwise
        ``fallback_user_message``. This is the single funnel the core's boundary
        handlers use, so typed adapter errors get meaningful toasts and any
        unexpected error still gets reported."""
        user_message = exc.user_message if isinstance(exc, CollectorError) else None
        await self.report_error(
            str(exc),
            level=level,
            asset_name=asset_name,
            user_message=user_message or fallback_user_message,
        )

    # ------------------------------------------------------------ config rows

    def _is_newer(self, table, key, row):
        """Whether ``row`` is newer, by its tsp, than the last row of this
        entity applied from ``table``; records it when it is.

        A row without a readable tsp is always applied (nothing to compare).
        The same row delivered twice, by the startup read and by the
        subscription, is applied once."""
        when = _epoch_seconds(row.get("tsp"))
        if when is None:
            return True
        last = self._applied_tsp.get((table, key))
        if last is not None and when <= last + SAME_ROW_WINDOW:
            return False
        self._applied_tsp[(table, key)] = when
        return True

    def _is_own(self, row):
        """Whether a row with a gateway_id (gateway_settings, connections, the
        rows the gateway wrote) names this gateway."""
        gateway_id = row.get("gateway_id")
        try:
            return gateway_id is not None and int(gateway_id) == self.device_key
        except (TypeError, ValueError):
            return False

    # ------------------------------------------------------- gateway settings

    def _apply_settings_row(self, row):
        value = row.get("store_data")
        self.store_data = self._default_store_data if value is None else bool(value)
        self._apply_buffer_size(row.get("buffer_size"))

    def _apply_buffer_size(self, value):
        try:
            size = int(value)
        except (TypeError, ValueError):
            size = DEFAULT_BUFFER_SIZE
        if size < 1:
            size = DEFAULT_BUFFER_SIZE
        if size != self._buffer.maxlen:
            # Resize, keeping the newest rows (deque drops the oldest overflow).
            self._buffer = deque(self._buffer, maxlen=size)

    def _take_settings_row(self, row):
        """Make ``row`` this gateway's settings if it is this gateway's row of
        ``gateway_settings`` and newer than the row in force. Returns whether
        it was taken."""
        if not self._is_own(row):
            return False
        if not self._is_newer("gateway_settings", self.device_key, row):
            return False
        self.settings = row
        self._apply_settings_row(row)
        self.request_refresh("gateway_settings")
        return True

    async def load_gateway_settings(self):
        """Follow ``gateway_settings``: subscribe, then read this gateway's
        current row.

        The board writes the row; a row the subscription already applied is
        newer than or the same as the one read here, and the read does not
        replace it. Without a row the defaults apply (``store_data`` from the
        constructor, ``DEFAULT_BUFFER_SIZE``). The adapter's
        ``apply_settings`` is called by ``run`` after this, and by the
        subscription on every later row."""
        await self.ironflock.subscribe_to_table(
            "gateway_settings", self._handle_settings_update()
        )
        rows = await self.ironflock.getHistory(
            "gateway_settings",
            {
                "limit": 1,
                "filterAnd": [
                    LATEST,
                    {"column": "gateway_id", "operator": "=", "value": self.device_key},
                ],
            },
        )
        if rows:
            self._take_settings_row(rows[-1])
        if not self.settings:
            self._apply_settings_row({})
        print(f"Gateway settings: {self.settings}")

    def _handle_settings_update(self):
        async def handler(*args, **kwargs):
            row = args[0] if args else {}
            if not self._take_settings_row(row):
                return
            print("Gateway settings updated:", row)
            await self._apply_adapter_settings(self.settings)

        return handler

    async def _apply_adapter_settings(self, row):
        try:
            await self.adapter.apply_settings(row)
        except Exception as e:
            print(f"apply_settings failed, using adapter defaults: {e}")
            await self.report_exception(
                e,
                level="warn",
                fallback_user_message="Gateway settings could not be applied; using defaults.",
            )

    # ---------------------------------------------------------------- gateway

    @staticmethod
    def load_ports_from_template(path=".ironflock/port-template.yml"):
        """Read the app's port template and return its ``ports:`` list, ready to
        pass as the ``ports`` argument.

        Optional convenience so an app need not re-implement the parse; the core
        keeps zero hard dependencies by importing PyYAML lazily here (only apps
        that call this helper need it). Returns ``[]`` when the file is absent
        (dev/demo) so callers can pass the result unconditionally, e.g.::

            Collector(..., ports=Collector.load_ports_from_template())
        """
        if not os.path.exists(path):
            print(f"port template not found at {path}; no remote-access URLs will be published")
            return []
        try:
            import yaml
        except ImportError:
            print(
                "load_ports_from_template needs PyYAML; install it or pass ports= "
                "explicitly. No remote-access URLs will be published."
            )
            return []
        with open(path) as f:
            doc = yaml.safe_load(f) or {}
        ports = doc.get("ports")
        return ports if isinstance(ports, list) else []

    def _resolve_remote_access_urls(self):
        """Resolve each declared port's access URLs for the gateway ``url`` column.

        Returns a dict **keyed by the port number** (as a string) mapping to
        ``{name, protocol, main, local?, cloud?}`` — one entry per configured
        port — so the frontend can look a port up directly (``url["55000"]``)
        instead of scanning a list.

        There is deliberately NO ambient/default URL field: a consumer must
        choose the access scope explicitly. The scopes are separate keys, each
        ``{... , url}`` with a directly usable URL (iframe ``src`` for
        http/https ports):

        - ``local: {ip, port, url}`` — the LAN endpoint other devices on the
          same network reach directly (no tunnel). Present when the platform
          provides ``DEVICE_LAN_IP`` and ``DEVICE_PORT_FOR_<port>`` (the host
          port from the agent's managed pool).
        - ``cloud: {url}`` — the tunnel URL, exactly as the ironflock SDK's
          ``getRemoteAccessUrlForPort`` returns it (see ``_tunnel_url``).
          Reachable once the port's tunnel is active.

        Best-effort: a port with no numeric ``port`` is skipped, and absent
        identity/env leaves the corresponding scope key out entirely (an entry
        can carry no scope at all, e.g. in local dev). If two specs declare
        the same port the last one wins.

        Breaking change in 2.7.0: the legacy top-level ``url`` field is gone —
        bindings like ``url.55000.url`` must become ``url.55000.cloud.url``
        (or ``.local.url``). The ``appliance`` scope that 2.7.0 added is gone
        again: it came from a copy of the SDK's tunnel rules, and the SDK
        exposes no appliance route.
        """
        urls = {}
        for spec in self.ports:
            try:
                port = int(spec["port"])
            except (KeyError, TypeError, ValueError):
                print(f"skipping remote-access port without a valid port: {spec!r}")
                continue
            protocol = str(spec.get("protocol") or "http").lower()
            remote_port_environment = spec.get("remote_port_environment")
            entry = {
                "name": spec.get("name") or str(port),
                "protocol": protocol,
                "main": bool(spec.get("main")),
            }
            lan_ip = os.environ.get("DEVICE_LAN_IP")
            mapped = os.environ.get(f"DEVICE_PORT_FOR_{port}")
            if lan_ip and mapped:
                try:
                    scheme = protocol if protocol in ("https", "tcp", "udp") else "http"
                    entry["local"] = {
                        "ip": lan_ip,
                        "port": int(mapped),
                        "url": f"{scheme}://{lan_ip}:{int(mapped)}",
                    }
                except ValueError:
                    print(f"ignoring non-numeric DEVICE_PORT_FOR_{port}={mapped!r}")
            cloud_url = self._tunnel_url(port, protocol, remote_port_environment)
            if cloud_url:
                entry["cloud"] = {"url": cloud_url}
            urls[str(port)] = entry
        return urls

    def _tunnel_url(self, port, protocol, remote_port_environment):
        """The tunnel URL of a declared port, from the SDK handle's
        ``getRemoteAccessUrlForPort``, or None.

        The SDK owns the platform's tunnel rules: the label, the ``secure-``
        prefix of https ports, the ``-dev`` suffix of a development run
        (``ENV`` other than PROD, SDK >= 1.11.1), the ``i{INSTANCE_KEY}-``
        route of an instance device, the tunnel domains and the remote ports
        the agent announces. The core used to copy those rules, and the copy
        fell behind: dev runs got the PROD install's URL. So it asks the SDK
        instead, the way every other IronFlock app does. A handle without the
        method (SDK < 1.5.3) or a failing call gives None and leaves the scope
        out.
        """
        get_url = getattr(self.ironflock, "getRemoteAccessUrlForPort", None)
        if get_url is None:
            return None
        try:
            return get_url(port, protocol, remote_port_environment) or None
        except Exception as e:
            print(f"remote-access URL for port {port} ({protocol}) unavailable: {e}")
            return None

    async def register_gateway(self):
        """Write this gateway's row of ``gateway_registry``: the gateway registers
        itself, keyed by ``gateway_id`` (its DEVICE_KEY).

        The row is ``{tsp, gateway_id, gateway_name, info, url, deleted:
        False}``, ``url`` None when the app declares no remote-access ports
        (recomputed from the live tunnel/identity on every start). App-provided
        ``gateway_extra`` columns are merged in first, so the core-owned
        columns win. ``deleted: False`` brings back a gateway a user deleted
        on the board, since it runs again. Nothing of an earlier row is
        echoed: the board writes only delete rows to this table, and the
        user's settings live in ``gateway_settings``."""
        payload = dict(self.gateway_extra)
        payload["gateway_id"] = self.device_key
        payload["gateway_name"] = self.device_name
        payload["info"] = {
            "app_started": _now(),
            "python": sys.version.split()[0],
            # The board tells a gateway that still runs v3 (no such key)
            # from one on the asset model by this version.
            "collector_core": _core_version(),
        }
        # A column the row leaves out keeps its value, so an app that no longer
        # declares ports clears the URLs of an earlier start.
        payload["url"] = self._resolve_remote_access_urls() if self.ports else None
        payload["deleted"] = False
        payload["tsp"] = _now()
        await self.ironflock.append_to_table("gateway_registry", payload)
        self.request_refresh("gateway_registry")

    # ------------------------------------------------------------------ reads

    async def _read(self, table, filters):
        """The current rows of ``table`` that match ``filters`` (the latest
        marker is added), at most READ_LIMIT; hitting the limit is printed,
        since the rows beyond it are not read."""
        rows = await self.ironflock.getHistory(
            table, {"limit": READ_LIMIT, "filterAnd": [LATEST, *filters]}
        )
        rows = list(rows or [])
        if len(rows) >= READ_LIMIT:
            print(f"read {len(rows)} rows of {table}, the most one read returns; the rest are not loaded")
        return rows

    async def _read_own(self, table):
        """The current rows of ``table`` that name this gateway."""
        return await self._read(
            table, [{"column": "gateway_id", "operator": "=", "value": self.device_key}]
        )

    async def _read_in(self, table, column, values):
        """The current rows of ``table`` whose ``column`` is one of
        ``values``, read IN_CHUNK values at a time."""
        values = sorted(values, key=str)
        rows = []
        for i in range(0, len(values), IN_CHUNK):
            rows += await self._read(
                table, [{"column": column, "operator": "IN", "value": values[i : i + IN_CHUNK]}]
            )
        return rows

    async def load_own_rows(self):
        """Read this gateway's latest rows of ``resolved_datapoints`` and
        ``asset_status``, so an unchanged list or state is not written again
        after a restart, and an asset deleted while the gateway was down gets
        its deleted rows. The gateway is the only writer of its rows, so the
        tables are read once and not followed."""
        for row in await self._read_own(RESOLVED):
            asset_id, datapoint_id = row.get("asset_id"), row.get("datapoint_id")
            if not asset_id or not datapoint_id or is_deleted(row):
                continue
            self.resolved.setdefault(asset_id, {})[datapoint_id] = _strip(row)
            self._mark_written(RESOLVED, (asset_id, datapoint_id), row.get("tsp"))
        for row in await self._read_own(STATUS):
            asset_id = row.get("asset_id")
            if not asset_id or is_deleted(row):
                continue
            self._status[asset_id] = _strip(row)
            self._mark_written(STATUS, asset_id, row.get("tsp"))
        print(f"Loaded {sum(map(len, self.resolved.values()))} resolved datapoint(s) "
              f"and {len(self._status)} asset status row(s) of this gateway")

    def _mark_written(self, table, key, tsp=None):
        """Record when a row the gateway owns was written, for the
        keep-alive: at ``tsp``, or now. A row read without a tsp counts as
        written now, so it is rewritten one ``reassert_after`` later."""
        when = time.time() if tsp is None else _epoch_seconds(tsp)
        if when is not None:
            self._written_at[(table, key)] = when

    # ----------------------------------------------------- following the model

    async def follow_asset_model(self):
        """Follow the board-written tables of the asset model: subscribe to
        all five first, then read the current rows of ``asset_types``,
        ``asset_type_datapoints`` and this gateway's ``connections``.

        The assets on this gateway's connections and the datapoint rows of
        those assets are read by :meth:`reconcile`, and again for every
        connection or asset that becomes this gateway's later; the
        subscriptions are active by then, so no row is lost in between."""
        for table in FOLLOWED_KEYS:
            await self.ironflock.subscribe_to_table(table, self._handle_row(table))
        for table in ("asset_types", "asset_type_datapoints"):
            for row in await self._read(table, []):
                self._apply_row(table, row)
        for row in await self._read_own("connections"):
            self._apply_row("connections", row)
        own = [cid for cid, row in self.connections.items() if self._is_own(row)]
        print(f"Loaded {len(own)} connection(s) and {len(self.asset_types)} asset type(s)")

    def _handle_row(self, table):
        async def handler(*args, **kwargs):
            row = args[0] if args else {}
            if self._apply_row(table, row):
                self._request_reconcile()
            if table == "connections" and self.board_assets is not None:
                await self.board_assets.on_row(row)

        return handler

    async def follow_board_assets(self):
        """Add the assets of the connections saved on the board that the
        core has read (board_assets.py), and from now on of every row of
        ``connections`` the subscription delivers. Nothing unless the
        adapter sets ``board_asset_namespace``. Called after the first
        reconcile pass, so the assets on this gateway's connections are
        known."""
        if self.board_assets is not None:
            await self.board_assets.start()

    def _connection_label(self, connection_id, connection=None):
        """A connection as users know it, for log lines and toasts: with
        ``label_connections_by_assets`` the names of its live assets (users
        rename the asset, the connection's own name stays behind), else its
        own name; its id without either."""
        connection_id = str(connection_id)
        if connection is None:
            connection = self.connections.get(connection_id)
        if getattr(self.adapter, "label_connections_by_assets", False):
            names = sorted(
                str(asset.get("name")).strip()
                for asset in list(self.asset_instances.values())
                if str(asset.get("connection_id")) == connection_id
                and not is_deleted(asset)
                and asset.get("name") is not None
                and str(asset.get("name")).strip()
            )
            if names:
                return ", ".join(names)
        return _label(connection, connection_id)

    def _connection_message(self, label, state):
        """The toast about a connection: 'The connection 'X' is …', or
        with ``label_connections_by_assets`` the asset's own words."""
        if getattr(self.adapter, "label_connections_by_assets", False):
            return f"'{label}' is {state}."
        return f"The connection '{label}' is {state}."

    def _user_text(self, with_connections, by_assets):
        """One of two wordings of a text users read: ``with_connections``
        for an app whose users know connections, ``by_assets`` (a format
        string with ``{noun}``, ``{nouns}`` and ``{a}``, the article) for
        one whose users know only its assets
        (``label_connections_by_assets``), where no text of the core speaks
        of a connection."""
        if not getattr(self.adapter, "label_connections_by_assets", False):
            return with_connections
        noun = str(getattr(self.adapter, "asset_noun", None) or "asset")
        article = "an" if noun[:1].lower() in "aeiou" else "a"
        return by_assets.format(noun=noun, nouns=noun + "s", a=article)

    def _on_own_connection(self, asset):
        connection = self.connections.get((asset or {}).get("connection_id"))
        return connection is not None and self._is_own(connection)

    def _apply_row(self, table, row):
        """Take one row of a followed table if it is newer, by its tsp, than
        the row in force for its entity. Rows without their key are skipped.
        ``asset_datapoints`` rows are kept only for the assets this gateway
        serves (the others are read when an asset becomes this gateway's).

        Requests a refresh of the transforms over ``table`` when the row
        concerns this gateway, or, with ``refresh_for_other_gateways``, when
        it is a newer row of any gateway (a row of ``asset_datapoints`` of an
        asset this gateway does not serve is not kept, and refreshes all the
        same). Returns whether it concerns this gateway, so the caller
        applies the configuration again."""
        if not isinstance(row, dict):
            return False
        key = tuple(row.get(column) for column in FOLLOWED_KEYS[table])
        if any(value in (None, "") for value in key):
            return False
        key = key[0] if len(key) == 1 else key
        if table == "asset_datapoints" and key[0] not in self._dp_followed:
            if self.refresh_for_other_gateways:
                self.request_refresh(table)
            return False
        if not self._is_newer(table, key, row):
            return False
        if table == "connections":
            previous = self.connections.get(key)
            if previous is not None and _only_renamed(previous, row):
                # A rename is no reason to open the device again: the row
                # object the session and the discoveries were started with
                # stays in force and takes the new row's values, so neither
                # the task (_sync_tasks) nor a discovery (_sync_discovery)
                # sees a changed connection.
                previous.update(row)
                row = previous
            self.connections[key] = row
            concerns = self._is_own(row) or (previous is not None and self._is_own(previous))
        elif table == "asset_instances":
            previous = self.asset_instances.get(key)
            self.asset_instances[key] = row
            concerns = self._on_own_connection(row) or self._on_own_connection(previous)
        elif table == "asset_types":
            self.asset_types[key] = row
            concerns = True
        elif table == "asset_type_datapoints":
            self.asset_type_datapoints.setdefault(key[0], {})[key[1]] = row
            concerns = True
        else:
            self.asset_datapoints.setdefault(key[0], {})[key[1]] = row
            concerns = True
        if concerns or self.refresh_for_other_gateways:
            self.request_refresh(table)
        return concerns

    # ------------------------------------------------- migration from v3

    def _adapter_migrates(self):
        """Whether the adapter overrides ``migrate_asset``. An app whose
        adapter does not has nothing to migrate, and the old tables are
        never read."""
        method = getattr(self.adapter, "migrate_asset", None)
        return (
            method is not None
            and getattr(method, "__func__", method) is not ProtocolAdapter.migrate_asset
        )

    async def _read_complete(self, table, column, values, filters=()):
        """Like :meth:`_read_in`, but never short: a read that returns
        READ_LIMIT rows may have left rows out, so its values are read again
        in two halves. The migration decides by these reads what it writes,
        and a row it does not see would be written over. Raises when the
        rows of a single value do not fit into one read."""
        values = sorted(values, key=str)
        chunks = [values[i : i + IN_CHUNK] for i in range(0, len(values), IN_CHUNK)]
        rows = []
        while chunks:
            chunk = chunks.pop()
            found = await self._read(
                table, [*filters, {"column": column, "operator": "IN", "value": chunk}]
            )
            if len(found) < READ_LIMIT:
                rows += found
            elif len(chunk) > 1:
                half = len(chunk) // 2
                chunks += [chunk[:half], chunk[half:]]
            else:
                raise RuntimeError(
                    f"{table} holds more rows of {chunk[0]!r} than one read returns ({READ_LIMIT})"
                )
        return rows

    async def _read_old_switches(self, table, names):
        """This gateway's latest rows of the old switch table. One read by
        ``gateway_id``, as v3 read them; when that read is full, the rows are
        read again by asset name, so no switch is left out."""
        rows = await self._read_own(table)
        if len(rows) < READ_LIMIT:
            return rows
        own = {"column": "gateway_id", "operator": "=", "value": self.device_key}
        return await self._read_complete(table, "asset_name", names, [own])

    async def migrate_old_assets(self):
        """Carry this gateway's rows of the v3 tables over to the asset
        model: one pass, which writes only the rows that are missing.

        For every live old asset of this gateway (the latest rows of
        ``assets`` with its ``gateway_id``, not deleted) the adapter's
        ``migrate_asset`` says what the app's connection columns and the
        datapoints are, and the core writes a ``connections`` row, an
        ``asset_instances`` row and the asset's rows in ``asset_datapoints``
        with ids derived from the old key (``collector_core.migration``),
        the old switch rows merged on, ``configured_by: "migration"``. The
        old tables are never written.

        A row is written only when its table has no row with that key yet,
        deleted ones included. So a second pass writes nothing, an
        interrupted pass is completed by the next one, a row a user edited
        afterwards is never written over, and what a user deleted does not
        come back; nothing is written for an asset whose migrated row is
        deleted. There is no "migration done" marker.

        Per old asset the datapoint rows are written first, then the asset,
        then the connection: this gateway serves an asset through its
        connection, so it never collects a half-written one. The rows are
        configuration, not collected data: they are written directly, also
        with ``store_data`` false, and applied to the rows in force at once,
        so the next reconcile pass serves them without waiting for the
        subscription.

        ``run`` calls it at every start before the first reconcile pass. It
        does nothing, and reads nothing, when the adapter does not override
        ``migrate_asset``. Returns the names of the old assets it wrote rows
        for. Raises when a read or a write fails; every read is done before
        the first write. An asset whose ``migrate_asset`` raises is skipped
        and reported, and the others go on.
        """
        if not self._adapter_migrates():
            return []
        async with self._migration_lock:
            return await self._migrate_pass()

    async def _migrate_pass(self):
        app, key = self.app_name, self.device_key
        old = migration.live_old_assets(await self._read_own(migration.OLD_ASSETS), key)
        ids = {}
        for name in old:
            try:
                ids[name] = (
                    migration.migrated_connection_id(app, key, name),
                    migration.migrated_asset_id(app, key, name),
                )
            except Exception as e:
                await self._migration_skipped(name, e)
        if not ids:
            return []
        table = self.adapter.migration_switch_table
        switches = {}
        if table:
            switches = migration.old_switches(await self._read_old_switches(table, list(ids)), key)
        connections = {
            row.get("connection_id")
            for row in await self._read_in(
                "connections", "connection_id", [connection_id for connection_id, _ in ids.values()]
            )
        }
        assets = {
            row.get("asset_id"): row
            for row in await self._read_in(
                "asset_instances", "asset_id", [asset_id for _, asset_id in ids.values()]
            )
        }
        open_ids = [
            asset_id for _, asset_id in ids.values() if not is_deleted(assets.get(asset_id) or {})
        ]
        in_place = {
            (row.get("asset_id"), str(row.get("datapoint_id")))
            for row in await self._read_complete("asset_datapoints", "asset_id", open_ids)
        }

        discovers = self._adapter_discovers()
        carried = []
        try:
            # An asset whose rows could not be written last time comes last,
            # so a row the platform refuses holds up no other asset.
            for name in sorted(ids, key=lambda n: (n in self._migration_stuck, n)):
                connection_id, asset_id = ids[name]
                existing = assets.get(asset_id)
                if existing is not None and is_deleted(existing):
                    continue  # deleted after the migration: it stays deleted
                try:
                    mapping = self.adapter.migrate_asset(dict(old[name]))
                    if inspect.isawaitable(mapping):
                        mapping = await mapping
                    if mapping is None:
                        continue
                    plan = migration.migrated_rows(
                        app, key, old[name], mapping, switches.get(name), discovers
                    )
                except asyncio.CancelledError:
                    raise
                except Exception as e:
                    await self._migration_skipped(name, e, done=connection_id in connections)
                    continue
                datapoints = [
                    row for row in plan.datapoints if (asset_id, row["datapoint_id"]) not in in_place
                ]
                asset = plan.asset if existing is None else None
                connection = plan.connection if connection_id not in connections else None
                if not (datapoints or asset or connection):
                    continue
                self._migration_stuck.add(name)
                stamp = _now()
                datapoints = await self._write_config("asset_datapoints", datapoints, stamp)
                assets_written = await self._write_config("asset_instances", [asset], stamp)
                connections_written = await self._write_config("connections", [connection], stamp)
                self._migration_stuck.discard(name)
                self._apply_migrated(connections_written, assets_written, datapoints)
                carried.append(name)
                await self._migration_notes(name, plan)
        finally:
            if carried:
                self._request_reconcile()
                await self._report_carried_over(carried)
        return carried

    async def _write_config(self, table, rows, stamp):
        """Write rows of a table users write (``None`` entries are left
        out), stamped ``stamp``, and return them as written. Not through the
        outbound buffer: these rows are configuration, written also with
        ``store_data`` false, and a failed write raises."""
        written = []
        for row in rows:
            if row is None:
                continue
            row, problems = storable({**row, "tsp": stamp})
            if problems:
                await self._report_repair(table, row, problems)
            written.append(row)
        for i in range(0, len(written), BULK_CHUNK_MAX):
            await self.ironflock.append_rows_to_table(table, written[i : i + BULK_CHUNK_MAX])
        if written:
            self.request_refresh(table)
        return written

    def _apply_migrated(self, connections, assets, datapoints):
        """Put the rows the migration wrote into the rows in force, like
        rows the subscriptions deliver (which deliver them again; the same
        row is applied once). The datapoint rows are kept when the asset is
        on a connection of this gateway."""
        for row in connections:
            self._apply_row("connections", row)
        for row in assets:
            self._apply_row("asset_instances", row)
        for row in datapoints:
            asset = self.asset_instances.get(row["asset_id"])
            if asset is not None and not is_deleted(asset) and self._on_own_connection(asset):
                self._dp_followed.add(row["asset_id"])
            self._apply_row("asset_datapoints", row)

    async def _migration_skipped(self, name, exc, done=False):
        """An old asset could not be carried over (its ``migrate_asset``
        raised, what it returned has the wrong shape, no id can be made of
        its name): printed, and reported once per start with the asset's
        name. Not reported for an asset that was carried over before
        (``done``: its connection row is in place)."""
        error = str(exc) or type(exc).__name__
        print(f"migration: '{name}' was not carried over: {error}")
        if done or name in self._migration_reported:
            return
        self._migration_reported.add(name)
        await self.report_error(
            f"not carried over to the asset model: {error}",
            level="warn",
            asset_name=name,
            user_message=(
                f"'{name}' could not be carried over to the asset model. "
                "The gateway tries again at its next start."
            ),
        )

    async def _migration_notes(self, name, plan):
        """What became of an old asset whose rows were just written: keys of
        the hook's datapoints that are no datapoint columns are printed;
        what the hook left out of the old row (its ``left_out``) and the
        datapoints the core left out are reported."""
        if plan.ignored:
            print(f"migration: '{name}': ignored the datapoint keys {', '.join(plan.ignored)}")
        if not plan.left_out:
            return
        text = "; ".join(plan.left_out)
        print(f"migration: '{name}': {text}")
        await self.report_error(
            f"carried over to the asset model, but: {text}",
            level="warn",
            asset_name=name,
            user_message=f"'{name}' was carried over to the asset model, but not all of its datapoints.",
        )

    async def _report_carried_over(self, names):
        count = len(names)
        print(f"migration: carried over {count} connection(s) to the asset model: {', '.join(names)}")
        await self.report_error(
            f"carried over {count} connection(s) from the old tables to the asset model: "
            f"{', '.join(names)}",
            level="info",
            user_message=(
                self._user_text(
                    "1 connection was carried over to the asset model.",
                    "1 {noun} was carried over to the asset model.",
                )
                if count == 1
                else self._user_text(
                    f"{count} connections were carried over to the asset model.",
                    f"{count} {{nouns}} were carried over to the asset model.",
                )
            ),
        )

    async def _migrate_at_start(self):
        """Run the migration before the first reconcile pass. A pass that
        fails (the old rows cannot be read, the new rows cannot be written)
        does not stop the start: the gateway collects what the new tables
        hold and tries the migration again in the background."""
        if not self._adapter_migrates():
            return
        try:
            await self.migrate_old_assets()
        except asyncio.CancelledError:
            raise
        except Exception as e:
            await self._migration_failed(e, MIGRATION_RETRY)
            self._migration_retry = asyncio.ensure_future(self._migration_retry_loop())
            self._background.add(self._migration_retry)
            self._migration_retry.add_done_callback(self._background.discard)

    def _migration_pending(self):
        """Whether a failed migration pass is waiting to be tried again."""
        return self._migration_retry is not None and not self._migration_retry.done()

    async def _migration_retry_loop(self):
        delay = MIGRATION_RETRY
        while True:
            await asyncio.sleep(delay)
            try:
                await self.migrate_old_assets()
            except asyncio.CancelledError:
                raise
            except Exception as e:
                delay = min(delay * 2, MIGRATION_RETRY_MAX)
                await self._migration_failed(e, delay)
            else:
                print("migration from the old tables completed")
                return

    async def _migration_failed(self, exc, delay):
        """A migration pass failed: printed every time, reported once."""
        print(f"migration from the old tables failed, trying again in {delay}s: {exc}")
        if self._migration_failure_reported:
            return
        self._migration_failure_reported = True
        await self.report_exception(
            exc,
            level="warn",
            fallback_user_message=self._user_text(
                "The gateway could not carry over its connections from the previous "
                "version yet; it keeps trying.",
                "The gateway could not carry over its {nouns} from the previous "
                "version yet; it keeps trying.",
            ),
        )

    # --------------------------------------------------- applying the model

    def _request_reconcile(self):
        """Apply the configuration again, in the background. Requests made
        while a pass runs make one more pass."""
        self._dirty = True
        if not self._ready:
            return
        if self._reconciler is None or self._reconciler.done():
            self._reconciler = asyncio.ensure_future(self._reconcile_loop())

    async def _reconcile_loop(self):
        while self._dirty:
            try:
                await self.reconcile()
            except asyncio.CancelledError:
                raise
            except Exception as e:
                print(f"applying the configuration failed, retrying in {RECONCILE_RETRY}s: {e}")
                traceback.print_exc()
                if not self._reconcile_failed:
                    self._reconcile_failed = True
                    await self.report_exception(
                        e,
                        level="warn",
                        fallback_user_message=(
                            "The gateway could not apply the latest configuration; it keeps trying."
                        ),
                    )
                self._dirty = True
                await asyncio.sleep(RECONCILE_RETRY)
            else:
                self._reconcile_failed = False

    def _served_ids(self):
        """The assets this gateway holds a list or a state for."""
        return set(self.resolved) | set(self._status)

    def _owned_ids(self):
        """The assets on this gateway's connections (deleted connections
        included), from the rows in force."""
        return {
            asset_id
            for asset_id, asset in self.asset_instances.items()
            if not is_deleted(asset) and self._on_own_connection(asset)
        }

    def _owns(self, asset_id):
        """Whether the asset is on one of this gateway's connections and its
        datapoint rows were read, by the rows in force at this moment."""
        asset = self.asset_instances.get(asset_id)
        return (
            asset is not None
            and asset_id in self._dp_loaded
            and not is_deleted(asset)
            and self._on_own_connection(asset)
        )

    async def reconcile(self):
        """Apply the rows in force: one pass, idempotent.

        1. Read what this gateway does not know yet: the assets of a
           connection that became its own, the asset rows behind the rows it
           wrote, and the ``asset_datapoints`` rows of an asset it now serves.
        2. Release the assets it no longer serves: a deleted asset, or one
           without a connection, gets ``deleted: true`` on its resolved rows
           and a final status row; an asset that moved to another gateway's
           connection is dropped without a write (that gateway takes over).
        3. Resolve every served asset and write the resolved rows that
           changed (``deleted: true`` for a datapoint that left the list).
        4. Write the asset states that follow from the rows: offline when the
           connection was deleted, paused when the connection or the asset is
           paused, and the row again when the name, the connection or the
           resolver's message changed.
        5. Start, restart (newer connection row) or stop the collection task
           of each connection.
        6. Start the discovery of each asset that began to run, or whose
           connection row or address parameters changed (see
           :meth:`_sync_discovery`). Discovery runs outside this pass and
           asks for another one when it ends.
        """
        async with self._reconcile_lock:
            self._dirty = False
            await self._load_missing_rows()
            own = {cid: row for cid, row in list(self.connections.items()) if self._is_own(row)}
            owned = {
                asset_id: self.asset_instances[asset_id]
                for asset_id in sorted(self._owned_ids() & self._dp_loaded, key=str)
            }
            for asset_id in sorted(self._served_ids() - set(owned), key=str):
                await self._release_asset(asset_id, own)
            for asset_id, asset in owned.items():
                await self._resolve_asset(asset_id, asset)
            for asset_id, asset in owned.items():
                await self._sync_status(asset_id, asset, own[asset["connection_id"]])
            self._sync_tasks(own, owned)
            self._sync_discovery(owned)

    async def _load_missing_rows(self):
        """Step 1 of :meth:`reconcile`, repeated until nothing is missing
        (rows read here can make more connections and assets this
        gateway's)."""
        while True:
            own_ids = {cid for cid, row in self.connections.items() if self._is_own(row)}
            self._assets_read &= own_ids
            new_connections = own_ids - self._assets_read
            unknown = {
                asset_id for asset_id in self._served_ids() if asset_id not in self.asset_instances
            } - self._looked_up
            owned = self._owned_ids()
            for asset_id in self._dp_followed - owned:
                self._unfollow_datapoints(asset_id)
            new_assets = owned - self._dp_loaded
            if not (new_connections or unknown or new_assets):
                return
            if new_connections:
                for row in await self._read_in("asset_instances", "connection_id", new_connections):
                    self._apply_row("asset_instances", row)
                self._assets_read |= new_connections
            if unknown:
                for row in await self._read_in("asset_instances", "asset_id", unknown):
                    self._apply_row("asset_instances", row)
                self._looked_up |= unknown
            if new_assets:
                # Followed before the read, so a row delivered meanwhile is kept.
                self._dp_followed |= new_assets
                for row in await self._read_in("asset_datapoints", "asset_id", new_assets):
                    self._apply_row("asset_datapoints", row)
                self._dp_loaded |= new_assets

    def _unfollow_datapoints(self, asset_id):
        """Stop keeping an asset's ``asset_datapoints`` rows; they are read
        again if the asset comes back."""
        self._dp_followed.discard(asset_id)
        self._dp_loaded.discard(asset_id)
        for datapoint_id in self.asset_datapoints.pop(asset_id, {}):
            self._applied_tsp.pop(("asset_datapoints", (asset_id, datapoint_id)), None)

    async def _release_asset(self, asset_id, own):
        asset = self.asset_instances.get(asset_id)
        connection_id = (asset or {}).get("connection_id")
        if asset is not None and is_deleted(asset) and (not connection_id or connection_id in own):
            await self._retire(
                asset_id, self._user_text("The asset was deleted.", "The {noun} was deleted.")
            )
        elif asset is not None and not is_deleted(asset) and not connection_id:
            await self._retire(
                asset_id,
                self._user_text(
                    "The asset has no connection.", "The {noun} has no address settings."
                ),
            )
        elif asset is not None and connection_id in own:
            return  # its datapoint rows are still being read
        else:
            print(f"asset {asset_id} is not on a connection of this gateway any more")
            self._forget(asset_id)

    async def _retire(self, asset_id, detail):
        """Write ``deleted: true`` on every resolved row of the asset and a
        final status row, then forget it."""
        stamp = _now()
        for row in list(self.resolved.get(asset_id, {}).values()):
            await self._send(RESOLVED, {**row, "deleted": True, "tsp": stamp})
        last = self._status.get(asset_id)
        if last is not None:
            asset = self.asset_instances.get(asset_id) or {}
            await self._send(
                STATUS,
                {
                    **last,
                    "asset_name": asset.get("name", last.get("asset_name")),
                    "status": "offline",
                    "detail": detail,
                    "deleted": True,
                    "tsp": stamp,
                },
            )
        print(f"asset {asset_id} released: {detail}")
        self._forget(asset_id)

    def _forget(self, asset_id):
        """Drop everything this gateway holds about an asset, without a
        write."""
        self.resolved.pop(asset_id, None)
        self._status.pop(asset_id, None)
        self._resolve_detail.pop(asset_id, None)
        self._offline_by_asset.discard(asset_id)
        self._stop_discovery(asset_id)
        self._discovered.pop(asset_id, None)
        self._discovery_done.discard(asset_id)
        self._discovery_errors.pop(asset_id, None)
        for key in list(self._written_at):
            table, entity = key
            if entity == asset_id or (table == RESOLVED and entity[0] == asset_id):
                del self._written_at[key]
        for key in [key for key in self._last_values if key[0] == asset_id]:
            del self._last_values[key]
        self._unfollow_datapoints(asset_id)

    # ------------------------------------------------------------- resolving

    async def _resolve_asset(self, asset_id, asset):
        """Resolve one asset's list and write the rows that changed.

        When the resolver cannot build the list, the last list stays in use
        and its message goes to ``asset_status.resolve_detail``, followed by
        the error of a failed discovery. A datapoint whose row changed starts
        a new change-detection baseline."""
        try:
            result = resolver.resolve(
                asset,
                self.asset_datapoints.get(asset_id, {}),
                types=self.asset_types,
                type_datapoints=self.asset_type_datapoints,
                discovered=self._discovered_for(asset_id),
            )
        except Exception as e:
            traceback.print_exc()
            result = resolver.Resolution(None, f"The datapoint list could not be built: {e}")
        details = (str(result.detail or ""), self._discovery_errors.get(asset_id, ""))
        self._resolve_detail[asset_id] = " ".join(text for text in details if text)
        current = self.resolved.setdefault(asset_id, {})
        if result.datapoints is None:
            return
        listed = {}
        changed = []
        for datapoint_id, row in result.datapoints.items():
            full = {
                **row,
                "asset_id": asset_id,
                "datapoint_id": datapoint_id,
                "gateway_id": self.device_key,
                "connection_id": asset.get("connection_id"),
                "deleted": False,
            }
            # Repaired before the comparison, so a repaired row matches its
            # stored copy next time instead of being written on every pass.
            full, problems = storable(full)
            if problems:
                await self._report_repair(RESOLVED, full, problems)
            previous = current.get(datapoint_id)
            if _same_row(previous, full):
                listed[datapoint_id] = previous
            else:
                listed[datapoint_id] = full
                changed.append(full)
        gone = [row for datapoint_id, row in current.items() if datapoint_id not in listed]
        # The new list is in force before the writes, which may yield.
        self.resolved[asset_id] = listed
        if not (changed or gone):
            return
        stamp = _now()
        for row in changed:
            self._last_values.pop((asset_id, row["datapoint_id"]), None)
            self._mark_written(RESOLVED, (asset_id, row["datapoint_id"]))
            await self._send(RESOLVED, {**row, "tsp": stamp})
        for row in gone:
            self._last_values.pop((asset_id, row["datapoint_id"]), None)
            self._written_at.pop((RESOLVED, (asset_id, row["datapoint_id"])), None)
            await self._send(RESOLVED, {**row, "deleted": True, "tsp": stamp})
        print(f"asset {asset_id}: {len(changed)} resolved datapoint(s) written, {len(gone)} removed")

    # ------------------------------------------------------------- discovery

    def _adapter_discovers(self):
        """Whether the adapter overrides ``discover_datapoints``. An adapter
        that does not is never asked, and costs nothing."""
        method = getattr(self.adapter, "discover_datapoints", None)
        return getattr(method, "__func__", method) is not ProtocolAdapter.discover_datapoints

    def _discovered_for(self, asset_id):
        """The discovered list the resolver gets for an asset: None when the
        adapter does not discover; the list found last once the first
        discovery since the start has finished; until then the asset's own
        resolved rows with ``source: "discovered"``, so a restart writes
        nothing for them."""
        if not self._adapter_discovers():
            return None
        if asset_id in self._discovery_done:
            return self._discovered.get(asset_id, [])
        return resolver.restore_discovered((self.resolved.get(asset_id) or {}).values())

    def _discovers_demo(self):
        """Whether the adapter discovers connections in demo mode too
        (``ProtocolAdapter.discovers_demo_connections``)."""
        return getattr(self.adapter, "discovers_demo_connections", False) is True

    def _discovery_target(self, asset_id):
        """``(connection, asset)`` rows for discovering an asset now, or None
        when it is not running on a connection of this gateway, either is
        paused, or the connection is in demo mode (there is no device) and
        the adapter does not discover demo connections."""
        if not self._owns(asset_id):
            return None
        asset = self.asset_instances[asset_id]
        connection = self.connections[asset["connection_id"]]
        if (
            is_deleted(connection)
            or not _enabled(connection)
            or (connection.get("demo_mode") and not self._discovers_demo())
            or not _enabled(asset)
        ):
            return None
        return connection, asset

    def _sync_discovery(self, owned):
        """Step 6 of :meth:`reconcile`. An asset is discovered when it starts
        to run on a connection, and again when its connection row changes
        (which restarts the session) or its address parameters change.
        Leaving the running assets (paused, demo mode, moved, deleted) stops
        a discovery in progress; the list found last stays in use."""
        if not self._adapter_discovers():
            return
        wanted = {}
        for asset_id, asset in owned.items():
            target = self._discovery_target(asset_id)
            if target is not None:
                try:
                    params = resolver.address_params(asset)
                except resolver.AddressParamsError:
                    params = {}
                wanted[asset_id] = (target[0], params)
        for asset_id in set(self._discovery_keys) | set(self._discovery_requests):
            if asset_id not in wanted:
                self._stop_discovery(asset_id)
        for asset_id, key in wanted.items():
            last = self._discovery_keys.get(asset_id)
            if last is None or last[0] is not key[0] or _norm(last[1]) != _norm(key[1]):
                self._discovery_keys[asset_id] = key
                self._start_discovery(asset_id)

    def _start_discovery(self, asset_id):
        """Discover the asset in the background, replacing a discovery of it
        that is still running or waiting. Returns the task."""
        previous = self._discovery_tasks.pop(asset_id, None)
        if previous is not None:
            previous.cancel()
        task = asyncio.ensure_future(self._discover(asset_id))
        self._discovery_tasks[asset_id] = task

        def done(finished, asset_id=asset_id):
            if self._discovery_tasks.get(asset_id) is finished:
                del self._discovery_tasks[asset_id]

        task.add_done_callback(done)
        return task

    def _stop_discovery(self, asset_id):
        self._discovery_keys.pop(asset_id, None)
        self._discovery_again.discard(asset_id)
        for tasks in (self._discovery_tasks, self._discovery_requests):
            task = tasks.pop(asset_id, None)
            if task is not None:
                task.cancel()

    def _has_task(self, connection_id):
        task = self.connection_tasks.get(connection_id)
        return task is not None and not task.done()

    async def _discover(self, asset_id, on_start=None):
        """Ask the adapter for the asset's datapoints and keep what it found,
        then apply the configuration again. ``on_start`` is called right
        before the adapter is asked (under the connection's lock).

        A discovery that raises keeps the list found before; its text goes
        to ``resolve_detail`` and it is tried again when the connection's
        session next starts. While the connection has no task (none of its
        assets has a datapoint yet), the discovery tries again after one
        collect interval by itself."""
        while True:
            target = self._discovery_target(asset_id)
            if target is None:
                return
            connection_id = target[0].get("connection_id")
            lock = self._discovery_locks.setdefault(connection_id, asyncio.Lock())
            async with lock:
                target = self._discovery_target(asset_id)
                if target is None:
                    return
                connection, asset = target
                if on_start is not None:
                    on_start()
                try:
                    found = await self.adapter.discover_datapoints(connection, asset)
                    if found is None:
                        found = []
                    if not isinstance(found, (list, tuple)):
                        raise TypeError(
                            f"discover_datapoints returned {type(found).__name__}, not a list"
                        )
                except asyncio.CancelledError:
                    raise
                except Exception as e:
                    error = str(e) or type(e).__name__
                    print(f"asset {asset_id}: discovery failed: {error}")
                    self._discovery_errors[asset_id] = f"Discovery failed: {error}"
                else:
                    error = None
                    self._discovered[asset_id] = list(found)
                    self._discovery_done.add(asset_id)
                    self._discovery_errors.pop(asset_id, None)
                    print(f"asset {asset_id}: discovery found {len(found)} datapoint(s)")
            self._request_reconcile()
            if error is None or self._has_task(connection_id):
                return
            self._discovery_waiting.add(asset_id)
            try:
                await asyncio.sleep(_collect_interval(connection))
            finally:
                self._discovery_waiting.discard(asset_id)

    def _retry_failed_discoveries(self, connection_id):
        """A session of the connection starts: discover again every running
        asset of it whose last discovery failed."""
        if not self._adapter_discovers():
            return
        for asset_id, _ in self._running_assets(connection_id):
            if asset_id in self._discovery_errors and (
                asset_id not in self._discovery_tasks or asset_id in self._discovery_waiting
            ):
                self._start_discovery(asset_id)

    async def _rediscover(self, connection_id):
        """A session raised DatapointsChanged: discover every running asset
        of the connection again and wait (up to DISCOVERY_WAIT) for the
        discoveries and the pass that applies them, so the new session gets
        the new lists."""
        if not self._adapter_discovers():
            return
        tasks = [
            self._start_discovery(asset_id)
            for asset_id, _ in self._running_assets(connection_id)
            if self._discovery_target(asset_id) is not None
        ]
        if not tasks:
            return
        await asyncio.wait(tasks, timeout=DISCOVERY_WAIT)
        reconciler = self._reconciler
        if reconciler is not None and not reconciler.done():
            await asyncio.wait({reconciler}, timeout=DISCOVERY_WAIT)

    def request_discovery(self, asset_id):
        """Discover one running asset again while its session stays open.

        For an adapter whose session finds datapoints the list does not hold
        yet (a new topic, a new field): instead of ending the session with
        DatapointsChanged, it asks for this and keeps collecting. The
        discovery runs in the background like any other: under the
        connection's lock, its result kept as the asset's discovered list and
        applied by a pass of :meth:`reconcile`, so the resolved list - and
        with it what the session's assets provider returns from its next
        call on - holds what was found. A discovery that fails keeps the list
        found before and says why in ``resolve_detail``; ask again to retry.

        Returns at once, True when a discovery of the asset is started or
        already asked for, False when there is nothing to discover: the
        adapter does not discover, or the asset is unknown, deleted, not on a
        connection of this gateway, paused, on a paused or deleted
        connection, or in demo mode (unless the adapter discovers demo
        connections). Requests coalesce: asked again before the adapter is
        asked, the asset is discovered once; asked again while the adapter
        is being asked, once more after that. Pausing, moving or deleting the
        asset stops it. Call it from the event loop. Never raises.
        """
        try:
            if not self._adapter_discovers() or self._discovery_target(asset_id) is None:
                return False
            running = self._discovery_requests.get(asset_id)
            if running is not None and not running.done():
                self._discovery_again.add(asset_id)
                return True
            self._discovery_again.discard(asset_id)
            task = asyncio.ensure_future(self._requested_discovery(asset_id))
            self._discovery_requests[asset_id] = task

            def done(finished, asset_id=asset_id):
                if self._discovery_requests.get(asset_id) is finished:
                    del self._discovery_requests[asset_id]
                    self._discovery_again.discard(asset_id)

            task.add_done_callback(done)
            return True
        except Exception as e:
            print(f"asset {asset_id}: the discovery asked for could not start: {e}")
            return False

    async def _requested_discovery(self, asset_id):
        """The task of :meth:`request_discovery`: discover the asset, and
        once more for every round of requests that came while the adapter
        was being asked."""

        def started():
            # Requests up to here are answered by this discovery.
            self._discovery_again.discard(asset_id)

        while True:
            try:
                await self._discover(asset_id, on_start=started)
            except asyncio.CancelledError:
                raise
            except Exception as e:  # pragma: no cover - _discover catches the adapter's errors
                print(f"asset {asset_id}: the discovery asked for failed: {e}")
                return
            if asset_id not in self._discovery_again:
                return

    # ------------------------------------------------------------------ status

    async def _sync_status(self, asset_id, asset, connection):
        if is_deleted(connection):
            await self._set_status(
                asset_id,
                "offline",
                self._user_text(
                    "The connection was deleted.",
                    "The address settings of this {noun} were deleted. "
                    "Delete the {noun} and add it again.",
                ),
            )
        elif not _enabled(connection) or not _enabled(asset):
            await self._set_status(asset_id, "paused")
        else:
            await self._set_status(asset_id)

    async def _set_status(self, asset_id, status=None, detail=""):
        """Write the asset's ``asset_status`` row when its status changes, or
        when its name, its connection or the resolver's message changed
        (then with the status and detail in force). ``status`` None keeps the
        status in force. Returns True when the status changed, so a caller
        reports a transition once.

        Writes nothing for an asset this gateway does not serve at this
        moment, so a reading that ends after the asset moved away writes no
        state for it."""
        if not self._owns(asset_id):
            return False
        asset = self.asset_instances[asset_id]
        last = self._status.get(asset_id)
        resolve_detail = self._resolve_detail.get(asset_id, "")
        if status is None:
            if last is None:
                if not resolve_detail:
                    return False
                status = "offline"
            else:
                status, detail = last.get("status"), last.get("detail") or ""
        changed = last is None or last.get("status") != status
        row = {
            "asset_id": asset_id,
            "asset_name": asset.get("name"),
            "gateway_id": self.device_key,
            "connection_id": asset.get("connection_id"),
            "status": status,
            "detail": str(detail or "")[:500],
            "resolve_detail": str(resolve_detail)[:500],
            "deleted": False,
        }
        if not changed:
            if all(
                _norm(last.get(column)) == _norm(row[column])
                for column in ("asset_name", "connection_id", "resolve_detail")
            ):
                return False
            row["detail"] = last.get("detail") or ""
        self._status[asset_id] = row
        self._mark_written(STATUS, asset_id)
        print("asset status:", row)
        await self._send(STATUS, {**row, "tsp": _now()})
        return changed

    # -------------------------------------------------------------- task mgmt

    def _running_assets(self, connection_id):
        """The assets the connection's task collects, by the rows in force at
        this moment: [(asset_id, asset_instances row)]. Empty when the
        connection is not this gateway's, deleted or paused."""
        connection = self.connections.get(connection_id)
        if (
            connection is None
            or not self._is_own(connection)
            or is_deleted(connection)
            or not _enabled(connection)
        ):
            return []
        running = []
        for asset_id in sorted(self._dp_loaded, key=str):
            asset = self.asset_instances.get(asset_id)
            if (
                asset is not None
                and asset.get("connection_id") == connection_id
                and not is_deleted(asset)
                and _enabled(asset)
            ):
                running.append((asset_id, asset))
        return running

    def _sync_tasks(self, own, owned):
        """Step 5 of :meth:`reconcile`. A connection has a task while it is
        this gateway's, not deleted, not paused and has a running asset with
        at least one datapoint."""
        wanted = {}
        for connection_id, connection in own.items():
            if is_deleted(connection) or not _enabled(connection):
                continue
            if any(
                asset.get("connection_id") == connection_id
                and _enabled(asset)
                and self.resolved.get(asset_id)
                for asset_id, asset in owned.items()
            ):
                wanted[connection_id] = connection
        for connection_id in list(self.connection_tasks):
            if connection_id not in wanted:
                print(f"Connection {self._connection_label(connection_id, own.get(connection_id))} stopped")
                self.stop_connection_task(connection_id)
        for connection_id, connection in wanted.items():
            task = self.connection_tasks.get(connection_id)
            if task is None or task.done() or self._task_rows.get(connection_id) is not connection:
                print(f"Connection {self._connection_label(connection_id, connection)} started")
                self.start_connection_task(connection_id, connection)

    def stop_connection_task(self, connection_id, restart=False):
        """Cancel the connection's task; returns it (or None) so a caller can
        wait for its session to close."""
        task = self.connection_tasks.pop(connection_id, None)
        self._task_rows.pop(connection_id, None)
        if not restart:
            self._connections_down.discard(connection_id)
        if task is not None:
            task.cancel()
        return task

    def start_connection_task(self, connection_id, connection):
        """(Re)start the connection's collection task with ``connection``
        (its row). The new task first waits (up to TASK_STOP_TIMEOUT) for the
        one it replaces to close its session, so a device that takes one
        client is never opened twice."""
        previous = self.stop_connection_task(connection_id, restart=True)
        self._task_rows[connection_id] = connection
        self.connection_tasks[connection_id] = asyncio.create_task(
            self._collect_after(previous, connection_id, connection)
        )

    async def _collect_after(self, previous, connection_id, connection):
        if previous is not None and not previous.done():
            await asyncio.wait({previous}, timeout=TASK_STOP_TIMEOUT)
        await self.collect_connection(connection_id, connection)

    # -------------------------------------------------------------- collection

    def _assets_provider(self, connection_id):
        """Async callable handed to the session's stream: the running assets
        of the connection that have datapoints to collect, each as
        ``{"asset": row, "datapoints": [resolved rows]}``, as they are at the
        call. A datapoint whose ``collect`` is false is left out."""

        async def provider():
            entries = []
            for asset_id, asset in self._running_assets(connection_id):
                datapoints = [
                    row for row in (self.resolved.get(asset_id) or {}).values()
                    if resolver.collects(row)
                ]
                if datapoints:
                    entries.append({"asset": asset, "datapoints": datapoints})
            return entries

        return provider

    async def collect_connection(self, connection_id, connection):
        """Session-lifecycle loop for one connection: create a session,
        consume its stream (or pace demo values), and on any failure close
        it, mark every running asset of the connection offline, back off one
        interval and start over. DatapointsChanged restarts without backoff
        and without the offline status, after the connection's assets were
        discovered again.

        Every session start (demo mode aside, unless the adapter discovers
        demo connections) also discovers again the assets whose last
        discovery failed, in the background."""
        interval = _collect_interval(connection)
        provider = self._assets_provider(connection_id)
        demo = bool(connection.get("demo_mode"))
        discovers = not demo or self._discovers_demo()
        rediscover = False
        while True:
            backoff = interval
            session = None
            if discovers:
                if rediscover:
                    rediscover = False
                    await self._rediscover(connection_id)
                else:
                    self._retry_failed_discoveries(connection_id)
            try:
                session = self.adapter.create_session(connection)
                if demo:
                    # Core-paced demo loop: works for push protocols too,
                    # since no server-side subscription exists in demo mode.
                    while True:
                        batch = {
                            entry["asset"]["asset_id"]: session.demo_values(entry["datapoints"])
                            for entry in await provider()
                        }
                        await self._publish(connection_id, batch)
                        await asyncio.sleep(interval)
                else:
                    stream = session.stream(provider, interval)
                    async with aclosing(stream):
                        async for batch in stream:
                            await self._publish(connection_id, batch)
                    print(f"connection {self._connection_label(connection_id, connection)}: stream ended, restarting")
            except asyncio.CancelledError:
                raise
            except DatapointsChanged:
                print(f"connection {self._connection_label(connection_id, connection)}: datapoints changed, opening a new session")
                backoff = 0
                rediscover = True
            except Exception as e:
                print(f"connection {self._connection_label(connection_id, connection)} error: {e}")
                try:
                    await self._connection_failed(connection_id, e)
                except Exception as status_error:
                    print(f"Failed to record offline status: {status_error}")
            finally:
                if session is not None:
                    try:
                        await session.close()
                    except asyncio.CancelledError:
                        raise
                    except Exception as e:
                        print(f"connection {self._connection_label(connection_id, connection)}: closing the session failed: {e}")
            await asyncio.sleep(backoff)

    async def _publish(self, connection_id, batch):
        """Write one batch ``{asset_id: {datapoint_id: raw}}`` of a
        connection: one measurements row per asset. An exception as an
        asset's value sets that asset offline; assets the connection does
        not run any more are skipped."""
        if not isinstance(batch, dict):
            raise TypeError(
                f"a session returned {type(batch).__name__}, not {{asset_id: {{datapoint_id: raw}}}}"
            )
        running = dict(self._running_assets(connection_id))
        for asset_id, value in batch.items():
            asset = running.get(asset_id)
            if asset is None:
                continue
            if isinstance(value, Exception):
                await self._asset_failed(asset_id, value)
                continue
            try:
                reached = await self._publish_asset(asset, value)
            except Exception as e:
                await self._asset_failed(asset_id, e)
                continue
            if reached:
                await self._mark_online(connection_id, asset_id)

    async def _publish_asset(self, asset, raw):
        """Assemble and write one asset's measurements row:
        ``{tsp, asset_id, asset_name, gateway_id, data}``.

        Iterates the raw map's keys (not the datapoint list) so push
        protocols can deliver partial batches without writing None entries
        for absent datapoints. A datapoint that is not collected (its
        ``collect`` is false) is dropped. A datapoint with ``change_detection`` is
        written only when its value differs from the last published value;
        when that empties the row, nothing is sent. Returns whether the
        reading held a datapoint of the asset (the device was reached)."""
        if raw is None:
            return False
        if not isinstance(raw, dict):
            raise TypeError(f"a reading is {type(raw).__name__}, not {{datapoint_id: raw}}")
        asset_id = asset["asset_id"]
        datapoints = self.resolved.get(asset_id) or {}
        payload = {
            "tsp": _now(),
            "asset_id": asset_id,
            "asset_name": asset.get("name"),
            "gateway_id": self.device_key,
            "data": {},
        }
        reached = False
        for datapoint_id, raw_value in raw.items():
            datapoint = datapoints.get(datapoint_id)
            if datapoint is None:
                continue
            if not resolver.collects(datapoint):
                # Not collected: a push protocol may still deliver it.
                continue
            reached = True
            entry = self.adapter.make_entry(asset, datapoint, raw_value)
            if datapoint.get("change_detection"):
                key = (asset_id, datapoint_id)
                value = entry.get("value")
                if self._last_values.get(key, _UNSET) == value:
                    continue  # unchanged since last publish
                self._last_values[key] = value
            payload["data"][datapoint_id] = entry
        if payload["data"]:
            await self._send("measurements", payload)
        return reached

    async def _asset_failed(self, asset_id, exc):
        """One asset could not be read: offline with the error's text,
        reported once per outage."""
        name = (self.asset_instances.get(asset_id) or {}).get("name") or asset_id
        if await self._set_status(asset_id, "offline", str(exc)):
            self._offline_by_asset.add(asset_id)
            await self.report_exception(
                exc, asset_name=name, fallback_user_message=f"'{name}' is not responding."
            )

    async def _connection_failed(self, connection_id, exc):
        """The connection failed: every running asset on it goes offline with
        the error's text. Reported once per outage, for the connection."""
        for asset_id, _ in self._running_assets(connection_id):
            self._offline_by_asset.discard(asset_id)
            await self._set_status(asset_id, "offline", str(exc))
        if connection_id in self._connections_down:
            return
        self._connections_down.add(connection_id)
        label = self._connection_label(connection_id)
        await self.report_exception(
            exc,
            asset_name=label,
            fallback_user_message=self._connection_message(label, "not responding"),
        )

    async def _mark_online(self, connection_id, asset_id):
        """Record the online status. A recovery is told to the operator once:
        for the connection after it failed, for the asset after it failed on
        its own. First-ever online stays quiet — a toast per asset at every
        startup would be noise, not signal."""
        changed = await self._set_status(asset_id, "online")
        if connection_id in self._connections_down:
            self._connections_down.discard(connection_id)
            label = self._connection_label(connection_id)
            await self.report_error(
                "recovered; data is flowing again",
                level="info",
                asset_name=label,
                user_message=self._connection_message(label, "back online"),
            )
        if asset_id in self._offline_by_asset:
            self._offline_by_asset.discard(asset_id)
            if changed:
                name = (self.asset_instances.get(asset_id) or {}).get("name") or asset_id
                await self.report_error(
                    "recovered; data is flowing again",
                    level="info",
                    asset_name=name,
                    user_message=f"'{name}' is back online.",
                )

    # ---------------------------------------------------------- outbound writes

    async def _send(self, table, payload):
        """Write a data row to the platform, buffering it if the link is down.

        The single write path for the rows the gateway writes (measurements,
        resolved_datapoints, asset_status). Forward-only gateways (``store_data`` False) drop the
        row. Otherwise the row is appended to the bounded buffer and a flush
        is started in the background (``_schedule_flush``); a network failure
        leaves the row (and any backlog) buffered for the next flush instead
        of raising, so collection keeps running during a cloud outage.

        ``_send`` never waits for the write: the SDK (ironflock >= 1.9) holds
        a table write for up to its ``reconnect_window`` (60 s) while the link
        is down, and waiting for that here would stall the connection's
        collection loop for the whole window on every reading.

        The row is made storable first (see ``collector_core.storable``). This
        is the one door into the shared buffer, and a row the platform cannot
        encode would otherwise sit at the buffer's head and block every
        connection's writes; a repaired row is written, and the repair is reported.
        """
        if not self.store_data:
            return
        payload, problems = storable(payload)
        if problems:
            await self._report_repair(table, payload, problems)
        if self._buffer.maxlen is not None and len(self._buffer) >= self._buffer.maxlen:
            self._dropped_rows += 1  # deque drops the oldest row silently
        self._buffer.append((table, payload))
        self._schedule_flush()

    def _schedule_flush(self):
        """Start a background drain, unless one is already waiting its turn.

        A drain takes the whole backlog when it gets the lock, so at most one
        drain runs and one waits behind it for the rows appended meanwhile.
        The task is held in ``_draining`` until it ends: nothing else
        references it, and the loop keeps tasks only weakly. Being a task of
        its own, it is not cancelled with the connection task that sent the row.
        """
        if self._flush_queued:
            return
        self._flush_queued = True
        task = asyncio.ensure_future(self._background_drain())
        self._draining.add(task)
        task.add_done_callback(self._draining.discard)

    async def _background_drain(self):
        try:
            await self._drain()
        except Exception as e:
            print(f"flush error: {e}")

    async def _flush(self):
        """Drain the buffer oldest-first while the link is up (``_drain``).

        The drain runs shielded from whoever awaits it (``_flush_loop``; the
        writes ``_send`` triggers run as tasks of their own, see
        ``_schedule_flush``). Cancelled mid-write, an unshielded drain would
        drop every row it had taken out of the shared buffer, and putting
        them back instead could write a chunk twice, since the write may
        already have landed. Shielded, the drain finishes: each row is
        written once, or re-queued by the failure path as usual. The caller
        still sees its cancellation.
        """
        drain = asyncio.ensure_future(self._drain())
        # Held until it ends: once its caller is gone, nothing else references
        # it, and the loop keeps tasks only weakly.
        self._draining.add(drain)
        drain.add_done_callback(self._draining.discard)
        await asyncio.shield(drain)

    async def _drain(self):
        """The flush itself.

        Rows are sent with the SDK's bulk ``append_rows_to_table``: the backlog
        is snapshotted (bounded to the current length so concurrently appended
        rows can't livelock the drain) and consecutive rows for the same table
        are written in one call, capped at ``BULK_CHUNK_MAX`` rows so a long
        backlog is split into several bounded inserts rather than one oversized
        one. A reconnect after a long outage then catches up in a handful of
        bulk requests instead of thousands of single-row ones. Stops at the
        first failure, re-queuing the un-sent rows oldest-first so the backlog
        (and ordering) is preserved. Every chunk written requests a refresh of
        the transforms over its table (``request_refresh``, which never waits).
        """
        async with self._flush_lock:
            # Rows appended from here on need a drain of their own.
            self._flush_queued = False
            pending = []
            for _ in range(len(self._buffer)):
                if not self._buffer:
                    break
                pending.append(self._buffer.popleft())

            i, n = 0, len(pending)
            while i < n:
                table = pending[i][0]
                j = i
                rows = []
                while j < n and pending[j][0] == table and len(rows) < BULK_CHUNK_MAX:
                    rows.append(pending[j][1])
                    j += 1
                try:
                    await self.ironflock.append_rows_to_table(table, rows)
                except Exception as e:
                    # Still down: re-queue everything not yet sent, in order,
                    # ahead of the rows appended meanwhile. A full buffer drops
                    # the oldest rows, as _send does (extendleft would drop the
                    # newest).
                    rows_left = pending[i:] + list(self._buffer)
                    size = self._buffer.maxlen
                    if size is not None and len(rows_left) > size:
                        self._dropped_rows += len(rows_left) - size
                    self._buffer = deque(rows_left, maxlen=size)
                    self._link_down = True
                    print(f"buffered {len(self._buffer)} row(s); {outage_cause(e)}: {e}")
                    return
                self.request_refresh(table)
                i = j

            # Backlog fully drained after an outage: tell the operator once,
            # escalating to a warning when the bounded buffer overflowed and
            # readings were lost.
            if n and self._link_down:
                self._link_down = False
                dropped, self._dropped_rows = self._dropped_rows, 0
                if dropped:
                    await self.report_error(
                        f"link restored; delivered {n} buffered row(s), "
                        f"{dropped} oldest row(s) dropped on buffer overflow",
                        level="warn",
                        user_message=(
                            f"The link to the platform is back — {n} buffered readings "
                            f"were delivered, but {dropped} were lost while offline."
                        ),
                    )
                else:
                    await self.report_error(
                        f"link restored; delivered {n} buffered row(s)",
                        level="info",
                        user_message=(
                            "The link to the platform is back — all buffered readings "
                            "were delivered."
                        ),
                    )

    # ------------------------------------------------------- transform refresh

    def request_refresh(self, table):
        """Refresh the app's transforms that read ``table``, in the background.

        ``refresh_transforms`` maps a table to its transforms in bottom-up
        order; they are refreshed one after the other with the SDK's
        ``refresh_transform`` (ironflock >= 1.11.0), so a board bound to them
        shows the change at once instead of at the transform's schedule tick.
        The core calls this after it writes a table (each drained chunk of
        measurements, resolved_datapoints and asset_status, the registration)
        and after it applies a row that concerns this gateway from a followed
        table (gateway_settings, connections, asset_instances, asset_types,
        asset_type_datapoints, asset_datapoints), with
        ``refresh_for_other_gateways`` also a row of another gateway. An
        adapter calls it after writing a table of its own.

        Returns at once; call it from the event loop. Requests coalesce: per
        table one refresh of its list runs and one more waits for the requests
        made meanwhile; per transform one refresh is in flight and one waits,
        and two refreshes of a transform are at least REFRESH_MIN_INTERVAL
        seconds apart. A refresh refused with URI_REFRESH_IN_PROGRESS (a
        scheduled refresh, or another gateway's, holds the view) is
        retried once after REFRESH_RETRY_DELAY seconds; every other failure is
        printed, never raised. An SDK without refresh_transform refreshes
        nothing (printed once).
        """
        names = self.refresh_transforms.get(table)
        if not names or self.ironflock is None:
            return
        if getattr(self.ironflock, "refresh_transform", None) is None:
            if not self._refresh_unsupported_reported:
                self._refresh_unsupported_reported = True
                print(
                    "refresh_transforms is set, but this ironflock SDK has no "
                    "refresh_transform (needs >= 1.11.0); transforms follow their schedule"
                )
            return
        if table in self._table_refresh_running:
            self._table_refresh_pending.add(table)
            return
        try:
            asyncio.get_running_loop()
        except RuntimeError:
            print(f"refresh of the transforms over {table} skipped: no running event loop")
            return
        self._table_refresh_running.add(table)
        self._hold(asyncio.ensure_future(self._refresh_table(table)))

    def _hold(self, task):
        self._refreshing.add(task)
        task.add_done_callback(self._refreshing.discard)

    async def _refresh_table(self, table):
        """Refresh a table's transforms in order, again while requests for
        the table arrived during the pass."""
        try:
            while True:
                self._table_refresh_pending.discard(table)
                for name in self.refresh_transforms.get(table, ()):
                    await self._refresh_transform(name)
                if table not in self._table_refresh_pending:
                    break
        finally:
            self._table_refresh_running.discard(table)
            self._table_refresh_pending.discard(table)

    async def _refresh_transform(self, name):
        """Return once a refresh of ``name`` that started after this call has
        ended (successful or not)."""
        state = self._transform_refresh.get(name)
        if state is None:
            state = self._transform_refresh[name] = _TransformRefresh()
        state.requested += 1
        target = state.requested
        if state.worker is None:
            state.worker = asyncio.ensure_future(self._transform_worker(name, state))
            self._hold(state.worker)
        async with state.changed:
            await state.changed.wait_for(lambda: state.completed >= target)

    async def _transform_worker(self, name, state):
        try:
            while state.completed < state.requested:
                if state.last is not None:
                    gap = state.last + REFRESH_MIN_INTERVAL - time.monotonic()
                    if gap > 0:
                        await asyncio.sleep(gap)
                covered = state.requested
                await self._call_refresh(name)
                state.last = time.monotonic()
                async with state.changed:
                    state.completed = covered
                    state.changed.notify_all()
        finally:
            state.worker = None
            if state.completed < state.requested:  # ended early: release the waiters
                async with state.changed:
                    state.completed = state.requested
                    state.changed.notify_all()

    async def _call_refresh(self, name):
        """One ``refresh_transform(name)``; never raises."""
        refresh = getattr(self.ironflock, "refresh_transform", None)
        if refresh is None:
            return
        for attempt in (1, 2):
            try:
                await refresh(name)
                return
            except Exception as e:
                if attempt == 1 and REFRESH_IN_PROGRESS in str(e):
                    await asyncio.sleep(REFRESH_RETRY_DELAY)
                    continue
                print(f"refresh of transform {name} failed (its schedule still runs): {e}")
                return

    async def _report_repair(self, table, payload, problems):
        """Tell the operator once an hour per asset, table and kind of repair."""
        asset_name = None
        if isinstance(payload, dict):
            asset_name = payload.get("asset_name") or payload.get("asset_id")
        key = (asset_name, table, tuple(problems))
        now = time.monotonic()
        last = self._repair_reported.get(key)
        if last is not None and now - last < REPAIR_REPORT_INTERVAL:
            return
        self._repair_reported[key] = now
        what = ", ".join(problems)
        await self.report_error(
            f"repaired a {table} row the platform could not store ({what})",
            level="warn",
            asset_name=asset_name,
            user_message=(
                f"'{asset_name}' sent a value the platform cannot store ({what}). "
                "It was stored in a repaired form."
                if asset_name
                else f"A value the platform cannot store ({what}) was stored in a repaired form."
            ),
        )

    async def reassert_stale_rows(self):
        """Rewrite the latest resolved_datapoints and asset_status rows older
        than ``reassert_after``, so table retention never drops a live entity.

        Writes full rows, not identity-only ones: the content is the list and
        the state in force, which keeps the rewrite correct on a platform
        without carry-over merges too. Both tables are the gateway's alone, so
        a rewrite reverts nobody's edit. The rows go through the outbound
        buffer like every other write, and each drained chunk requests a
        refresh of the transforms over its table. Rows of deleted assets and
        removed datapoints are not rewritten. Returns the number of rows
        written; never raises."""
        if not self.store_data or self.ironflock is None:
            return 0
        written = 0
        cutoff = time.time() - self.reassert_after
        stamp = _now()
        for key, when in list(self._written_at.items()):
            if when >= cutoff:
                continue
            table, entity = key
            if table == RESOLVED:
                row = (self.resolved.get(entity[0]) or {}).get(entity[1])
            else:
                row = self._status.get(entity)
            if row is None:
                self._written_at.pop(key, None)
                continue
            self._written_at[key] = time.time()
            try:
                await self._send(table, {**row, "tsp": stamp})
            except Exception as e:
                print(f"keep-alive of a {table} row failed: {e}")
                continue
            written += 1
        if written:
            print(f"keep-alive: rewrote {written} row(s) older than {self.reassert_after}s")
        return written

    async def _reassert_loop(self):
        """Run the keep-alive every REASSERT_INTERVAL; see REASSERT_AFTER."""
        while True:
            await asyncio.sleep(REASSERT_INTERVAL)
            try:
                await self.reassert_stale_rows()
            except Exception as e:
                print(f"keep-alive loop error: {e}")

    async def _flush_loop(self):
        """Periodically retry draining the buffer, so a backlog is sent on
        reconnect even when no new data is flowing (device also down,
        connections paused)."""
        while True:
            await asyncio.sleep(FLUSH_INTERVAL)
            if self._buffer:
                try:
                    await self._flush()
                except Exception as e:
                    print(f"flush loop error: {e}")

    # ------------------------------------------------------------------- run

    async def run(self):
        _tolerate_unencodable_output()
        try:
            # The gateway shows up on the board first, whatever the
            # connections do.
            await self.register_gateway()

            # Each followed table is subscribed before it is read, so a row
            # saved during startup is not lost; the read then applies only
            # what is newer.
            await self.load_gateway_settings()
            await self._apply_adapter_settings(self.settings)

            await self.load_own_rows()
            await self.follow_asset_model()
            # The subscriptions are active: carry this gateway's rows of the
            # v3 tables over, so the first pass already serves them. A pass
            # that fails is tried again in the background.
            await self._migrate_at_start()
            self._ready = True
            await self.reconcile()
            if self._dirty:
                self._request_reconcile()
            # The assets of connections saved on the board while the gateway
            # was offline; later ones follow the subscription.
            await self.follow_board_assets()
            if not self._migration_pending() and not any(
                self._is_own(row) and not is_deleted(row) for row in self.connections.values()
            ):
                print(
                    self._user_text(
                        "No connections found for this gateway. Please add a connection "
                        "and an asset first.",
                        "No {noun} found for this gateway. Please add {a} {noun} first.",
                    )
                )
                await self.report_error(
                    "no connections found for this gateway",
                    level="info",
                    user_message=self._user_text(
                        "No connections configured yet — add a connection and an asset "
                        "to start collecting.",
                        "No {noun} configured yet — add {a} {noun} to start collecting.",
                    ),
                )

            # Drains the offline buffer on reconnect even when no new data
            # flows, and rewrites long-unchanged resolved rows and states
            # before table retention can drop them (see REASSERT_AFTER). Held
            # in _background: the loop keeps tasks only weakly.
            for loop in (self._flush_loop(), self._reassert_loop()):
                task = asyncio.create_task(loop)
                self._background.add(task)
                task.add_done_callback(self._background.discard)

            # Table subscriptions are active now, so connection and asset
            # rows written by protocol background work (e.g. network
            # discovery) are picked up. A discovery failure must not abort
            # startup — report and continue.
            try:
                await self.adapter.start_background(self)
            except Exception as e:
                print(f"start_background failed: {e}")
                await self.report_exception(
                    e,
                    fallback_user_message="Background device discovery failed to start.",
                )
        except Exception as e:
            # Fatal startup failure (config load, subscription, registration):
            # surface it to the operator, then re-raise so the runtime sees the
            # collector could not start.
            print(f"collector startup failed: {e}")
            traceback.print_exc()
            await self.report_exception(
                e, fallback_user_message="The collector failed to start."
            )
            raise

        while True:
            await asyncio.sleep(3600)
