"""Protocol-agnostic seam between the generic collector core and a concrete
protocol implementation.

The rule behind it: the core owns the datapoint list, the adapter owns the
wire. The core follows the board's tables, resolves the datapoint list of
every asset and writes ``resolved_datapoints``, ``asset_status`` and
``measurements``. A protocol provides:

  - a ``ProtocolAdapter`` that creates one session per connection, turns raw
    values into measurement entries, and optionally consumes per-gateway
    settings (the ``gateway_settings`` row), runs background work, finds
    datapoints on a device (``discover_datapoints``) and says what an asset
    of the v3 tables becomes in the asset model (``migrate_asset``), and
  - a ``ProtocolSession`` (one per connection task) that owns the connection
    and reads the datapoints of all running assets on it, either by being
    polled (``read_values``) or by pushing at its own cadence (a ``stream``
    override).

The core (``collector_core.collector``) never imports protocol libraries
(requests, pymodbus, bacpypes3, asyncua, ...). Everything protocol-specific
lives behind these abstractions.
"""

import asyncio
from abc import ABC, abstractmethod
from typing import Any

from collector_core.demo import DemoSignal
from collector_core.storable import repair_text

# Columns the platform stamps onto rows it returns; never echo them back.
PLATFORM_COLUMNS = ("tsp", "latest_flag", "authid", "device_key")

# Columns of a resolved datapoint row that say what demo mode should produce
# for it, so synthetic data is plausible in context instead of uniform noise
# (see collector_core.demo). They come from the asset's type, from discovery
# or from the asset's own rows in asset_datapoints, which override the type,
# through the resolved list, so tuning a demo signal on the board takes effect
# once the list is resolved again.
#  - demo_value:    the value the reading should sit at, in ENGINEERING units.
#                   A boolean makes it a state that rests there. Null/missing
#                   keeps demo mode's historical 0..100 range.
#  - demo_variance: how far it may wander around demo_value (+-, same units);
#                   for a boolean, the per-sample chance of blipping out of it.
#                   Null/missing means +-10% of demo_value.
DEMO_DATAPOINT_COLUMNS = ("demo_value", "demo_variance")


async def emit_error(ironflock, message, level="error", user_message=None):
    """Best-effort write to the platform ``error-logs`` table, surfaced live on
    the board by the toast widget.

    Never raises: error reporting is a UX nicety and a failure here (missing
    handle, SDK without ``report_error``, link down) must never break
    collection. ``message`` is the technical text (stringified — pass a concise
    string rather than an exception object, since ``report_error`` records an
    exception's full traceback). ``user_message`` is the operator-facing display
    line the toast shows; when None the SDK defaults it to ``message``. ``level``
    is one of ``error``/``warn``/``info``/``debug``.
    """
    if ironflock is None:
        return
    try:
        # A message quoting device data (an exception text, a value) can carry a
        # lone surrogate; repaired, the toast still reaches the board.
        text = repair_text(str(message))
        shown = None if user_message is None else repair_text(str(user_message))
        await ironflock.report_error(text, level=level, user_message=shown)
    except Exception as e:
        print(f"report_error failed: {e}")


class DatapointsChanged(Exception):
    """Raised by a session (from ``read_values`` or a ``stream`` override)
    when the set of available datapoints has changed at the source (IO-Link
    sensor hot-plug, OPC UA address-space change).

    The core discovers the connection's running assets again
    (``ProtocolAdapter.discover_datapoints``), waits for that (up to
    ``DISCOVERY_WAIT``) and opens a new session without backoff; no asset
    goes offline. Sessions must raise this only on an actually observed
    change, never speculatively, or the task spins on reopening. A session
    that can keep collecting while the list grows (it needs no new
    subscription) asks for ``Collector.request_discovery(asset_id)``
    instead and stays open.
    """


class ProtocolSession(ABC):
    """Per-connection reader, created fresh for each collection task. Owns the
    connection (stateless protocols just no-op ``close``) and reads the
    datapoints of every running asset on it.

    Constructors must not perform I/O: sessions are also created in demo mode
    where no device exists. Connect lazily inside ``read_values``/``stream``.

    ``assets``, as ``read_values`` and the provider of ``stream`` give it, is
    a list of ``{"asset": <asset_instances row>, "datapoints": [<resolved
    rows>]}``, one entry per running asset of the connection that has at
    least one datapoint. A resolved row carries ``asset_id``,
    ``datapoint_id``, ``name``, ``unit``, ``data_type``, ``scale``,
    ``address``, ``protocol`` (a JSON object), ``values``, ``semantic``, the
    demo columns, ``change_detection`` and ``source``. A session may combine
    the reads of all assets (one request plan for a whole bus).

    A batch is ``{asset_id: {datapoint_id: raw_value}}``. An asset's value
    may be an exception instead of a dict: the core then sets that asset
    offline with the exception's text and keeps the others online. An asset
    missing from a batch had no reading in it. An exception raised by
    ``read_values`` or ``stream`` means the connection failed: every asset
    on it goes offline and the session is rebuilt after one interval.
    """

    async def stream(self, assets_provider, interval):
        """Yield ``{asset_id: {datapoint_id: raw_value}}`` batches forever.

        ``assets_provider`` is an async callable returning the current
        ``assets`` list (see the class docstring). It reflects every change
        the core applied: an asset paused, added or moved away, a datapoint
        added or changed. ``interval`` is the connection's
        ``collect_interval`` in seconds: the poll period for pull protocols,
        the publish/batch window for push protocols.

        The default implementation is the classic poll loop (provider, read,
        yield, sleep), so pull protocols only implement ``read_values``. It
        does not call ``read_values`` while the provider returns no assets.
        Push protocols (OPC UA subscriptions, cyclic feeds) override this:
        connect, subscribe, accumulate server-pushed changes, and yield one
        batch per ``interval`` window (merge by datapoint id — accumulation
        must stay bounded). An override calls the provider once per window and
        subscribes again when the list changed, or raises
        ``DatapointsChanged`` to have the core open a new session.

        Contract:
        - Raw keys of an asset must be ids of its datapoints; absent keys mean
          "no reading this window" and produce no measurement entry. Assets
          the core does not run any more are ignored.
        - Any exception ends the stream: the core closes the session, marks
          every asset of the connection offline, waits ``interval`` seconds,
          creates a fresh session and restarts. Returning normally restarts
          the same way, without the offline status.
        - The core closes the generator with ``aclose()`` on its way out;
          overrides should keep ``finally`` cleanup at the yield point brief
          and put heavy teardown in ``close()``, which the core always awaits.
        - Not called in demo mode (the core paces ``demo_values`` itself).
        """
        while True:
            assets = await assets_provider()
            if assets:
                yield await self.read_values(assets)
            await asyncio.sleep(interval)

    async def read_values(self, assets) -> dict:
        """Read current raw values for all assets in one poll cycle.

        Returns ``{asset_id: {datapoint_id: raw_value}}``, or an exception
        instance as the value of an asset that could not be read. Encapsulates
        connect/reconnect; raises when the connection failed (the core handles
        backoff/reconnect and the offline status of every asset on it).

        Raise (or return as an asset's value) a ``CollectorError`` subclass
        from ``collector_core.errors`` with a ``user_message`` so the board's
        toast shows a meaningful line: a ``DeviceConnectionError`` when the
        device can't be reached, a ``DeviceReadError`` when a connection was
        made but the response was bad/undecodable. May also raise
        ``DatapointsChanged``. Any other exception is still reported (with a
        generic fallback message).

        Required only when the default ``stream`` is used; push protocols that
        override ``stream`` need not implement it. Not called in demo mode.
        """
        raise NotImplementedError(
            f"{type(self).__name__} must implement read_values() or override stream()"
        )

    @property
    def demo_signal(self) -> DemoSignal:
        """This session's demo generator, created on first use.

        Lazy rather than constructed in ``__init__`` because sessions define
        their own constructors and are not required to call ``super()``. The
        walk state lives here, so it must be one instance for the session's
        whole life — never create a fresh one per cycle. It keeps one walk per
        asset and datapoint, so two assets of one connection never share one.
        """
        signal = getattr(self, "_demo_signal", None)
        if signal is None:
            signal = self._demo_signal = DemoSignal()
        return signal

    def demo_values(self, datapoints) -> dict:
        """Return synthetic ``{datapoint_id: raw_value}`` for one asset's
        resolved datapoints in demo mode, in the same raw shape
        ``read_values``/``stream`` produce for one asset, so ``format_value``
        and ``make_entry`` work identically. The core calls it once per asset
        and cycle.

        The default returns the core's synthetic scalars, shaped by each
        datapoint's ``demo_value``/``demo_variance`` (see
        ``collector_core.demo``) — correct for protocols whose raw value IS
        the scalar. A protocol with a richer raw shape (a dict carrying
        quality and a source timestamp) overrides this and wraps
        ``self.demo_signal.value(datapoint)`` in its own shape, so the demo
        config keeps working.

        The scalars are in engineering units: do not apply a raw-to-engineering
        ``scale`` to them in ``format_value``.

        For an adapter that sets ``discovers_demo_connections`` it may raise
        ``DatapointsChanged``, as ``read_values`` may: the core then
        discovers the connection's assets again before the next demo cycle.
        """
        return {
            datapoint["datapoint_id"]: self.demo_signal.value(datapoint)
            for datapoint in datapoints
            if datapoint.get("datapoint_id")
        }

    async def close(self) -> None:
        """Release any persistent resources. No-op for stateless protocols.
        Always awaited by the core after the stream ends, errors, or the task
        is cancelled. Must be idempotent."""
        return None


class ProtocolAdapter(ABC):
    """Protocol behaviour the core composes with. One instance per collector."""

    # The migration from the v3 tables (see ``migrate_asset``): the old table
    # that holds the users' per-datapoint switches of this app, keyed by
    # gateway_id, asset_name and datapoint_id. ``"datapoint_settings"`` for
    # an app on v3's layout, ``"datapoints"`` for an app still on v2's layout
    # (the switches sit on the catalog rows), ``None`` for an app without
    # such switches: then no switch table is read.
    migration_switch_table = "datapoint_settings"

    # Whether the core discovers the assets of a connection in demo mode too
    # (see ``discover_datapoints``). False, the default and 5.0.0's
    # behaviour: a demo connection has no device, so it is never discovered
    # and its assets keep the list found last. True for an adapter that can
    # say what a demo connection has without a device, such as the documents
    # its demo mode replays: the core then discovers a demo connection as it
    # discovers any other, again whenever its row changes (demo mode
    # switched on or off included), after ``DatapointsChanged`` from
    # ``demo_values`` and when a failed discovery is retried.
    discovers_demo_connections = False

    # The asset of a connection saved on the board (see ``board_asset``).
    # ``None``, the default: the core adds no asset. A ``uuid.UUID`` turns it
    # on; the asset's id is ``uuid5(board_asset_namespace, connection_id)``,
    # so the namespace is the app's own and never changes once assets exist.
    board_asset_namespace = None

    # Which assets say that a connection saved on the board already has its
    # asset. False, the default, for the default ``board_asset`` (every
    # connection saved on the board is one asset): any asset that is or ever
    # was on the connection, so a connection that got its asset another way
    # (saved in two steps by an earlier board, written by a tool) gets no
    # second one. True for an adapter whose ``board_asset`` answers only for
    # the connections a form saved as an asset (a mark the form wrote): then
    # only the asset with the derived id counts, and the asset is added also
    # next to other assets that were put on the connection in the meantime,
    # such as a further machine added while the gateway was offline. Set it
    # only when ``board_asset`` returns ``None`` for every other connection.
    board_asset_beside_others = False

    # The word users know an asset of this app by ("machine", "master"), in
    # the texts the core writes about assets. Its plural is made with -s.
    asset_noun = "asset"

    # Whether the core names a connection by its assets in what users see
    # (toasts, error reports, log lines, the detail of a state). For an app
    # whose users never see a connection, one connection per asset, where
    # they rename the asset and the connection's own name is left behind:
    # the core's texts then speak of the ``asset_noun`` and never of a
    # connection. False, the default: a connection is named by its own
    # ``name``.
    label_connections_by_assets = False

    def board_asset(self, connection):
        """What the asset of a connection saved on the board is, or ``None``
        for a connection that gets none. Asked only when
        ``board_asset_namespace`` is set, for a live connection of this
        gateway whose first row says ``configured_by: board`` and which has
        not got its asset yet (``board_asset_beside_others`` says which
        assets count); ``connection`` is its latest row.

        Returns the asset's own columns, such as ``name`` and
        ``asset_type_id``; an empty ``name`` means the connection's name.
        The core sets ``asset_id``, ``connection_id``, ``configured_by:
        discovery``, ``deleted: false`` and ``tsp``, and ``enabled: true``
        unless the answer says otherwise. ``None`` writes nothing, and the
        connection's next row asks again. May be a coroutine. The default:
        every such connection gets an asset named like it."""
        return {"name": (connection or {}).get("name")}

    @abstractmethod
    def create_session(self, connection) -> ProtocolSession:
        """Create the session of one connection for its collection task (no
        I/O). ``connection`` is the ``connections`` row, with the app's own
        driver, endpoint and security columns. A failure here is handled like
        a failed connection: every asset on it goes offline and the core
        tries again after one interval."""

    @abstractmethod
    def format_value(self, asset, datapoint, raw_value) -> Any:
        """Normalise a raw protocol value to the scalar stored under
        ``payload['data'][datapoint_id]['value']``. ``asset`` is the
        ``asset_instances`` row, ``datapoint`` the resolved row."""

    def make_entry(self, asset, datapoint, raw_value) -> dict:
        """Build the dict stored under ``payload['data'][datapoint_id]`` for
        one reading. The default carries the name (the datapoint_id when the
        datapoint has none), the unit under the key ``units`` and the
        formatted value; protocols may override it to add per-reading fields
        (quality flags, source timestamps — e.g. BACnet ``status_flags``, OPC
        UA ``source_tsp``/``status``) or to refresh metadata from the raw
        value.
        """
        return {
            "name": datapoint.get("name") or datapoint.get("datapoint_id"),
            "units": datapoint.get("unit"),
            "value": self.format_value(asset, datapoint, raw_value),
        }

    async def discover_datapoints(self, connection, asset) -> list:
        """Return the datapoints found on the device for ``asset`` on
        ``connection`` (an MTConnect probe, a BACnet object list, an IODD).

        Optional; the default finds nothing, and an adapter that does not
        override it is never asked. An adapter whose devices describe
        themselves returns a list of dicts with the contract's column names
        (``datapoint_id``, ``name``, ``unit``, ``data_type``, ``address``,
        ``protocol``, ...); entries without a ``datapoint_id`` are dropped.
        The core merges them into the asset's list between the type's rows
        and the asset's own rows (``source: "discovered"``), keeps at most
        500 per asset and writes them. It does not write tables itself.

        The core calls it when the asset starts to run on a connection, when
        the connection's row or the asset's ``address_params`` change, after
        a session raised ``DatapointsChanged``, and when the adapter asked
        for it with ``Collector.request_discovery``; never for a paused
        asset, and in demo mode only for an adapter that sets
        ``discovers_demo_connections`` (the ``connection`` row then says
        ``demo_mode: true``, and the adapter answers without a device). The discoveries of one connection run one
        after the other, outside the collection task, while the session may
        be open. An exception keeps the list found before; its text shows in
        ``asset_status.resolve_detail``, and the core tries again when the
        connection's session next starts.

        ``{name}`` in ``address`` and in text values of ``protocol`` is an
        address parameter, filled from the asset's ``address_params``: write
        a literal brace in a discovered address as ``{{`` or ``}}``.
        """
        return []

    def migrate_asset(self, old_asset) -> dict | None:
        """Say what one old asset becomes in the asset model. ``old_asset``
        is a live row of v3's ``assets`` table of this gateway, with the
        app's own columns. An app with installs on v3 overrides this; the
        ``Collector`` then also needs the app's technical name
        (``app_name``).

        The default returns None for every asset and means "this app has
        nothing to migrate": the core then never reads the old tables. An
        override returns None for an asset it does not carry over, or::

            {"connection": {"driver": "s7", "host": "10.0.0.5", ...},
             "datapoints": [{"datapoint_id": "temp", "name": "Temperature",
                             "unit": "degC", "data_type": "REAL",
                             "address": "DB1.DBD0", "protocol": {...}}, ...]}

        - ``connection``: the app's own columns of the ``connections`` row
          (driver, endpoint, security). The core fills the core columns and
          they win: the ids, ``name`` (the old ``asset_name``),
          ``gateway_id``, ``collect_interval`` and ``demo_mode`` (from the
          old row), ``enabled`` (not set), ``configured_by``, ``deleted``
          and ``tsp``.
        - ``datapoints``: the datapoints the old row defines, normally parsed
          from its ``datapoint_spec``, each with its old ``datapoint_id`` and
          the contract's datapoint columns (``name``, ``unit``,
          ``data_type``, ``scale``, ``semantic``, ``values``,
          ``description``, ``demo_value``, ``demo_variance``, ``address``,
          ``protocol``), and ``change_detection`` when the spec says so.
          Other keys are ignored. Empty or missing for an asset whose
          datapoints the device describes.
        - ``left_out`` (optional): texts, or one text, that say what of the
          old row the hook did not carry over and why (an entry of the spec
          the old version skipped, a spec it could not read). The core
          reports them once with the asset's name, when it writes the
          asset's rows, like the datapoints it leaves out itself.

        Write addresses as they are: the core doubles the braces in
        ``address`` and in the text values of ``protocol``, so nothing in an
        old address is taken for an address parameter. A datapoint without a
        ``datapoint_id`` is left out; an id given twice is one datapoint,
        the later entry applied over the earlier one.

        The core merges the old switch rows on by ``datapoint_id``
        (``migration_switch_table``): ``change_detection``, and
        ``demo_value``/``demo_variance`` where the row sets them. The old
        ``enabled`` per datapoint is not carried over.

        Called at every start for every live old asset, also for one that
        was carried over long ago (the core then finds every row in place
        and writes nothing). So it must be cheap and must give the same
        result for the same row. May be a coroutine function. An exception
        skips this asset only: it is reported with the asset's name and
        tried again at the next start.
        """
        return None

    async def apply_settings(self, settings_row: dict) -> None:
        """Consume per-gateway settings: this gateway's row of the
        ``gateway_settings`` table, which the board writes (``{}`` while it has
        none). Called once before connections are started and again whenever a
        newer row arrives. Adapters read their own settings columns here (an
        app adds them to ``gateway_settings`` in its data-template) and fall
        back to built-in defaults for missing ones; a setting that cannot be
        applied live should be logged as requiring a restart. The default does
        nothing.
        """
        return None

    async def start_background(self, collector) -> None:
        """Called once by the core after the initial configuration is loaded
        and the table subscriptions are active. Protocols may spawn
        long-running background work here (e.g. periodic network discovery
        that writes a connection and an asset for a device it found, with
        ``configured_by: discovery``). The default does nothing.
        """
        return None
