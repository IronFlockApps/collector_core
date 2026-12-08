"""Carrying a gateway's v3 rows over to the asset model: pure functions.

Installs in production run the v3 model: one row of ``assets`` (keyed by
``gateway_id`` and ``asset_name``) is one connection with its datapoint
spec, and the users' per-datapoint switches are in ``datapoint_settings``.
An update replaces tables and board for the whole project at once, but each
gateway gets the new code only when it is online. So each gateway carries
over its own old rows when it starts on 4.0 (``Collector.migrate_old_assets``
reads and writes; this module only says what the new rows are).

One live old asset becomes one ``connections`` row, one ``asset_instances``
row without a type and the asset's own rows in ``asset_datapoints``, all with
``configured_by: "migration"``. The app says what its connection columns and
its datapoints are (``ProtocolAdapter.migrate_asset``); the core fills every
core column.

The ids are name-based UUIDs of the app, the old ``gateway_id`` and the old
``asset_name`` (:func:`migrated_connection_id`, :func:`migrated_asset_id`),
so a second run writes the same ids and another app can compute the id of a
migrated asset from the keys of an old reading. The recipe is part of the
contract and never changes.
"""

import uuid
from dataclasses import dataclass, field
from decimal import Decimal, InvalidOperation

from collector_core import resolver
from collector_core.adapter import DEMO_DATAPOINT_COLUMNS, PLATFORM_COLUMNS
from collector_core.resolver import DATAPOINT_COLUMNS, is_deleted

# The namespace of the migrated ids. Fixed for good: changing it, or the
# recipe in _migrated_id, would give every migrated connection and asset a
# second identity.
MIGRATION_NAMESPACE = uuid.UUID("35a006a9-caee-42b2-ba2f-8282d6f4e6cb")

# configured_by of every row the migration writes. A row still marked so has
# not been edited since.
CONFIGURED_BY = "migration"

# v3's table of connections, and the tables an app may have kept the users'
# per-datapoint switches in: datapoint_settings (v3), or datapoints for an
# app still on v2's layout (ProtocolAdapter.migration_switch_table).
OLD_ASSETS = "assets"
SWITCH_TABLES = ("datapoint_settings", "datapoints")

# The columns of connections and asset_instances the core fills itself. A
# value the app's hook returns for one of them is dropped.
CONNECTION_COLUMNS = (
    "connection_id",
    "name",
    "gateway_id",
    "collect_interval",
    "enabled",
    "demo_mode",
    "configured_by",
    "deleted",
)

# What a datapoint of the hook may carry besides its id.
_DATAPOINT_KEYS = frozenset(DATAPOINT_COLUMNS) | {"datapoint_id", "change_detection"}

# The columns of a migrated asset_datapoints row besides its key. Every row
# carries all of them, None where nothing is set: an asset's rows go to the
# platform in one bulk write, and its rows then all have the same columns,
# like the other rows the core writes in bulk. None says "not set" to the
# resolver, as a missing column does.
_ROW_COLUMNS = (*DATAPOINT_COLUMNS, "change_detection")


def _empty(value):
    """Whether a column says nothing: null, absent or blank text."""
    return value is None or (isinstance(value, str) and not value.strip())


# -------------------------------------------------------------------- ids


def gateway_text(gateway_id):
    """A ``gateway_id`` as the text the migrated ids are made from: the whole
    number in decimal digits, so 4711, 4711.0 and "4711" all give "4711".

    Raises ``ValueError`` for a value that is not a whole number."""
    if isinstance(gateway_id, int) and not isinstance(gateway_id, bool):
        return str(gateway_id)
    if gateway_id is None or isinstance(gateway_id, bool):
        raise ValueError(f"gateway_id {gateway_id!r} is not a whole number")
    try:
        number = Decimal(str(gateway_id).strip())
    except InvalidOperation:
        raise ValueError(f"gateway_id {gateway_id!r} is not a whole number") from None
    if not number.is_finite() or number != number.to_integral_value():
        raise ValueError(f"gateway_id {gateway_id!r} is not a whole number")
    return str(int(number))


def _name(value, what):
    """A name as the text the migrated ids are made from: exactly as given,
    not trimmed. Raises ``ValueError`` for an empty one."""
    if _empty(value) or isinstance(value, bool):
        raise ValueError(f"{what} is empty")
    return str(value)


def _migrated_id(kind, app_name, gateway_id, asset_name):
    """The recipe, see ARCHITECTURE.md ("Migrated ids"): a chain of uuid5,
    one per field, each result the namespace of the next."""
    parts = (_name(app_name, "app_name"), gateway_text(gateway_id), _name(asset_name, "asset_name"))
    value = uuid.uuid5(MIGRATION_NAMESPACE, kind)
    for part in parts:
        value = uuid.uuid5(value, part)
    return str(value)


def migrated_connection_id(app_name, gateway_id, asset_name):
    """The ``connection_id`` of the connection the migration makes from the
    old asset ``asset_name`` of gateway ``gateway_id`` in the app
    ``app_name`` (its technical name, as the app passes it to ``Collector``).
    The same for 4711, 4711.0 and "4711"."""
    return _migrated_id("connection", app_name, gateway_id, asset_name)


def migrated_asset_id(app_name, gateway_id, asset_name):
    """The ``asset_id`` of the asset the migration makes from that old
    asset. An app that joins readings from before the migration (no
    ``asset_id``, but ``gateway_id`` and ``asset_name``) to the asset
    computes it with this function."""
    return _migrated_id("asset", app_name, gateway_id, asset_name)


# ------------------------------------------------------------ the old rows


def _own(row, gateway):
    try:
        return gateway_text(row.get("gateway_id")) == gateway
    except ValueError:
        return False


def live_old_assets(rows, gateway_id):
    """This gateway's live old assets, ``{asset_name: row}`` sorted by name,
    from the latest rows of v3's ``assets``.

    Left out: rows of another gateway or without a ``gateway_id``, rows
    without an ``asset_name``, and assets whose latest row is deleted."""
    gateway = gateway_text(gateway_id)
    latest = {}
    for row in rows or ():
        if not isinstance(row, dict) or not _own(row, gateway):
            continue
        try:
            latest[_name(row.get("asset_name"), "asset_name")] = row
        except ValueError:
            continue
    return {name: row for name, row in sorted(latest.items()) if not is_deleted(row)}


def old_switches(rows, gateway_id):
    """This gateway's old per-datapoint switches,
    ``{asset_name: {datapoint_id: row}}``, from the latest rows of
    ``datapoint_settings`` (or of ``datapoints`` in v2's layout, where a
    deleted row is a datapoint that is gone and is left out)."""
    gateway = gateway_text(gateway_id)
    switches = {}
    for row in rows or ():
        if not isinstance(row, dict) or not _own(row, gateway) or is_deleted(row):
            continue
        name, datapoint_id = row.get("asset_name"), row.get("datapoint_id")
        if _empty(name) or _empty(datapoint_id):
            continue
        switches.setdefault(str(name), {})[str(datapoint_id)] = row
    return switches


# ------------------------------------------------------------ the new rows


@dataclass
class MigratedAsset:
    """The rows one old asset becomes, without ``tsp``.

    ``left_out`` says what of the old asset did not become a row of its own,
    for the operator: first what the hook says it left out of the old row
    (its ``left_out``), then the hook's datapoints the core left out (no
    ``datapoint_id``, an id given twice). ``ignored`` names the keys of the
    hook's datapoints that are no datapoint columns, for the log."""

    connection: dict
    asset: dict
    datapoints: list
    left_out: list = field(default_factory=list)
    ignored: list = field(default_factory=list)


def _escape(columns):
    """A literal brace in an old address is not an address parameter: the
    braces in ``address`` and in the text values of ``protocol`` are doubled,
    so the resolver gives the old text back unchanged."""
    if isinstance(columns.get("address"), str):
        columns["address"] = resolver.escape_braces(columns["address"])
    protocol = resolver.json_object(columns.get("protocol"))
    if protocol is not None:
        columns["protocol"] = {
            key: resolver.escape_braces(value) if isinstance(value, str) else value
            for key, value in protocol.items()
        }


def _switch_columns(switch):
    """What an old switch row carries over: ``change_detection`` when the
    row sets it, and the demo columns it sets. The old ``enabled`` is not
    carried over: the asset model has no switch per datapoint."""
    columns = {}
    if switch.get("change_detection") is not None:
        columns["change_detection"] = bool(switch["change_detection"])
    for column in DEMO_DATAPOINT_COLUMNS:
        if not _empty(switch.get(column)):
            columns[column] = switch[column]
    return columns


def migrated_rows(app_name, gateway_id, old_asset, mapping, switches=None, discovers=False):
    """The rows the old asset ``old_asset`` (a live row of v3's ``assets``)
    becomes, as a :class:`MigratedAsset`.

    - ``gateway_id``: the gateway's device key, as the rows carry it.
    - ``mapping``: what the app's ``migrate_asset`` returned,
      ``{"connection": {the app's connection columns}, "datapoints": [...]}``,
      and optionally ``"left_out"``: texts (or one text) that say what of the
      old row the hook did not carry over, and why.
    - ``switches``: the asset's old switch rows, ``{datapoint_id: row}``.
    - ``discovers``: whether the app's adapter discovers datapoints. Only
      then a switch row of a datapoint the hook did not return is carried
      over, as a row with the switch columns alone; without discovery such a
      row would add a datapoint without an address to the asset.

    Core columns win over the hook's. A datapoint without a ``datapoint_id``
    is left out; an id given twice is one datapoint, the later entry applied
    over the earlier one. Every datapoint row has the same columns, ``None``
    where nothing is set. The hook's ``left_out`` texts come first in the
    result's ``left_out``. Raises ``TypeError`` when ``mapping`` has the
    wrong shape and ``ValueError`` when an id cannot be made."""
    name = _name(old_asset.get("asset_name"), "asset_name")
    connection_id = migrated_connection_id(app_name, gateway_id, name)
    asset_id = migrated_asset_id(app_name, gateway_id, name)
    if not isinstance(mapping, dict):
        raise TypeError(f"migrate_asset returned {type(mapping).__name__}, not a dict or None")
    extra = mapping.get("connection") or {}
    if not isinstance(extra, dict):
        raise TypeError(f"migrate_asset returned {type(extra).__name__} as the connection, not a dict")
    listed = mapping.get("datapoints") or []
    if not isinstance(listed, (list, tuple)):
        raise TypeError(f"migrate_asset returned {type(listed).__name__} as the datapoints, not a list")
    notes = mapping.get("left_out") or []
    if isinstance(notes, str):
        notes = [notes]
    if not isinstance(notes, (list, tuple)):
        raise TypeError(f"migrate_asset returned {type(notes).__name__} as left_out, not a list of texts")

    connection = {
        column: value
        for column, value in extra.items()
        if column not in CONNECTION_COLUMNS and column not in PLATFORM_COLUMNS
    }
    connection.update(connection_id=connection_id, name=name, gateway_id=gateway_id)
    for column in ("collect_interval", "demo_mode"):
        if old_asset.get(column) is not None:
            connection[column] = old_asset[column]
    connection.update(configured_by=CONFIGURED_BY, deleted=False)

    # The old switch paused the connection as a whole; now it pauses the
    # asset and the connection runs (decision C1).
    asset = {"asset_id": asset_id, "name": name, "connection_id": connection_id}
    if old_asset.get("enabled") is not None:
        asset["enabled"] = old_asset["enabled"]
    asset.update(configured_by=CONFIGURED_BY, deleted=False)

    merged, detection = {}, {}
    without_id, twice, ignored = 0, set(), set()
    for entry in listed:
        if not isinstance(entry, dict) or _empty(entry.get("datapoint_id")):
            without_id += 1
            continue
        datapoint_id = str(entry["datapoint_id"])
        if datapoint_id in merged:
            twice.add(datapoint_id)
        earlier = merged.get(datapoint_id) or dict.fromkeys(DATAPOINT_COLUMNS)
        merged[datapoint_id] = resolver.merge_datapoint(earlier, entry)
        if entry.get("change_detection") is not None:
            detection[datapoint_id] = bool(entry["change_detection"])
        ignored |= set(entry) - _DATAPOINT_KEYS

    switches = switches or {}
    set_columns = {}
    for datapoint_id, columns in merged.items():
        columns = {column: value for column, value in columns.items() if not _empty(value)}
        if datapoint_id in detection:
            columns["change_detection"] = detection[datapoint_id]
        columns.update(_switch_columns(switches.get(datapoint_id) or {}))
        _escape(columns)
        set_columns[datapoint_id] = columns
    if discovers:
        for datapoint_id in sorted(set(switches) - set(merged)):
            columns = _switch_columns(switches[datapoint_id])
            # A row that only says "not on change" says nothing.
            if columns.get("change_detection") or any(c in columns for c in DEMO_DATAPOINT_COLUMNS):
                set_columns[datapoint_id] = columns
    datapoints = [
        {
            "asset_id": asset_id,
            "datapoint_id": datapoint_id,
            **dict.fromkeys(_ROW_COLUMNS),
            **columns,
            "configured_by": CONFIGURED_BY,
            "deleted": False,
        }
        for datapoint_id, columns in set_columns.items()
    ]

    left_out = [str(note) for note in notes if not _empty(note)]
    if without_id:
        left_out.append(f"{without_id} datapoint(s) without a datapoint_id were left out")
    if twice:
        left_out.append(f"given more than once and merged into one: {', '.join(sorted(twice))}")
    return MigratedAsset(connection, asset, datapoints, left_out, sorted(map(str, ignored)))
