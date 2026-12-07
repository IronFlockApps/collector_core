"""Resolving an asset's datapoint list: pure functions over rows.

The resolver turns the rows the board writes into the complete, concrete
datapoint list of one asset, the rows the gateway writes to
``resolved_datapoints``. It reads nothing and writes nothing: the collector
hands it the rows it follows and what the adapter discovered, and writes what
comes back.

An asset's list has three sources, merged per datapoint in this order:

1. the live rows of its type in ``asset_type_datapoints``
   (``source: "type"``),
2. what the adapter discovered on the device for the asset
   (``source: "discovered"``), at most ``DISCOVERED_LIMIT`` datapoints,
3. the asset's own live rows in ``asset_datapoints``, which apply last
   (``source: "asset"`` for a datapoint only the asset has).

A later source overrides an earlier one column by column; an empty column
(null, absent or blank text) means "as the earlier one says". The JSON columns
``values`` and ``protocol`` merge key by key. After merging, the ``{name}``
placeholders in ``address`` and in the top-level text values of ``protocol``
are filled from the asset's ``address_params``.

The type's own rows are used, without its parent chain: walking
``parent_type_id`` belongs in :func:`type_chain`, which today returns the type
alone.
"""

import json
import re
from dataclasses import dataclass

# The datapoint columns the core defines and carries, the same on all three
# levels (asset_type_datapoints, asset_datapoints, resolved_datapoints).
# ``address`` is text whose meaning the protocol defines; every other key a
# protocol needs sits in the JSON column ``protocol``.
DATAPOINT_COLUMNS = (
    "name",
    "unit",
    "data_type",
    "scale",
    "semantic",
    "values",
    "description",
    "demo_value",
    "demo_variance",
    "address",
    "protocol",
)

# The datapoint columns that hold a JSON object and merge key by key.
JSON_COLUMNS = ("values", "protocol")

# The values of resolved_datapoints.source.
SOURCE_TYPE = "type"
SOURCE_DISCOVERED = "discovered"
SOURCE_ASSET = "asset"

# The most discovered datapoints one asset keeps. Discovered datapoints the
# type also defines, and the asset's own datapoints, do not count.
DISCOVERED_LIMIT = 500

# A placeholder is {name}; {{ and }} are literal braces. The last two
# alternatives catch what is malformed: a brace pair around something that is
# not a name is checked by _PARAM_NAME, a single brace is an error.
_TOKEN = re.compile(r"\{\{|\}\}|\{([^{}]*)\}|[{}]")
_PARAM_NAME = re.compile(r"[a-z0-9_]+")


@dataclass
class Resolution:
    """The result of resolving one asset.

    ``datapoints`` maps ``datapoint_id`` to the resolved row: ``asset_id``,
    ``datapoint_id``, the columns of ``DATAPOINT_COLUMNS``,
    ``change_detection`` and ``source``. The collector adds ``gateway_id``,
    ``connection_id`` and ``deleted`` when it writes the row. ``None`` means
    the list could not be built: the collector keeps the last list in use.

    ``detail`` is what the resolver has to say about the list, written to
    ``asset_status.resolve_detail``; empty when the list is current and
    complete.
    """

    datapoints: dict | None
    detail: str = ""


class ResolveError(Exception):
    """The asset's list cannot be built; the message says why, for
    ``asset_status.resolve_detail``."""


def is_deleted(row):
    """Null-safe delete flag: only a true ``deleted`` removes a row."""
    return bool(row.get("deleted"))


def _empty(value):
    """Whether a column says nothing: null, absent or blank text."""
    return value is None or (isinstance(value, str) and not value.strip())


def json_object(value):
    """A JSON column's value as a dict, whether it came as an object or as
    JSON text; None when it is empty or not an object."""
    if isinstance(value, dict):
        return {str(key): item for key, item in value.items()}
    if isinstance(value, str) and value.strip():
        try:
            parsed = json.loads(value)
        except ValueError:
            return None
        if isinstance(parsed, dict):
            return {str(key): item for key, item in parsed.items()}
    return None


def _blank():
    return {column: None for column in DATAPOINT_COLUMNS}


def merge_datapoint(earlier, later):
    """``later`` applied over ``earlier``, column by column, as a new dict
    of the ``DATAPOINT_COLUMNS``.

    An empty column of ``later`` keeps the earlier value. ``values`` and
    ``protocol`` merge key by key when both are JSON objects (dicts or JSON
    text), later keys winning; otherwise a non-empty later value replaces the
    earlier one."""
    merged = {column: earlier.get(column) for column in DATAPOINT_COLUMNS}
    for column in DATAPOINT_COLUMNS:
        value = later.get(column)
        if _empty(value):
            continue
        if column in JSON_COLUMNS:
            new = json_object(value)
            if new is not None:
                old = json_object(merged[column])
                value = {**old, **new} if old is not None else new
        merged[column] = value
    return merged


# ---------------------------------------------------------------- sources


def type_chain(asset_type_id, types):
    """The ids of the types whose datapoint rows make up the list of an
    asset of type ``asset_type_id``, root first.

    Today this is the type alone, even when it has a ``parent_type_id``.
    Walking the parent chain (a missing parent, a cycle) goes here.
    Raises :class:`ResolveError` when the type does not exist or was
    deleted."""
    row = (types or {}).get(asset_type_id)
    if row is None:
        raise ResolveError(f"The asset type {asset_type_id} does not exist.")
    if is_deleted(row):
        raise ResolveError(f"The asset type {asset_type_id} was deleted.")
    return [asset_type_id]


def type_datapoints_of(chain, type_datapoints):
    """The merged live datapoint rows of the types in ``chain`` (root
    first): ``{datapoint_id: row}``. A deleted row is left out."""
    merged = {}
    for asset_type_id in chain:
        for datapoint_id, row in ((type_datapoints or {}).get(asset_type_id) or {}).items():
            if _empty(datapoint_id) or is_deleted(row):
                continue
            merged[datapoint_id] = merge_datapoint(merged.get(datapoint_id, _blank()), row)
    return merged


def discovered_datapoints(discovered, type_ids=()):
    """The usable part of a discovered list: ``({datapoint_id: row},
    detail)``.

    Entries without a ``datapoint_id`` are dropped; an id found twice merges
    the later entry over the earlier one. Of the datapoints the type does
    not define (``type_ids``), the first ``DISCOVERED_LIMIT`` are kept and
    ``detail`` says how many were found."""
    rows = {}
    for entry in discovered or ():
        if not isinstance(entry, dict):
            continue
        datapoint_id = entry.get("datapoint_id")
        if _empty(datapoint_id):
            continue
        datapoint_id = str(datapoint_id)
        rows[datapoint_id] = merge_datapoint(rows.get(datapoint_id, _blank()), entry)
    counted = [datapoint_id for datapoint_id in rows if datapoint_id not in type_ids]
    if len(counted) <= DISCOVERED_LIMIT:
        return rows, ""
    cut = set(counted[DISCOVERED_LIMIT:])
    kept = {datapoint_id: row for datapoint_id, row in rows.items() if datapoint_id not in cut}
    detail = (
        f"Discovery found {len(counted)} datapoints; the first {DISCOVERED_LIMIT} were kept."
    )
    return kept, detail


def escape_braces(text):
    """``text`` with its braces doubled, so filling placeholders gives it
    back unchanged."""
    return text.replace("{", "{{").replace("}", "}}")


def restore_discovered(resolved_rows):
    """A discovered list made from resolved rows with ``source:
    "discovered"``, for the time before the first discovery after a start.

    The rows have their placeholders filled already, so the braces in
    ``address`` and in the text values of ``protocol`` are doubled again."""
    restored = []
    for row in resolved_rows:
        if row.get("source") != SOURCE_DISCOVERED or is_deleted(row):
            continue
        entry = {"datapoint_id": row.get("datapoint_id")}
        for column in DATAPOINT_COLUMNS:
            entry[column] = row.get(column)
        if isinstance(entry["address"], str):
            entry["address"] = escape_braces(entry["address"])
        protocol = json_object(entry["protocol"])
        if protocol is not None:
            entry["protocol"] = {
                key: escape_braces(value) if isinstance(value, str) else value
                for key, value in protocol.items()
            }
        restored.append(entry)
    return restored


# ----------------------------------------------------- address parameters


def address_params(asset):
    """The asset's ``address_params`` as a dict (``{}`` when it has none or
    it is not a JSON object)."""
    return json_object(asset.get("address_params")) or {}


def _render(name, value):
    """A parameter value as the text it stands for in an address. A whole
    number renders without a decimal point."""
    if isinstance(value, bool) or not isinstance(value, (str, int, float)):
        raise ResolveError(f"the address parameter '{name}' is not a text or a number")
    if isinstance(value, float) and value.is_integer():
        return str(int(value))
    return str(value)


def fill_placeholders(text, params):
    """``text`` with every ``{name}`` replaced by ``params[name]`` and
    ``{{``/``}}`` turned into single braces.

    Raises :class:`ResolveError` (a message without the datapoint) for a
    placeholder without a value, an invalid name or a single brace."""

    def replace(match):
        token = match.group(0)
        if token == "{{":
            return "{"
        if token == "}}":
            return "}"
        name = match.group(1)
        if name is None:
            raise ResolveError(f"has a single '{token}'; write {token}{token} for a literal brace")
        if not _PARAM_NAME.fullmatch(name):
            raise ResolveError(
                f"has the placeholder '{token}', and '{name}' is not a valid address parameter "
                "name (lower-case letters, digits and underscores)"
            )
        value = params.get(name)
        if value is None:
            raise ResolveError(f"needs the address parameter '{name}', which the asset does not set")
        return _render(name, value)

    return _TOKEN.sub(replace, text)


def fill_address_params(datapoint_id, row, params):
    """``row`` (merged datapoint columns) with the placeholders in
    ``address`` and in the top-level text values of ``protocol`` filled from
    ``params``. Raises :class:`ResolveError` naming the datapoint."""

    def fill(text, where):
        try:
            return fill_placeholders(text, params)
        except ResolveError as e:
            raise ResolveError(f"Datapoint {datapoint_id}: {where} '{text}' {e}.") from None

    filled = dict(row)
    if isinstance(filled.get("address"), str):
        filled["address"] = fill(filled["address"], "the address")
    protocol = json_object(filled.get("protocol"))
    if protocol is not None:
        filled["protocol"] = {
            key: fill(value, f"the protocol key {key}") if isinstance(value, str) else value
            for key, value in protocol.items()
        }
    return filled


# ---------------------------------------------------------------- resolve


def resolve(asset, own_rows, types=None, type_datapoints=None, discovered=None):
    """Resolve the datapoint list of ``asset`` (an ``asset_instances`` row).

    - ``own_rows``: the asset's latest ``asset_datapoints`` rows,
      ``{datapoint_id: row}``, deleted rows included.
    - ``types``: the latest ``asset_types`` rows, ``{asset_type_id: row}``.
    - ``type_datapoints``: the latest ``asset_type_datapoints`` rows,
      ``{asset_type_id: {datapoint_id: row}}``, deleted rows included.
    - ``discovered``: the datapoints the adapter found on the device for this
      asset (dicts with the contract's column names), or None.

    Returns a :class:`Resolution`: the list, or None with a message when the
    asset's type does not exist or was deleted, or an address parameter is
    missing or malformed. ``detail`` reports a cut discovered list.
    """
    asset_id = asset.get("asset_id")
    try:
        from_type = {}
        asset_type_id = asset.get("asset_type_id")
        if not _empty(asset_type_id):
            from_type = type_datapoints_of(type_chain(asset_type_id, types), type_datapoints)
        found, detail = discovered_datapoints(discovered, from_type)
        own = {
            datapoint_id: row
            for datapoint_id, row in (own_rows or {}).items()
            if not _empty(datapoint_id) and not is_deleted(row)
        }
        params = address_params(asset)
        datapoints = {}
        for datapoint_id in [*from_type, *found, *own]:
            if datapoint_id in datapoints:
                continue
            row = _blank()
            for layer in (from_type, found, own):
                if datapoint_id in layer:
                    row = merge_datapoint(row, layer[datapoint_id])
            row = fill_address_params(datapoint_id, row, params)
            if datapoint_id in from_type:
                source = SOURCE_TYPE
            elif datapoint_id in found:
                source = SOURCE_DISCOVERED
            else:
                source = SOURCE_ASSET
            own_row = own.get(datapoint_id) or {}
            datapoints[datapoint_id] = {
                "asset_id": asset_id,
                "datapoint_id": datapoint_id,
                **row,
                "change_detection": bool(own_row.get("change_detection")),
                "source": source,
            }
    except ResolveError as e:
        return Resolution(None, str(e))
    return Resolution(datapoints, detail)
