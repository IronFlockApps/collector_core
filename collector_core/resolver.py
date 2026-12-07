"""Resolving an asset's datapoint list: pure functions over rows.

The resolver turns the rows the board writes into the complete, concrete
datapoint list of one asset, the rows the gateway writes to
``resolved_datapoints``. It reads nothing and writes nothing: the collector
hands it the rows it follows and writes what comes back.

The list has three sources (ASSET_MODEL_PLAN.md, "Required changes"): the
asset's type chain (``asset_types``, ``asset_type_datapoints``), what the
adapter discovered on the device, and the asset's own rows in
``asset_datapoints``, which apply last. This version builds the list from the
asset's own rows only (``source: "asset"``). The type chain, discovered
datapoints and the ``{name}`` address parameters come with the next work
package; the collector already passes the type rows and a place for the
discovered list, so they need no change in the collector.
"""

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

# The values of resolved_datapoints.source.
SOURCE_TYPE = "type"
SOURCE_DISCOVERED = "discovered"
SOURCE_ASSET = "asset"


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


def is_deleted(row):
    """Null-safe delete flag: only a true ``deleted`` removes a row."""
    return bool(row.get("deleted"))


def resolve(asset, own_rows, types=None, type_datapoints=None, discovered=None):
    """Resolve the datapoint list of ``asset`` (an ``asset_instances`` row).

    - ``own_rows``: the asset's latest ``asset_datapoints`` rows,
      ``{datapoint_id: row}``, deleted rows included.
    - ``types``: the latest ``asset_types`` rows, ``{asset_type_id: row}``.
    - ``type_datapoints``: the latest ``asset_type_datapoints`` rows,
      ``{asset_type_id: {datapoint_id: row}}``.
    - ``discovered``: the datapoints the adapter found on the device for this
      asset, or None when there was no discovery.

    In this version an asset's list is its own live rows; ``types``,
    ``type_datapoints`` and ``discovered`` are accepted and not used yet.
    Returns a :class:`Resolution`.
    """
    asset_id = asset.get("asset_id")
    datapoints = {}
    for datapoint_id, row in (own_rows or {}).items():
        if not datapoint_id or is_deleted(row):
            continue
        resolved = {"asset_id": asset_id, "datapoint_id": datapoint_id}
        for column in DATAPOINT_COLUMNS:
            resolved[column] = row.get(column)
        resolved["change_detection"] = bool(row.get("change_detection"))
        resolved["source"] = SOURCE_ASSET
        datapoints[datapoint_id] = resolved
    return Resolution(datapoints)
