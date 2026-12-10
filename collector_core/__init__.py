"""Protocol-agnostic collector core for IronFlock data collector apps.

See ARCHITECTURE.md for the full core contract and data model.
"""

from collector_core.adapter import (
    DEMO_DATAPOINT_COLUMNS,
    PLATFORM_COLUMNS,
    DatapointsChanged,
    ProtocolAdapter,
    ProtocolSession,
)
from collector_core.board_assets import board_asset_id
from collector_core.collector import Collector
from collector_core.demo import DemoSignal
from collector_core.errors import (
    CollectorError,
    ConfigurationError,
    DeviceConnectionError,
    DeviceReadError,
    SettingsError,
)
from collector_core.migration import (
    MIGRATION_NAMESPACE,
    migrated_asset_id,
    migrated_connection_id,
)
from collector_core.resolver import (
    DATAPOINT_COLUMNS,
    AddressParamsError,
    format_address_params,
    parse_address_params,
)

__all__ = [
    "Collector",
    "ProtocolAdapter",
    "ProtocolSession",
    "DatapointsChanged",
    # Demo mode — adapters with a non-scalar raw shape drive their own
    # DemoSignal; the columns are the per-datapoint contract behind it.
    "DemoSignal",
    "PLATFORM_COLUMNS",
    "DEMO_DATAPOINT_COLUMNS",
    # The datapoint columns the core defines, the same on the type, the asset
    # and the resolved level.
    "DATAPOINT_COLUMNS",
    # An asset's address parameters in both forms (db=11, unit=3 as users
    # type them, or a JSON object): the one parser every reader uses.
    "parse_address_params",
    "format_address_params",
    "AddressParamsError",
    # The ids of the connection and the asset the migration makes from an old
    # asset (app, gateway_id, asset_name). Other apps compute them to join
    # readings from before the migration to an asset.
    "migrated_connection_id",
    "migrated_asset_id",
    "MIGRATION_NAMESPACE",
    # The id of the asset the gateway adds to a connection saved on the
    # board (namespace, connection_id); see ProtocolAdapter.board_asset.
    "board_asset_id",
    # Error hierarchy — adapters raise these; the core reports them.
    "CollectorError",
    "ConfigurationError",
    "DeviceConnectionError",
    "DeviceReadError",
    "SettingsError",
]
