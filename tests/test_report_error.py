"""Error reporting: best-effort emit and asset-prefixing. That a failing
connection or asset is reported once per outage is tested with the
connection task (test_connection_task.py)."""

from collector_core.adapter import ProtocolAdapter
from collector_core.collector import Collector


class _Adapter(ProtocolAdapter):
    def create_session(self, connection):
        return None

    def format_value(self, asset, dp, raw):
        return raw


class FakeIF:
    """Records report_error calls; can fail the error channel."""

    def __init__(self, error_raises=False):
        self.errors = []
        self.user_messages = []
        self.rows = []
        self.error_raises = error_raises

    async def append_rows_to_table(self, table, rows):
        self.rows.append((table, list(rows)))

    async def report_error(self, error, level="error", append=False, tsp=None, user_message=None):
        if self.error_raises:
            raise RuntimeError("report channel down")
        self.errors.append((error, level))
        self.user_messages.append(user_message)


def _collector(**kw):
    c = Collector(device_name="d", device_key=1, adapter=_Adapter())
    c.set_ironflock(FakeIF(**kw))
    return c


async def test_report_error_prefixes_asset_and_forwards_level():
    c = _collector()
    await c.report_error("bad", level="warn", asset_name="A")
    await c.report_error("global", level="info")
    assert c.ironflock.errors == [("A: bad", "warn"), ("global", "info")]


async def test_report_error_threads_user_message_separately_from_technical_msg():
    c = _collector()
    await c.report_error(
        "ConnectionError: refused",
        level="error",
        asset_name="Pump",
        user_message="Pump is not responding",
    )
    # Technical text gets the asset prefix (-> msg); the friendly display line
    # passes through untouched (-> user_message).
    assert c.ironflock.errors == [("Pump: ConnectionError: refused", "error")]
    assert c.ironflock.user_messages == ["Pump is not responding"]


async def test_report_error_omits_user_message_for_sdk_fallback():
    c = _collector()
    await c.report_error("boom", asset_name="A")
    # None forwarded -> the SDK fills user_message = msg, so the toast still shows.
    assert c.ironflock.user_messages == [None]


async def test_report_error_never_raises_when_channel_down():
    c = _collector(error_raises=True)
    await c.report_error("boom", asset_name="A")  # must not raise


async def test_report_error_noop_without_handle():
    c = Collector(device_name="d", device_key=1, adapter=_Adapter())
    await c.report_error("boom")  # no ironflock set -> must not raise
