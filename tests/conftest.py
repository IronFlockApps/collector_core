import asyncio

import pytest

_real_sleep = asyncio.sleep


@pytest.fixture
def fast_sleep(monkeypatch):
    """Collect intervals and backoffs are whole seconds; run them at once."""

    async def sleep(delay, result=None):
        return await _real_sleep(0, result)

    monkeypatch.setattr(asyncio, "sleep", sleep)
