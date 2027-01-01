"""The two portfolio triggers, wired: the timer loop and the refresh tool. One
code path (PortfolioReporter), so these tests only prove the wiring fires it."""

import asyncio
import contextlib
import json

import httpx
import pytest

pytest.importorskip("mcp")

import nakagai_edge.edge.runtime as runtime
from nakagai_edge.edge.audit import EdgeAudit
from nakagai_edge.edge.client import PlatformClient
from nakagai_edge.edge.runtime import _loops, create_edge_mcp
from nakagai_edge.edge.state import EdgeState
from nakagai_edge.edge.sync import BUNDLE_SCHEMA, apply_bundle


class _NoFills:
    """The fill sweep, stubbed out. These tests are about the other loops, and a
    real sweep would dial the hub for order history no fixture here declares."""

    async def sweep(self):
        return []

pytestmark = pytest.mark.anyio


@pytest.fixture
def anyio_backend():
    return "asyncio"


BUNDLE = {
    "bundle_version": "v1", "schema_version": BUNDLE_SCHEMA,
    "connectors": {"connectors": [
        {"id": "robinhood-trading", "name": "Robinhood", "kind": "mcp-http",
         "role": "broker", "url": "https://demo.test/mcp", "enabled": True},
    ]},
    "signing_public_key": "",
}


def _state(tmp_path):
    s = EdgeState(tmp_path)
    s.save_agent("https://api.test", "ag1", "nk_agent_t")
    apply_bundle(s, BUNDLE, "v1")
    return s


class _Reporter:
    """Stands in for PortfolioReporter: counts pushes, returns a fixed doc."""

    def __init__(self):
        self.pushes = 0

    async def snapshot_and_push(self):
        self.pushes += 1
        return {"connectors": [{"id": "robinhood-trading", "status": "ok",
                                "observed_at": 1_725_000_000.0, "error": "",
                                "accounts": []}]}


def _client(handler=None):
    handler = handler or (lambda r: httpx.Response(200, json={"ok": True}))
    return PlatformClient("http://platform.test", "nk_agent_t",
                          transport=httpx.MockTransport(handler))


async def _run_briefly_then_cancel(tasks, condition, tries=200):
    for _ in range(tries):
        if condition():
            break
        await asyncio.sleep(0.01)
    for t in tasks:
        t.cancel()
    for t in tasks:
        with contextlib.suppress(asyncio.CancelledError):
            await t


async def test_the_timer_loop_pushes_on_its_own_cadence(tmp_path, monkeypatch):
    monkeypatch.setattr(runtime, "SYNC_INTERVAL_S", 3600)
    monkeypatch.setattr(runtime, "PORTFOLIO_INTERVAL_S", 0.01)
    state = _state(tmp_path)
    reporter = _Reporter()
    from nakagai_edge.hub import ConnectorHub
    hub = ConnectorHub(state.root)
    client = _client()
    tasks = await _loops(state, hub, client, reporter, _NoFills(),
                         _NoFills())
    await _run_briefly_then_cancel(tasks, lambda: reporter.pushes >= 2)
    assert reporter.pushes >= 2


async def test_refresh_portfolio_tool_pokes_the_reporter_and_returns_the_doc(tmp_path):
    state = _state(tmp_path)
    reporter = _Reporter()
    from nakagai_edge.hub import ConnectorHub
    hub = ConnectorHub(state.root)
    client = _client()
    audit = EdgeAudit(state)
    mcp = create_edge_mcp(state, hub, client, audit, reporter)

    result = await mcp.call_tool("refresh_portfolio", {})
    body = json.loads(result.content[0].text)
    assert body["connectors"][0]["id"] == "robinhood-trading"
    assert body["connectors"][0]["status"] == "ok"
    assert body["connectors"][0]["observed_at"] == 1_725_000_000.0
    assert reporter.pushes == 1
