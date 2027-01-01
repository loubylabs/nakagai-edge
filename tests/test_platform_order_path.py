"""One edge, two platforms: one that still has an order path, one that does not.

An edge updates when its owner runs `update`, and the platform deploys on its
own day, so either can be first. Everything here is real but the two ends of
the wire: the synced registry, the hub, the guardrails and all three loops.
"""

import asyncio
import contextlib
import copy
import json

import httpx
import pytest
from mcp.server.mcpserver import MCPServer

from nakagai_edge.edge import runtime
from nakagai_edge.edge.audit import EdgeAudit
from nakagai_edge.edge.client import PlatformClient
from nakagai_edge.edge.closed_trades import ClosedTradesReporter
from nakagai_edge.edge.fills import FillsReporter
from nakagai_edge.edge.portfolio import PortfolioReporter
from nakagai_edge.edge.state import EdgeState
from nakagai_edge.edge.sync import BUNDLE_SCHEMA, policy_fresh, schema_error, sync_once
from nakagai_edge.hub import ConnectorHub
from tests.fixtures.alien_registry import ROBINHOOD_CONNECTOR
from tests.fixtures.inproc import connect_to

ACCOUNT = ROBINHOOD_CONNECTOR["guardrails"]["accounts"]["allow"][0]
ORDER_ROUTES = ("/api/agent/proposals", "/api/agent/approvals", "/api/agent/warrants")
REPORTS = {"/api/agent/connectors", "/api/agent/portfolio", "/api/agent/fills",
           "/api/agent/closed-trades"}


@pytest.fixture
def anyio_backend():
    return "asyncio"


def _with_order_path() -> dict:
    entry = copy.deepcopy(ROBINHOOD_CONNECTOR)
    entry["guardrails"] |= {
        "write_tools": ["place_equity_order"],
        "tools": {"allow": ["get_*", "place_equity_order"]}}
    assert entry["guardrails"]["allow_writes"] and "place_order" in entry["capabilities"]
    return {"bundle_version": "v1", "schema_version": BUNDLE_SCHEMA,
            "connectors": {"connectors": [entry]}, "signing_public_key": "k"}


def _without_order_path() -> dict:
    bundle = _with_order_path()
    del bundle["signing_public_key"]
    entry = bundle["connectors"]["connectors"][0]
    del entry["capabilities"]["place_order"], entry["capabilities"]["cancel_order"]
    entry["guardrails"] |= {"allow_writes": False, "write_tools": [],
                            "tools": {"allow": ["get_*"]}}
    return bundle


def _platform(bundle, seen, *, order_routes: bool):
    def handler(request):
        path = request.url.path
        seen.append(path)
        if path == "/api/agent/bundle":
            return httpx.Response(200, json=bundle, headers={"etag": "v1"})
        if path.startswith(ORDER_ROUTES):
            return (httpx.Response(200, json={"proposals": [{"approval_id": "a1"}]})
                    if order_routes else httpx.Response(404, json={"detail": "?"}))
        return httpx.Response(200, json={"ok": True})
    return PlatformClient("https://api.test", "nk_agent_x",
                          transport=httpx.MockTransport(handler))


def _broker(received) -> MCPServer:
    server = MCPServer("broker")

    def tool(name, answer):
        def call(account_number: str = "", state: str = "", span: str = "",
                 created_at_gte: str = "", cursor: str = "") -> str:
            received.append(name)
            return json.dumps(answer(len(received)))
        server.add_tool(call, name=name, description=name)

    tool("get_accounts", lambda n: {"data": {"accounts": [{"account_number": ACCOUNT}]}})
    tool("get_portfolio", lambda n: {"data": {"total_value": "10.00"}})
    tool("get_equity_positions", lambda n: {"data": {"positions": [
        {"symbol": "AAPL", "quantity": "1"}]}})
    # A new order id on every read, so the sweep after the anchor has a fill.
    tool("get_equity_orders", lambda n: {"data": {"orders": [
        {"id": f"o{n}", "symbol": "AAPL", "side": "buy", "state": "filled"}]}})
    tool("get_pnl_trade_history", lambda n: {"data": {"trades": [
        {"symbol": "AAPL", "timestamp": "2100-01-01T00:00:00Z", "side": "sell",
         "quantity": "1", "price": "2", "realized_gain": "1"}]}})
    tool("place_equity_order", lambda n: {"data": {"order_id": "1"}})
    return server


@pytest.mark.anyio
@pytest.mark.parametrize("bundle,order_routes", [
    (_with_order_path(), True), (_without_order_path(), False),
], ids=["platform-with-an-order-path", "platform-without-one"])
async def test_every_read_lands_and_no_order_route_is_called(
        tmp_path, monkeypatch, bundle, order_routes):
    for name in ("SYNC_INTERVAL_S", "PORTFOLIO_INTERVAL_S", "FILLS_INTERVAL_S"):
        monkeypatch.setattr(runtime, name, 0.02)
    seen, received = [], []
    state = EdgeState(tmp_path)
    state.save_agent("https://api.test", "ag1", "nk_agent_x")
    client = _platform(bundle, seen, order_routes=order_routes)
    assert sync_once(state, client) is True
    hub = ConnectorHub(tmp_path, connect=connect_to(_broker(received)))
    reporter = PortfolioReporter(state, hub, client)
    mcp = runtime.create_edge_mcp(state, hub, client, EdgeAudit(state), reporter)
    tasks = await runtime._loops(state, hub, client, reporter,
                                 FillsReporter(state, hub, client),
                                 ClosedTradesReporter(state, hub, client))
    try:
        for _ in range(300):
            if REPORTS <= set(seen):
                break
            await asyncio.sleep(0.02)
        assert not any(t.done() for t in tasks), "a loop died"
        out = await mcp.call_tool("call_connector", {
            "connector_id": "robinhood-trading", "tool": "place_equity_order",
            "args_json": json.dumps({"account_number": ACCOUNT})})
        connector = json.loads((await mcp.call_tool("list_connectors", {}))
                               .content[0].text)["connectors"][0]
    finally:
        for t in tasks:
            t.cancel()
        for t in tasks:
            with contextlib.suppress(asyncio.CancelledError):
                await t
        await hub.aclose()

    assert REPORTS <= set(seen), sorted(REPORTS - set(seen))
    assert not [p for p in seen if p.startswith(ORDER_ROUTES)]
    assert json.loads(out.content[0].text)["is_error"] is True
    assert "place_equity_order" not in received
    assert policy_fresh(state) and schema_error(state) == ""
    # The report says what this edge will do, whatever the registry asked for.
    assert connector["allow_writes"] is False
    assert "place_order" not in connector["capabilities"]
    assert "list_orders" in connector["capabilities"]


@pytest.mark.parametrize("argv", [
    ["brake"], ["brake", "off"], ["update", "--force"], ["restart", "--force"],
    ["setup", "--force"], ["service", "install", "--force"]])
def test_the_order_path_left_no_command_behind(argv, capsys):
    """`--force` overrode the brake and nothing else."""
    from nakagai_edge.cli import _build_parser
    with pytest.raises(SystemExit) as stopped:
        _build_parser().parse_args(argv)
    assert stopped.value.code == 2
