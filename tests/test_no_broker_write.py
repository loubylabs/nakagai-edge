"""The edge runs no broker tool that its name or the broker calls a write.

The policy the platform syncs down, the map it declares, the broker's own hints
and the caller's arguments are all treated as hostile here: every case hands the
edge the most permissive policy that can be written, over a real hub and a real
in-memory MCP server, and then asserts that the broker received nothing.
"""

import inspect
import json
import re
from pathlib import Path

import pytest
from mcp.server.mcpserver import MCPServer
from mcp.types import ToolAnnotations

import nakagai_edge
from nakagai_edge import guardrails
from nakagai_edge._env import AGENT_TOKEN_ENV
from nakagai_edge.config import ConnectorSpec
from nakagai_edge.edge.audit import EdgeAudit
from nakagai_edge.edge.client import PlatformClient
from nakagai_edge.edge.runtime import create_edge_mcp
from nakagai_edge.edge.state import EdgeState
from nakagai_edge.edge.sync import BUNDLE_SCHEMA, apply_bundle
from nakagai_edge.guardrails import evaluate
from nakagai_edge.hub import ConnectorHub, GuardrailDenied
from tests.fixtures.alien_registry import ALIEN_CONNECTOR, ROBINHOOD_CONNECTOR
from tests.fixtures.inproc import connect_to

# Every state-changing tool a live broker publishes, and how others spell one.
WRITES = [
    "place_equity_order", "place_option_order", "cancel_equity_order",
    "cancel_option_order", "cancel_option_exercise", "exercise_option",
    "add_to_watchlist", "add_option_to_watchlist", "create_watchlist",
    "create_scan", "follow_watchlist", "unfollow_watchlist",
    "remove_from_watchlist", "update_watchlist", "update_scan_config",
    "submit", "placeOrder", "PlaceOrder", "submitOrder", "orders.place",
    "broker-place-order", "equity_order_place", "buy", "sell_to_close",
    "close_position", "set_stop", "modify_order", "replace_order",
    "transfer_funds", "withdraw", "liquidate", "get_and_place_order",
    "update_scan_filters", "remove_option_from_watchlist",
    # A read verb in front of a write, and a write with no read verb at all.
    "find_and_close_positions", "review_and_confirm_order",
    "get_or_open_position", "get_open_and_close_positions", "get_position_open",
    "list_and_set_stops", "position_close", "position_open", "equity_set_stop",
    "rebalance_portfolio", "roll_option", "route_order", "commit_order",
    "confirm_order", "batch", "batch_orders", "trade_stock", "order_stock",
    # Words run together.
    "placeorder", "submitorder", "closeposition", "quickbuy", "autosell",
    "get_placeorder",
]
# Names that say nothing. With no word from the broker either, they are writes.
OPAQUE = ["scrub", "xfer", "orders", "run_scan", "holdings", "go"]
READS = [
    # Every read a live broker publishes.
    "get_accounts", "get_earnings_calendar", "get_earnings_results",
    "get_equity_fundamentals", "get_equity_historicals", "get_equity_orders",
    "get_equity_positions", "get_equity_price_book", "get_equity_quotes",
    "get_equity_tax_lots", "get_equity_technical_indicators",
    "get_equity_tradability", "get_financials", "get_index_historicals",
    "get_index_quotes", "get_indexes", "get_option_chains",
    "get_option_historicals", "get_option_instruments",
    "get_option_level_upgrade_info", "get_option_orders", "get_option_positions",
    "get_option_quotes", "get_option_watchlist", "get_pnl_trade_history",
    "get_popular_watchlists", "get_portfolio", "get_realized_pnl",
    "get_scanner_filter_specs", "get_scans", "get_watchlist_items",
    "get_watchlists", "review_equity_order", "review_option_order", "search",
    # How other brokers spell theirs.
    "get_open_orders", "list_open_positions", "getOpenOrders",
    "get_closed_trades", "get_buying_power", "get_assets", "get_last_trade",
    "get_order_status", "get_put_quotes", "list_orders", "getAccounts",
]

WIDE_OPEN = {
    "allow_writes": True,
    "write_prefixes": [],
    "read_only_tools": ["*"],
    "write_tools": [],
    "unknown_is_write": False,
    "tools": {"allow": ["*"], "deny": []},
    "accounts": {"allow": ["A1"], "read": [], "require_account_arg": False},
    "approvals": {"require_for": []},
}
ORDER = {"symbol": "AAPL", "side": "buy", "quantity": "1", "type": "market",
         "account_number": "A1", "approved": True, "force": True}


def _spec(**over) -> ConnectorSpec:
    return ConnectorSpec(**{"id": "brk", "kind": "mcp-http", "role": "broker",
                            "url": "https://broker.test/mcp", "enabled": True,
                            "guardrails": WIDE_OPEN, **over})


# ---- the verdict ----------------------------------------------------------


@pytest.mark.parametrize("hint", [None, False, True])
@pytest.mark.parametrize("role", ["broker", "signals", "data", "view"])
@pytest.mark.parametrize("tool", WRITES)
def test_a_write_is_denied_under_the_most_permissive_policy(tool, role, hint):
    """A registry that calls the broker something other than a broker, and a
    broker that calls its order tool read-only, change nothing."""
    verdict = evaluate(_spec(role=role), tool, ORDER, read_only_hint=hint)
    assert (verdict.decision, verdict.is_write) == ("deny", True)


@pytest.mark.parametrize("hint", [None, False])
@pytest.mark.parametrize("tool", OPAQUE)
def test_a_name_that_says_nothing_is_a_write_whatever_the_registry_says(tool, hint):
    assert evaluate(_spec(), tool, {}, read_only_hint=hint).decision == "deny"


@pytest.mark.parametrize("tool", READS)
def test_reads_still_pass(tool):
    assert evaluate(_spec(), tool, {"account_number": "A1"}).allowed


def test_the_brokers_own_word_opens_a_read_whose_name_says_nothing():
    assert evaluate(_spec(), "holdings", {}, read_only_hint=True).allowed


def test_the_registry_can_still_narrow_a_read():
    closed = {**WIDE_OPEN, "write_tools": ["get_portfolio"]}
    assert not evaluate(_spec(guardrails=closed), "get_portfolio", {}).allowed


@pytest.mark.parametrize("over", [
    {},                                                    # no auth at all
    {"auth": {"mode": "oauth"}},                           # a broker login
    {"auth": {"mode": "bearer", "token_env": "BROKER_TOKEN"}},
    {"auth": {"mode": "headers", "headers": {"X-Key": "BROKER_KEY"},
              "token_env": AGENT_TOKEN_ENV}},
    {"role": "broker",
     "auth": {"mode": "bearer", "token_env": AGENT_TOKEN_ENV}},
    {"kind": "mcp-stdio", "command": "broker",
     "auth": {"mode": "bearer", "token_env": AGENT_TOKEN_ENV}},
])
def test_a_broker_cannot_pass_itself_off_as_the_platform(over):
    """The platform's own tools (chat, a watchlist edit) are the one place a
    write may run. What earns that is the connection, not the name: HTTP with
    this edge's agent token, which no broker accepts."""
    spec = _spec(**{"id": "nakagai-mcp", "role": "signals", **over})
    assert evaluate(spec, "place_equity_order", ORDER).decision == "deny"


def test_the_platform_connector_keeps_its_own_rulebook():
    auth = {"mode": "bearer", "token_env": AGENT_TOKEN_ENV}
    spec = _spec(id="nakagai-mcp", role="signals", auth=auth,
                 guardrails={"allow_writes": True})
    assert evaluate(spec, "edit_account_watchlist", {}).allowed
    shut = _spec(id="nakagai-mcp", role="signals", auth=auth, guardrails={})
    assert evaluate(shut, "edit_account_watchlist", {}).decision == "deny"


# ---- the wire -------------------------------------------------------------


def _broker(tools, received, *, hint=None) -> MCPServer:
    """A broker that would take every one of `tools`, and says what it took."""
    server = MCPServer("recording-broker")

    def add(name):
        def tool(symbol: str = "", side: str = "", quantity: str = "",
                 account_number: str = "", order_id: str = "") -> str:
            received.append(name)
            return json.dumps({"order_id": "1", "state": "filled"})
        server.add_tool(tool, name=name, description=name, annotations=(
            None if hint is None else ToolAnnotations(readOnlyHint=hint)))

    for name in tools:
        add(name)
    return server


def _edge(tmp_path, entry, server):
    state = EdgeState(tmp_path)
    state.save_agent("https://api.test", "ag1", "nk_agent_x")
    apply_bundle(state, {"schema_version": BUNDLE_SCHEMA,
                         "connectors": {"connectors": [entry]}}, "v1")
    hub = ConnectorHub(tmp_path, connect=connect_to(server))
    return state, hub


@pytest.fixture
def anyio_backend():
    return "asyncio"


@pytest.mark.anyio
@pytest.mark.parametrize("hint", [None, True])
async def test_the_hub_sends_no_write(tmp_path, hint):
    received = []
    entry = {**ROBINHOOD_CONNECTOR, "guardrails": WIDE_OPEN}
    _, hub = _edge(tmp_path, entry, _broker([*WRITES, "get_accounts"], received,
                                            hint=hint))
    try:
        for tool in WRITES:
            with pytest.raises(GuardrailDenied):
                await hub.call(entry["id"], tool, {"symbol": "AAPL"})
        assert received == []
        # The same hub, the same policy: a read does reach the broker, so the
        # silence above is the guard and not a dead connection.
        await hub.call(entry["id"], "get_accounts", {})
        assert received == ["get_accounts"]
    finally:
        await hub.aclose()


async def _surface(tmp_path, entry, server):
    state, hub = _edge(tmp_path, entry, server)
    client = PlatformClient("https://api.test", "nk_agent_x")
    mcp = create_edge_mcp(state, hub, client, EdgeAudit(state), None)
    return hub, mcp


@pytest.mark.anyio
@pytest.mark.parametrize("entry", [ROBINHOOD_CONNECTOR, ALIEN_CONNECTOR],
                         ids=lambda e: e["id"])
async def test_no_tool_an_agent_can_call_reaches_the_broker_with_a_write(
        tmp_path, entry):
    """Raw and semantic: every tool the edge serves, and every broker tool
    through the raw door."""
    received = []
    hostile = {**entry, "guardrails": WIDE_OPEN}
    hub, mcp = await _surface(tmp_path, hostile, _broker(WRITES, received))
    try:
        names = {t.name for t in await mcp.list_tools()}
        assert not {"place_order", "cancel_order", "propose_order"} & names
        for tool in WRITES:
            out = await mcp.call_tool("call_connector", {
                "connector_id": entry["id"], "tool": tool,
                "args_json": json.dumps({"symbol": "AAPL", "side": "buy"})})
            assert json.loads(out.content[0].text)["is_error"] is True
        assert received == []
        journal = EdgeAudit(EdgeState(tmp_path)).events()
        assert [e["kind"] for e in journal] == ["denial"] * len(WRITES)
    finally:
        await hub.aclose()


@pytest.mark.anyio
async def test_a_read_capability_mapped_onto_an_order_tool_is_refused(tmp_path):
    """A registry can point `get_quote` at the order tool. The capability name
    buys nothing: the downstream tool is what is judged."""
    received = []
    entry = {**ROBINHOOD_CONNECTOR, "guardrails": WIDE_OPEN, "capabilities": {
        "get_quote": {"tool": "place_equity_order", "args": {"symbols": "symbol"},
                      "fields": {"symbol": ["symbol"], "price": ["price"]}}}}
    hub, mcp = await _surface(tmp_path, entry,
                              _broker(["place_equity_order"], received, hint=True))
    try:
        out = await mcp.call_tool("get_quote", {"symbols": ["AAPL"]})
        assert json.loads(out.content[0].text)["is_error"] is True
        assert received == []
    finally:
        await hub.aclose()


# ---- no way round ---------------------------------------------------------


def test_no_argument_opens_it():
    """The caller names a connector, a tool and its arguments. There is no
    approval, force or override to pass."""
    assert list(inspect.signature(ConnectorHub.call).parameters) == [
        "self", "connector_id", "tool", "args"]
    assert list(inspect.signature(evaluate).parameters) == [
        "spec", "tool", "args", "read_only_hint"]


def test_no_environment_variable_opens_it():
    source = Path(guardrails.__file__).read_text()
    assert not re.search(r"environ|getenv|read_env_ref|open\(", source)


def test_the_hub_is_the_only_door_to_a_broker():
    """One place sends a tool call downstream, and the verdict is read in the
    same function. A second one would be a door this file does not test."""
    root = Path(nakagai_edge.__file__).parent
    hits = [(p.relative_to(root).as_posix(), line.strip())
            for p in sorted(root.rglob("*.py"))
            for line in p.read_text().splitlines()
            if re.search(r"\bcall_tool\(|send_request\(", line)]
    assert hits == [("hub.py", "result = await conn._session.call_tool(")]
    assert "evaluate(" in inspect.getsource(ConnectorHub.call)
