"""Edge runtime surface: freshness gate, tool passthrough, hub wiring."""

import asyncio
import contextlib
import json
import logging
import time

import httpx
import pytest

pytest.importorskip("mcp")

from nakagai_edge.config import ConnectorSpec
from nakagai_edge.edge.audit import EdgeAudit
from nakagai_edge.edge.client import EdgeClientError, PlatformClient
from nakagai_edge.edge.runtime import build_hub, create_edge_mcp, freshness_error
from nakagai_edge.edge.state import EdgeState
from nakagai_edge.edge.sync import BUNDLE_SCHEMA, apply_bundle, sync_once
from tests.fixtures.alien_registry import ROBINHOOD_CONNECTOR


class _NoFills:
    """The fill or closed-trades sweep, stubbed out. These tests are about the
    other loops, and a real sweep would dial the hub for history no fixture
    here declares."""

    async def sweep(self):
        return []

pytestmark = pytest.mark.anyio


@pytest.fixture
def anyio_backend():
    return "asyncio"


def _state(tmp_path):
    s = EdgeState(tmp_path)
    s.save_agent("https://api.test", "ag1", "nk_agent_t")
    apply_bundle(s, {"bundle_version": "v1", "schema_version": BUNDLE_SCHEMA,
                     "connectors": {"connectors": []},
                     "signing_public_key": "k"}, "v1")
    return s


class _Reporter:
    """Stub for PortfolioReporter: these tests exercise the freshness gate and
    tool passthrough, not the portfolio path, so a no-op stand-in keeps their
    intent unchanged."""

    async def snapshot_and_push(self):
        return {"connectors": []}


async def test_call_connector_denied_on_stale_policy(tmp_path, monkeypatch):
    state = _state(tmp_path)
    client = PlatformClient("https://api.test", "t",
                            transport=httpx.MockTransport(lambda r: httpx.Response(500)))
    hub = build_hub(state)
    audit = EdgeAudit(state)
    mcp = create_edge_mcp(state, hub, client, audit, _Reporter())
    real = time.time
    monkeypatch.setattr(time, "time", lambda: real() + 1000)  # past 900s TTL
    result = await mcp.call_tool("call_connector",
                                 {"connector_id": "x", "tool": "get_quote"})
    text = result.content[0].text
    assert "policy stale" in text


async def test_status_tool_works_even_stale(tmp_path, monkeypatch):
    state = _state(tmp_path)
    client = PlatformClient("https://api.test", "t",
                            transport=httpx.MockTransport(lambda r: httpx.Response(500)))
    hub = build_hub(state)
    audit = EdgeAudit(state)
    mcp = create_edge_mcp(state, hub, client, audit, _Reporter())
    real = time.time
    monkeypatch.setattr(time, "time", lambda: real() + 1000)
    result = await mcp.call_tool("get_connector_status", {})
    text = result.content[0].text
    doc = json.loads(text)
    assert "connectors" in doc
    assert doc["schema_error"] == ""


async def test_status_tool_carries_the_schema_error(tmp_path):
    """The one tool that answers on stale policy, so it is the one place an
    agent can learn WHY the rest is refusing. `policy_fresh: false` alone reads
    as a network problem; a refused bundle needs the owner, not a retry."""
    state = _state(tmp_path)
    client = PlatformClient(
        "https://api.test", "t",
        transport=httpx.MockTransport(lambda r: httpx.Response(
            200, json={"bundle_version": "v2", "connectors": {"connectors": []}},
            headers={"etag": "v2"})))
    assert sync_once(state, client) is False

    hub = build_hub(state)
    audit = EdgeAudit(state)
    mcp = create_edge_mcp(state, hub, client, audit, _Reporter())
    result = await mcp.call_tool("get_connector_status", {})
    text = result.content[0].text
    doc = json.loads(text)
    assert "upgrade the platform" in doc["schema_error"].lower()
    assert str(BUNDLE_SCHEMA) in doc["schema_error"]


def test_build_hub_exports_agent_token_env(tmp_path, monkeypatch):
    monkeypatch.delenv("NAKAGAI_AGENT_TOKEN", raising=False)
    state = _state(tmp_path)
    hub = build_hub(state)
    import os
    assert os.environ["NAKAGAI_AGENT_TOKEN"] == "nk_agent_t"
    assert hub.root == state.root


def test_freshness_error_is_json_with_is_error(tmp_path):
    doc = json.loads(freshness_error())
    assert doc["is_error"] is True and "policy stale" in doc["error"]


async def test_agent_checkin_forwards_to_the_platform_and_is_not_gated_on_staleness(
        tmp_path, monkeypatch):
    """agent_checkin talks straight to the platform rather than reading cached
    policy, so it must keep working past the freshness TTL that blocks every
    connector tool - the check-in is exactly what would let a reconnecting
    edge prove itself alive."""
    seen = []

    def handler(req):
        seen.append(json.loads(req.content))
        assert req.url.path == "/api/agent/checkin"
        return httpx.Response(200, json={"ok": True, "mandate": {"preset": "advisor"}})

    state = _state(tmp_path)
    client = PlatformClient("https://api.test", "t", transport=httpx.MockTransport(handler))
    hub = build_hub(state)
    audit = EdgeAudit(state)
    mcp = create_edge_mcp(state, hub, client, audit, _Reporter())
    real = time.time
    monkeypatch.setattr(time, "time", lambda: real() + 1000)  # past 900s TTL

    result = await mcp.call_tool("agent_checkin", {
        "status": "scanning", "note": "watching NVDA",
        "account_equity": 100_000.0, "day_pnl": -1_500.0})
    text = result.content[0].text
    doc = json.loads(text)

    assert doc == {"ok": True, "mandate": {"preset": "advisor"}}
    assert seen == [{"status": "scanning", "note": "watching NVDA",
                     "account_equity": 100_000.0, "day_pnl": -1_500.0}]


async def test_agent_checkin_platform_error_returns_is_error_json(tmp_path):
    """The platform being unreachable or rejecting the token comes back as an
    ordinary is_error payload, never a traceback."""
    state = _state(tmp_path)
    client = PlatformClient("https://api.test", "t",
                            transport=httpx.MockTransport(lambda r: httpx.Response(401)))
    hub = build_hub(state)
    audit = EdgeAudit(state)
    mcp = create_edge_mcp(state, hub, client, audit, _Reporter())

    result = await mcp.call_tool("agent_checkin", {"status": "scanning"})
    text = result.content[0].text
    doc = json.loads(text)

    assert doc["is_error"] is True
    assert "revoked" in doc["error"]


async def test_the_edge_serves_no_order_tool_of_its_own(tmp_path):
    """Brokers are read and never written, so the edge's own surface carries
    no tool that places, cancels or decides an order."""
    state = _state(tmp_path)
    client = PlatformClient("https://api.test", "t",
                            transport=httpx.MockTransport(lambda r: httpx.Response(500)))
    hub = build_hub(state)
    audit = EdgeAudit(state)
    mcp = create_edge_mcp(state, hub, client, audit, _Reporter())

    names = {tool.name for tool in await mcp.list_tools()}

    assert names == {
        "call_connector", "list_connector_tools", "list_connectors",
        "get_connector_status", "list_accounts", "get_balance",
        "list_positions", "get_quote", "list_orders",
        "agent_checkin", "list_peers", "claim_message", "send_message",
        "request_peer", "refresh_portfolio"}


async def test_local_chat_tools_are_available_while_policy_is_stale(
        tmp_path, monkeypatch):
    """Chat is direct platform correspondence, never a connector call."""
    seen = []

    def handler(req):
        seen.append((req.method, req.url.path, json.loads(req.content or b"{}")))
        return httpx.Response(200, json={"ok": True, "seq": 17})

    state = _state(tmp_path)
    client = PlatformClient("https://api.test", "t", transport=httpx.MockTransport(handler))
    hub = build_hub(state)
    audit = EdgeAudit(state)
    mcp = create_edge_mcp(state, hub, client, audit, _Reporter())
    real = time.time
    monkeypatch.setattr(time, "time", lambda: real() + 1000)

    result = await mcp.call_tool("list_peers", {})
    assert json.loads(result.content[0].text) == {"ok": True, "seq": 17}
    assert seen == [("GET", "/api/agent/peers", {})]


async def test_chat_tool_schemas_are_linked_and_await_events_is_absent(tmp_path):
    state = _state(tmp_path)
    client = PlatformClient("https://api.test", "t",
                            transport=httpx.MockTransport(lambda r: httpx.Response(200, json={})))
    hub = build_hub(state)
    audit = EdgeAudit(state)
    mcp = create_edge_mcp(state, hub, client, audit, _Reporter())

    tools = {tool.name: tool for tool in await mcp.list_tools()}
    assert {"list_peers", "claim_message", "send_message", "request_peer"} <= tools.keys()
    assert "await_events" not in tools
    assert tools["send_message"].input_schema["required"] == [
        "text", "room_id", "idempotency_key"]
    assert "reply_to_seq" not in tools["send_message"].input_schema["required"]
    assert tools["request_peer"].input_schema["required"] == [
        "agent_ids", "text", "idempotency_key"]


async def test_an_edge_client_error_returns_is_error_json(tmp_path):
    """A hub call that reaches the platform while it is down/429/404 raises
    EdgeClientError from PlatformClient._check. That must be caught by
    _guarded's contract like every other handled exception, not escape past
    call_connector."""
    state = _state(tmp_path)

    class BoomHub:
        def spec(self, connector_id):
            assert connector_id == "demo"
            return ConnectorSpec(id="demo", kind="mcp-http", role="broker")

        async def call(self, connector_id, tool, args, **kw):
            raise EdgeClientError("platform rejected the agent token. Was it revoked?")

    client = PlatformClient("https://api.test", "t",
                            transport=httpx.MockTransport(lambda r: httpx.Response(500)))
    audit = EdgeAudit(state)
    boom_hub = BoomHub()
    mcp = create_edge_mcp(state, boom_hub, client, audit, _Reporter())
    result = await mcp.call_tool("call_connector",
                                 {"connector_id": "demo", "tool": "get_things",
                                  "args_json": "{}"})
    text = result.content[0].text
    doc = json.loads(text)
    assert doc["is_error"] is True
    assert "revoked" in doc["error"]


# ---- the tool schemas the platform cannot fetch for itself ----------------
#
# The platform never dials a broker, so a connector's tool list and JSON
# schemas reach it only if this edge ships them. They ride the connector
# report, not the agent-facing status tools: `list_connectors` is read by an
# agent that pays tokens for every byte, and `list_connector_tools` already
# serves the schemas per connector, on demand.

SPEC = {"id": "demo", "kind": "mcp-http", "role": "broker",
        "url": "https://example.test/mcp/", "enabled": True}

LISTED_TOOL = {
    "name": "get_account",
    "title": "Get account",
    "description": "Balances for one account",
    "inputSchema": {"type": "object",
                    "properties": {"account": {"type": "string"}}},
    "outputSchema": {"type": "object"},
    "annotations": {"readOnlyHint": True},
    "_meta": {"noise": True},
}


def test_to_dict_carries_each_tools_name_description_and_schema(tmp_path):
    from nakagai_edge.hub import Connection
    row = Connection(spec=ConnectorSpec(**SPEC), status="connected",
                     tools=[LISTED_TOOL]).to_dict(root=tmp_path, with_tools=True)
    assert row["tool_count"] == 1
    # Exactly three keys: outputSchema, annotations and _meta are the
    # downstream's business, and shipping them would put bytes on the wire
    # every cycle that nothing upstream reads.
    assert row["tools"] == [{
        "name": "get_account",
        "description": "Balances for one account",
        "inputSchema": {"type": "object",
                        "properties": {"account": {"type": "string"}}}}]


def test_to_dict_leaves_the_schemas_out_unless_they_are_asked_for(tmp_path):
    from nakagai_edge.hub import Connection
    row = Connection(spec=ConnectorSpec(**SPEC), status="connected",
                     tools=[LISTED_TOOL]).to_dict(root=tmp_path)
    assert "tools" not in row and row["tool_count"] == 1


def test_to_dict_of_a_connector_that_never_connected_still_has_a_tool_list(tmp_path):
    from nakagai_edge.hub import Connection
    row = Connection(spec=ConnectorSpec(**SPEC)).to_dict(root=tmp_path, with_tools=True)
    assert row["status"] == "disconnected"
    assert row["tools"] == [] and row["tool_count"] == 0


def test_a_tool_that_publishes_no_description_or_schema_still_reports_both_keys(
        tmp_path):
    # A predictable payload: the platform reads three keys off every entry
    # rather than three keys off some of them.
    from nakagai_edge.hub import Connection
    row = Connection(spec=ConnectorSpec(**SPEC), status="connected",
                     tools=[{"name": "ping"}]).to_dict(root=tmp_path, with_tools=True)
    assert row["tools"] == [{"name": "ping", "description": "", "inputSchema": {}}]


LIVE_BUNDLE = {"bundle_version": "v1", "schema_version": BUNDLE_SCHEMA,
               "connectors": {"connectors": [ROBINHOOD_CONNECTOR]},
               "signing_public_key": "k"}


def _live_connector(tmp_path, handler=None):
    """A hub whose robinhood connector is CONNECTED and has published a schema.

    Nothing is dialed: the Connection is placed by hand in exactly the state a
    successful `_run_connection` leaves behind (status connected, `tools`
    snapshotted from the downstream's list_tools). Without a live one, every
    assertion about the schemas is vacuous: an unconnected connector carries an
    empty tool list, so `inputSchema` is absent from every payload whatever the
    flags say.

    The bundle is synced through `sync_once` rather than `apply_bundle` because
    that is what stamps `fetched_at`, and without a fresh stamp `list_connectors`
    answers the stale-policy refusal instead of a connector list, which is
    another way for these assertions to pass while proving nothing.
    """
    from nakagai_edge.hub import Connection

    def _bundle_only(req):
        if req.url.path == "/api/agent/bundle":
            return httpx.Response(200, json=LIVE_BUNDLE, headers={"etag": "v1"})
        return httpx.Response(404, json={"detail": "?"})

    state = EdgeState(tmp_path)
    state.save_agent("https://api.test", "ag1", "nk_agent_t")
    client = PlatformClient("https://api.test", "t",
                            transport=httpx.MockTransport(handler or _bundle_only))
    assert sync_once(state, client) is True
    hub = build_hub(state)
    hub._conns["robinhood-trading"] = Connection(
        spec=hub.spec("robinhood-trading"), status="connected",
        tools=[LISTED_TOOL])
    return state, client, hub


async def test_a_live_connectors_schemas_reach_the_platform_and_not_the_agent(
        tmp_path):
    """Both halves of the split, asserted off one live connector.

    The platform can NEVER read a broker's schemas for itself, so the syncer's
    call has to carry them. `list_connectors` answers "which broker can be
    asked what" to an agent that pays tokens for every byte, and
    `list_connector_tools` already serves the schemas per connector on demand,
    so the same call must not carry them there.
    """
    state, client, hub = _live_connector(tmp_path)
    audit = EdgeAudit(state)
    mcp = create_edge_mcp(state, hub, client, audit, _Reporter())

    reported = hub.status(with_tools=True)["connectors"]
    row = next(c for c in reported if c["id"] == "robinhood-trading")
    assert row["status"] == "connected"
    assert row["tools"] == [{"name": "get_account",
                             "description": "Balances for one account",
                             "inputSchema": LISTED_TOOL["inputSchema"]}]

    for tool in ("list_connectors", "get_connector_status"):
        result = await mcp.call_tool(tool, {})
        text = result.content[0].text
        # The connector itself must be in the answer, or this proves nothing:
        # a stale-policy refusal carries no schemas either.
        assert "robinhood-trading" in text, f"{tool} never answered"
        assert "inputSchema" not in text, f"{tool} shipped downstream schemas"
        assert "get_account" not in text, f"{tool} shipped downstream tool names"


async def test_the_syncer_ships_a_live_connectors_schemas_upstream(
        tmp_path, monkeypatch):
    """The one path that carries a broker's schemas off this machine.

    Everything else in this file proves the hub CAN produce them. This proves
    the loop actually asks: the platform has no other source, so a syncer that
    stopped passing `with_tools` would leave the capability-map derivation with
    nothing to read, and nothing anywhere would go red.
    """
    import nakagai_edge.edge.runtime as runtime
    monkeypatch.setattr(runtime, "SYNC_INTERVAL_S", 0.01)
    seen = []

    def handler(req):
        if req.url.path == "/api/agent/connectors":
            seen.append(json.loads(req.content)["connectors"])
            return httpx.Response(200, json={"ok": True, "connectors": 1})
        if req.url.path == "/api/agent/bundle":
            return httpx.Response(200, json=LIVE_BUNDLE, headers={"etag": "v1"})
        return httpx.Response(404, json={"detail": "?"})

    state, client, hub = _live_connector(tmp_path, handler)
    tasks = await runtime._loops(state, hub, client, _Reporter(), _NoFills(),
                                 _NoFills())
    for _ in range(200):
        if seen:
            break
        await asyncio.sleep(0.01)
    for t in tasks:
        t.cancel()
    for t in tasks:
        with contextlib.suppress(asyncio.CancelledError):
            await t

    assert seen, "the syncer never reported connector status"
    row = next(c for c in seen[0] if c["id"] == "robinhood-trading")
    assert row["tools"] == [{"name": "get_account",
                             "description": "Balances for one account",
                             "inputSchema": LISTED_TOOL["inputSchema"]}]
    await hub.aclose()


def test_status_carries_the_flag_to_every_row_it_builds(tmp_path):
    """`with_tools` is a property of the call, not of one branch inside it: a
    registered connector with no live Connection object gets the same treatment
    as one that has it. The client decides what to SAY about a connector that
    is not connected; the hub reports uniformly."""
    _, _, hub = _live_connector(tmp_path)
    hub._conns.clear()      # registered, never dialed: the placeholder branch
    rows = hub.status(with_tools=True)["connectors"]
    assert [r["status"] for r in rows] == ["disconnected"]
    assert rows[0]["tools"] == []


async def test_the_syncer_survives_a_report_that_raises(tmp_path, monkeypatch, caplog):
    """The connector report is best-effort and the syncer runs forever: one
    uncaught exception out of it would kill every later sync too, not just
    this cycle's report. The schema guard runs inside that call, so it must
    not become a new way for the loop to die."""
    import nakagai_edge.edge.runtime as runtime
    monkeypatch.setattr(runtime, "SYNC_INTERVAL_S", 0.01)
    state = _state(tmp_path)
    calls = {"bundle": 0, "report": 0}

    def handler(req):
        if req.url.path == "/api/agent/bundle":
            calls["bundle"] += 1
            return httpx.Response(200, json={"bundle_version": "v1",
                                             "schema_version": BUNDLE_SCHEMA,
                                             "connectors": {"connectors": []},
                                             "signing_public_key": "k"},
                                  headers={"etag": "v1"})
        return httpx.Response(404, json={"detail": "?"})

    client = PlatformClient("https://api.test", "t",
                            transport=httpx.MockTransport(handler))

    def boom(connectors):
        calls["report"] += 1
        raise RuntimeError("the schema guard blew up")

    client.report_connectors = boom
    hub = build_hub(state)

    caplog.set_level(logging.WARNING, logger="nakagai.edge")
    tasks = await runtime._loops(state, hub, client, _Reporter(), _NoFills(),
                                 _NoFills())
    for _ in range(200):
        if calls["report"] >= 2:
            break
        await asyncio.sleep(0.01)
    for t in tasks:
        t.cancel()
    for t in tasks:
        with contextlib.suppress(asyncio.CancelledError):
            await t

    assert calls["report"] >= 2, "the loop died on the first raising report"
    assert calls["bundle"] >= 2, "sync_once stopped running too, not just the report"
    assert any("connector" in r.message.lower() for r in caplog.records)
    await hub.aclose()


async def test_the_audit_journal_never_leaves_the_machine(tmp_path, monkeypatch):
    """The audit journal is local-only: with an event already recorded, the
    running loops make no request to the retired audit ingest route, and the
    event stays readable in the journal."""
    import nakagai_edge.edge.runtime as runtime
    monkeypatch.setattr(runtime, "SYNC_INTERVAL_S", 0.01)
    state = _state(tmp_path)
    paths = []

    def handler(req):
        paths.append(req.url.path)
        if req.url.path == "/api/agent/bundle":
            return httpx.Response(200, json={"bundle_version": "v1",
                                             "schema_version": BUNDLE_SCHEMA,
                                             "connectors": {"connectors": []},
                                             "signing_public_key": "k"},
                                  headers={"etag": "v1"})
        return httpx.Response(404, json={"detail": "?"})

    client = PlatformClient("https://api.test", "t",
                            transport=httpx.MockTransport(handler))
    hub = build_hub(state)
    audit = EdgeAudit(state)
    audit.record("call", "robinhood-trading", "get_account", {"ok": True})

    tasks = await runtime._loops(state, hub, client, _Reporter(), _NoFills(),
                                 _NoFills())
    for _ in range(200):
        if paths.count("/api/agent/bundle") >= 3:
            break
        await asyncio.sleep(0.01)
    for t in tasks:
        t.cancel()
    for t in tasks:
        with contextlib.suppress(asyncio.CancelledError):
            await t

    assert paths.count("/api/agent/bundle") >= 3, "the loops never ran"
    assert "/api/agent/audit" not in paths
    assert [e["kind"] for e in audit.events()] == ["call"]
    await hub.aclose()
