"""Which accounts a read may name. Account refusals name no other account."""

from nakagai_edge.config import ConnectorSpec
from nakagai_edge.guardrails import evaluate


def spec(role="broker", **accounts):
    return ConnectorSpec(id="broker", kind="mcp-http", role=role, url="https://x.test/mcp",
                         enabled=True, guardrails={"read_only_tools": ["get_*"],
                                                   "allow_writes": True, "accounts": accounts})


def test_a_refused_account_names_only_itself_and_the_connector():
    v = evaluate(spec(allow=["000000001"], read=["0AA00002"]), "get_portfolio",
                 {"account_number": "999"})
    assert v.decision == "deny"
    assert "'999'" in v.reason and "'broker'" in v.reason
    assert "000000001" not in v.reason and "0AA00002" not in v.reason


def test_a_broker_with_no_confirmed_account_still_reads_every_account():
    assert evaluate(spec(), "get_portfolio", {"account_number": "000000001"}).decision == "allow"
