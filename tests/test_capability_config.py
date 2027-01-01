import re
from pathlib import Path

import pytest
import yaml

from nakagai_edge.capability import CAPABILITIES, CapabilityError, resolve
from nakagai_edge.config import ConnectorSpec, load_specs
from tests.fixtures.alien_registry import ALIEN_CONNECTOR, ROBINHOOD_CONNECTOR

BASE = {"id": "demo", "kind": "mcp-http", "role": "broker",
        "url": "https://example.test/mcp/", "enabled": True}

def test_a_connector_parses_its_capability_map():
    spec = ConnectorSpec(**BASE, capabilities={
        "get_balance": {"tool": "get_portfolio",
                        "args": {"account": "account_number"},
                        "fields": {"equity": ["data.total_value"]}}})
    cap = spec.capability("get_balance")
    assert cap.tool == "get_portfolio"
    assert cap.fields["equity"] == ["data.total_value"]


def test_an_unknown_capability_name_is_rejected_at_parse_time():
    with pytest.raises(ValueError, match="get_horoscope"):
        ConnectorSpec(**BASE, capabilities={"get_horoscope": {"tool": "x"}})


def test_a_position_map_with_no_symbol_path_is_rejected_at_parse_time():
    # read_partial skips the required check on purpose, so without a `symbol`
    # path the sweep produces rows nothing can name. Nothing downstream catches
    # it, so parse time is the only place it can be caught.
    with pytest.raises(ValueError, match="demo.*list_positions.*symbol"):
        ConnectorSpec(**BASE, capabilities={
            "list_positions": {"tool": "holdings",
                               "items": ["holdings"],
                               "fields": {"quantity": ["qty"]}}})


def test_a_position_map_with_no_quantity_path_is_rejected_at_parse_time():
    with pytest.raises(ValueError, match="demo.*list_positions.*quantity"):
        ConnectorSpec(**BASE, capabilities={
            "list_positions": {"tool": "holdings",
                               "items": ["holdings"],
                               "fields": {"symbol": ["ticker"]}}})


def test_a_map_declaring_no_fields_at_all_is_rejected():
    # The likeliest shape of the mistake: `fields` forgotten entirely, which
    # today reads as a capability that is present and mapped.
    with pytest.raises(ValueError, match="demo.*get_balance.*equity"):
        ConnectorSpec(**BASE, capabilities={"get_balance": {"tool": "balances"}})


def test_a_map_declaring_every_required_field_parses():
    spec = ConnectorSpec(**BASE, capabilities={
        "list_positions": {"tool": "holdings", "items": ["holdings"],
                           "fields": {"symbol": ["ticker"], "quantity": ["qty"]}}})
    assert spec.capability("list_positions").fields["symbol"] == ["ticker"]


@pytest.mark.parametrize("stale", [
    {"tool": "submit", "args": {"symbol": "ticker"}},
    {"tool": "submit", "args": {}, "market_args": {"type": "market"}},
    {},
    None,
])
@pytest.mark.parametrize("name", ["place_order", "cancel_order"])
def test_a_stale_order_map_is_ignored_whatever_its_shape(name, stale):
    """The platform may still name an order capability this edge no longer has.
    Refusing the entry would take every read on that broker down with it."""
    spec = ConnectorSpec(**BASE, capabilities={
        name: stale,
        "get_balance": {"tool": "balances", "fields": {"equity": ["e"]}}})
    assert spec.capability_names == ["get_balance"]
    with pytest.raises(CapabilityError):
        spec.capability(name)


def test_both_shipped_fixture_connectors_map_every_field_they_need():
    # These two are what every migrated path is tested against. If either had
    # a hole, the validator would be describing a rule the fixtures break.
    specs = load_specs({"connectors": [ALIEN_CONNECTOR, ROBINHOOD_CONNECTOR]})
    assert sorted(specs) == ["alien-broker", "robinhood-trading"]
    for spec in specs.values():
        for name, cap in spec.capabilities.items():
            assert set(CAPABILITIES[name].required) <= set(cap.fields)


def test_the_readme_registry_example_parses_and_resolves_as_written():
    """The README's own map is executed, not just read.

    It is printed under "adding a broker is data, not code", which is an
    invitation to copy it, so an example that no longer parses teaches the
    exact misconfiguration the validator above exists to refuse. Pinned here
    rather than proofread, because prose drifts and a test does not.
    """
    readme = (Path(__file__).resolve().parents[1] / "README.md").read_text()
    blocks = re.findall(r"```yaml\n(.*?)```", readme, re.DOTALL)
    entries = [e for b in blocks for e in (yaml.safe_load(b) or [])
               if isinstance(e, dict) and "capabilities" in e]
    assert len(entries) == 1, "the README should show exactly one registry map"

    spec = load_specs({"connectors": entries})["alien-broker"]
    assert resolve("list_orders", spec.capability("list_orders"),
                   {"account": "AL-1", "status": "open"}) == (
        "orders", {"acct": "AL-1", "state": "open"})


def test_an_unmapped_capability_refuses_and_names_the_connector():
    spec = ConnectorSpec(**BASE)
    with pytest.raises(CapabilityError, match="demo.*get_balance"):
        spec.capability("get_balance")


def test_the_account_key_defaults_from_the_guardrail_arg_names():
    spec = ConnectorSpec(**BASE, capabilities={
        "list_positions": {"tool": "get_equity_positions",
                           "items": ["data.positions"],
                           "fields": {"symbol": ["symbol"],
                                      "quantity": ["quantity"]}}})
    assert spec.capability("list_positions").args["account"] == "account_number"


def test_an_explicit_account_key_wins_over_the_default():
    spec = ConnectorSpec(**BASE, guardrails={"accounts": {"arg_names": ["acct"]}},
                         capabilities={
        "list_positions": {"tool": "positions", "args": {"account": "account_id"},
                           "items": ["positions"],
                           "fields": {"symbol": ["sym"], "quantity": ["qty"]}}})
    assert spec.capability("list_positions").args["account"] == "account_id"


def test_capability_names_are_reported_for_the_agent():
    spec = ConnectorSpec(**BASE, capabilities={
        "get_balance": {"tool": "get_portfolio",
                        "fields": {"equity": ["equity"]}}})
    assert spec.capability_names == ["get_balance"]


def test_load_specs_carries_capabilities_through_the_registry():
    specs = load_specs({"connectors": [
        {**BASE, "capabilities": {"get_quote": {
            "tool": "get_quotes", "args": {"symbols": "symbols"},
            "items": ["data.quotes"],
            "fields": {"symbol": ["symbol"], "price": ["last_trade_price"]}}}}]})
    assert specs["demo"].capability("get_quote").tool == "get_quotes"


def test_a_capability_that_takes_no_account_gets_no_account_key():
    spec = ConnectorSpec(**BASE, capabilities={
        "list_accounts": {"tool": "get_accounts",
                          "items": ["data.accounts"],
                          "fields": {"account": ["account_number"]}}})
    assert "account" not in spec.capability("list_accounts").args


def test_two_specs_sharing_a_capability_object_each_get_their_own_account_key():
    from nakagai_edge.capability import Capability
    shared = Capability(tool="get_equity_positions",
                        items=["data.positions"],
                        fields={"symbol": ["symbol"], "quantity": ["quantity"]})
    first = ConnectorSpec(**BASE, capabilities={"list_positions": shared})
    second = ConnectorSpec(**{**BASE, "id": "other"},
                           guardrails={"accounts": {"arg_names": ["acct"]}},
                           capabilities={"list_positions": shared})
    assert first.capability("list_positions").args["account"] == "account_number"
    assert second.capability("list_positions").args["account"] == "acct"
