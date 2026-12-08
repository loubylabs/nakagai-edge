"""`login_ended`: is a stored broker login one the broker still honours?

It answers True only on the evidence the daemon itself uses for
`needs_login`: the failure a browser login fixes, twice in a row. Everything
else is False, because setup opens a browser on True.
"""

import asyncio
import json
from contextlib import asynccontextmanager

import pytest
import yaml
from mcp.client.auth.exceptions import OAuthFlowError

from nakagai_edge import oauth_login
from nakagai_edge.hub import ConnectorHub

DEAD = OAuthFlowError("No redirect handler provided for authorization code grant")


# Bound at import, before conftest's autouse fixture swaps the name out, so
# the wrapper setup really calls is the thing under test below.
from nakagai_edge.cli import _broker_login_ended as real_broker_login_ended  # noqa: E402


@pytest.fixture(autouse=True)
def no_pause(monkeypatch):
    monkeypatch.setattr(oauth_login, "PROBE_PAUSE_S", 0)


@pytest.fixture
def root(tmp_path):
    (tmp_path / "config").mkdir()
    (tmp_path / "config" / "connectors.yaml").write_text(yaml.safe_dump(
        {"connectors": [{"id": "rh", "kind": "mcp-http", "role": "broker",
                         "enabled": True, "url": "https://rh.test/mcp/",
                         "auth": {"mode": "oauth"}}]}))
    return tmp_path


def _connects(monkeypatch, outcomes):
    """Each connect takes the next outcome: an exception to raise, a number
    of seconds to hang, or None to succeed. Returns the attempts made."""
    attempts = []

    async def fake_connect(self, spec):
        @asynccontextmanager
        async def _open():
            outcome = outcomes[len(attempts)]
            attempts.append(spec.id)
            if isinstance(outcome, BaseException):
                raise outcome
            if outcome:
                await asyncio.sleep(outcome)
            yield object()
        return _open()

    monkeypatch.setattr(ConnectorHub, "_default_connect", fake_connect)
    return attempts


def _ended(root):
    return asyncio.run(oauth_login.login_ended(root, "rh"))


def test_two_refusals_in_a_row_are_an_ended_login(root, monkeypatch):
    attempts = _connects(monkeypatch, [DEAD, ExceptionGroup("tg", [DEAD])])
    assert _ended(root) is True
    assert attempts == ["rh", "rh"]


def test_a_login_that_connects_is_left_alone(root, monkeypatch):
    attempts = _connects(monkeypatch, [None])
    assert _ended(root) is False
    assert attempts == ["rh"]


def test_one_refusal_then_a_connect_is_a_bad_minute_not_an_ended_login(
        root, monkeypatch):
    """A token endpoint that answers 5xx once makes the SDK drop its tokens
    in memory; the next connect reloads them from disk and recovers."""
    _connects(monkeypatch, [DEAD, None])
    assert _ended(root) is False


def test_no_network_is_not_an_ended_login(root, monkeypatch):
    attempts = _connects(monkeypatch, [ConnectionError("no route")])
    assert _ended(root) is False
    assert attempts == ["rh"]


def test_a_broker_that_hangs_is_not_an_ended_login(root, monkeypatch):
    monkeypatch.setattr(oauth_login, "PROBE_TIMEOUT_S", 0.05)
    _connects(monkeypatch, [5])
    assert _ended(root) is False


def test_a_connector_the_registry_lacks_is_not_an_ended_login(root):
    assert asyncio.run(oauth_login.login_ended(root, "gone")) is False


# ---- what setup calls: ask a running edge, try only with nothing serving ---

def _mark(root, at):
    tokens = root / "secrets" / "tokens"
    tokens.mkdir(parents=True, exist_ok=True)
    (tokens / "rh.login-failed.json").write_text(json.dumps({"at": at}))


def _login_file(root, login_at=None):
    tokens = root / "secrets" / "tokens"
    tokens.mkdir(parents=True, exist_ok=True)
    doc = {"tokens": {"access_token": "x"}}
    if login_at is not None:
        doc["login_at"] = login_at
    (tokens / "rh.json").write_text(json.dumps(doc))


def _serving(monkeypatch, edge=object(), reason=""):
    monkeypatch.setattr("nakagai_edge.edge.daemon.find_running",
                        lambda state: (edge, reason))


@pytest.fixture
def probes(monkeypatch):
    """Every try of the tokens setup makes itself. A list, asserted on: the
    wrapper swallows any exception a probe raises, so a probe that only
    raised would pass every "must not probe" test."""
    made = []

    async def recorded(root, connector_id):
        made.append(connector_id)
        return True

    monkeypatch.setattr(oauth_login, "login_ended", recorded)
    return made


def test_a_running_edge_is_asked_never_raced(root, monkeypatch, probes):
    """A second client refreshing the tokens under a running daemon can cost
    it a call, or the login itself where a broker revokes a reused refresh
    token. The daemon has tried them already; its mark is the answer."""
    from nakagai_edge.edge.state import EdgeState
    _serving(monkeypatch)
    _login_file(root, login_at=100.0)

    assert real_broker_login_ended(EdgeState(root), "rh") is False
    _mark(root, at=200.0)
    assert real_broker_login_ended(EdgeState(root), "rh") is True
    # `nakagai-edge login` since the mark: the daemon has not cleared it yet,
    # and the login is new all the same.
    _login_file(root, login_at=300.0)
    assert real_broker_login_ended(EdgeState(root), "rh") is False
    assert probes == []


def test_a_mark_with_no_login_on_record_is_an_ended_login(
        root, monkeypatch, probes):
    """A 0.9.0 token file carries no login time."""
    from nakagai_edge.edge.state import EdgeState
    _serving(monkeypatch)
    _login_file(root)
    _mark(root, at=200.0)
    assert real_broker_login_ended(EdgeState(root), "rh") is True
    assert probes == []


def test_a_port_it_cannot_claim_is_treated_as_a_running_edge(
        root, monkeypatch, probes):
    from nakagai_edge.edge.state import EdgeState
    _serving(monkeypatch, edge=None, reason="something is serving")
    assert real_broker_login_ended(EdgeState(root), "rh") is False
    assert probes == []


def test_a_loaded_login_service_with_nothing_on_the_port_is_not_raced(
        root, monkeypatch, probes):
    """The manager may be about to relaunch it, and the daemon dials the
    broker before its port answers."""
    from types import SimpleNamespace

    from nakagai_edge.edge import service
    from nakagai_edge.edge.state import EdgeState
    _serving(monkeypatch, edge=None)
    svc = SimpleNamespace(
        installed=lambda: True,
        installed_config=lambda: {"argv0": "/x", "port": 8330,
                                  "root": str(root.absolute())})
    monkeypatch.setattr(service.Service, "here", classmethod(lambda cls: svc))
    assert real_broker_login_ended(EdgeState(root), "rh") is False
    assert probes == []


def test_with_nothing_serving_setup_tries_the_tokens_itself(root, monkeypatch):
    from nakagai_edge.edge.state import EdgeState
    _serving(monkeypatch, edge=None)
    _connects(monkeypatch, [DEAD, DEAD])
    assert real_broker_login_ended(EdgeState(root), "rh") is True


def test_a_probe_that_breaks_is_no_verdict_and_logging_comes_back(
        root, monkeypatch):
    import logging

    from nakagai_edge.edge.state import EdgeState
    _serving(monkeypatch, edge=None)

    async def boom(root, connector_id):
        raise RuntimeError("the probe itself broke")

    monkeypatch.setattr(oauth_login, "login_ended", boom)
    before = logging.root.manager.disable
    assert real_broker_login_ended(EdgeState(root), "rh") is False
    assert logging.root.manager.disable == before
