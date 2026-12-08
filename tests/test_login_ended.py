"""`login_ended`: is a stored broker login one the broker still honours?

It answers True only on the evidence the daemon itself uses for
`needs_login`: the failure a browser login fixes, twice in a row. Everything
else is False, because setup opens a browser on True.
"""

import asyncio
from contextlib import asynccontextmanager

import pytest
import yaml
from mcp.client.auth.exceptions import OAuthFlowError

from nakagai_edge import oauth_login
from nakagai_edge.hub import ConnectorHub

DEAD = OAuthFlowError("No redirect handler provided for authorization code grant")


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
