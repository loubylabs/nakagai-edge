"""`nakagai-edge update`: one word for "get the new release and serve it".

The owner starts it; the edge never does. Every refusal happens before
anything on disk changes, because the worst outcome is new code installed and
the old code still serving with nobody told.
"""

import json
import os
import socket
import sys
from types import SimpleNamespace

import pytest

from nakagai_edge.cli import main
from nakagai_edge.edge import service
from nakagai_edge.edge.state import EdgeState

TOOL = "/Users/x/.local/share/uv/tools/nakagai-edge"


@pytest.fixture
def root(tmp_path, monkeypatch):
    monkeypatch.setenv("NAKAGAI_EDGE_ROOT", str(tmp_path))
    monkeypatch.setattr("nakagai_edge.edge.daemon.DEFAULT_PORT", 1)
    monkeypatch.setattr(sys, "prefix", TOOL)
    monkeypatch.setattr("shutil.which", lambda name: f"/bin/{name}")
    # No login service: a unit the manager does not have.
    svc = service.Service(platform="darwin", home=tmp_path / "home", uid=501,
                          user="x", runner=lambda cmd: (113, ""))
    monkeypatch.setattr(service.Service, "here", classmethod(lambda cls: svc))
    return tmp_path


@pytest.fixture
def ran(monkeypatch):
    """Every subprocess `update` starts, in order. `rcs` sets the exit code
    by position; a missing entry is success."""
    calls, rcs = [], {}

    def fake_run(cmd, **kw):
        calls.append(list(cmd))
        return SimpleNamespace(returncode=rcs.get(len(calls) - 1, 0))

    monkeypatch.setattr("subprocess.run", fake_run)
    calls_ns = SimpleNamespace(calls=calls, rcs=rcs)
    return calls_ns


def _index(monkeypatch, version):
    monkeypatch.setattr("nakagai_edge.edge.freshness.latest_release",
                        lambda **kw: version)


def _listener():
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    # Nothing accepts here, so each probe stays in the backlog. A test that
    # runs the command twice needs room for both.
    s.listen(16)
    return s, s.getsockname()[1]


def _pidfile(state, *, pid, port):
    state.pid_path.parent.mkdir(parents=True, exist_ok=True)
    state.pid_path.write_text(json.dumps(
        {"pid": pid, "port": port, "started_at": 1.0, "version": "0.2.1"}))


def _armed(state):
    state.supervised_path.parent.mkdir(parents=True, exist_ok=True)
    state.supervised_path.write_text(json.dumps({"p1": {
        "position_id": "p1", "symbol": "AAPL", "quantity": 120,
        "stop_price": 224.10, "state": "armed", "blocked": ""}}))


def test_another_install_shape_is_told_its_own_line(root, ran, monkeypatch, capsys):
    """Only the durable uv tool is upgraded for the owner. A project venv or a
    pip install belongs to something else on the machine."""
    monkeypatch.setattr(sys, "prefix", "/usr")
    _index(monkeypatch, "9.9.9")
    assert main(["update"]) == 2
    assert ran.calls == []
    assert "pip install -U nakagai-edge" in capsys.readouterr().err


def test_a_silent_index_changes_nothing(root, ran, monkeypatch, capsys):
    """"Nobody answered" is not "you are current"."""
    _index(monkeypatch, None)
    assert main(["update"]) == 1
    assert ran.calls == []
    assert "did not answer" in capsys.readouterr().err


def test_the_newest_release_is_left_alone(root, ran, monkeypatch, capsys):
    from nakagai_edge.identity import package_version
    _index(monkeypatch, package_version())
    assert main(["update"]) == 0
    assert ran.calls == []
    assert "newest" in capsys.readouterr().out


def test_with_no_edge_running_it_upgrades_and_starts_nothing(
        root, ran, monkeypatch, capsys):
    _index(monkeypatch, "9.9.9")
    assert main(["update"]) == 0
    assert ran.calls == [["/bin/uv", "tool", "upgrade", "nakagai-edge"]]
    assert "no edge was running" in capsys.readouterr().out


def test_a_running_edge_is_upgraded_then_restarted_by_the_new_code(
        root, ran, monkeypatch):
    """The restart is a fresh process, so the code that restarts is the code
    that was just installed, never this process's older imports."""
    _index(monkeypatch, "9.9.9")
    monkeypatch.setattr("nakagai_edge.edge.daemon.relaunch_argv0",
                        lambda: "/x/bin/nakagai-edge")
    sock, port = _listener()
    try:
        _pidfile(EdgeState(root), pid=os.getpid(), port=port)
        assert main(["update"]) == 0
    finally:
        sock.close()
    assert ran.calls == [["/bin/uv", "tool", "upgrade", "nakagai-edge"],
                         ["/x/bin/nakagai-edge", "restart"]]


def test_an_armed_brake_refuses_before_anything_is_installed(
        root, ran, monkeypatch, capsys):
    _index(monkeypatch, "9.9.9")
    monkeypatch.setattr("nakagai_edge.edge.daemon.relaunch_argv0",
                        lambda: "/x/bin/nakagai-edge")
    sock, port = _listener()
    try:
        state = EdgeState(root)
        _pidfile(state, pid=os.getpid(), port=port)
        _armed(state)
        assert main(["update"]) == 3
        assert ran.calls == []
        err = capsys.readouterr().err
        assert "AAPL" in err
        assert "nakagai-edge update --force" in err

        assert main(["update", "--force"]) == 0
    finally:
        sock.close()
    assert ran.calls == [["/bin/uv", "tool", "upgrade", "nakagai-edge"],
                         ["/x/bin/nakagai-edge", "restart", "--force"]]


def test_a_port_it_cannot_claim_refuses_before_anything_is_installed(
        root, ran, monkeypatch, capsys):
    """`restart` would refuse this afterwards, with the new code already on
    disk and the old process still serving."""
    _index(monkeypatch, "9.9.9")
    sock, port = _listener()
    try:
        _pidfile(EdgeState(root), pid=2**22, port=port)
        assert main(["update"]) == 2
    finally:
        sock.close()
    assert ran.calls == []
    assert "by hand" in capsys.readouterr().err


def test_a_failed_upgrade_restarts_nothing(root, ran, monkeypatch, capsys):
    _index(monkeypatch, "9.9.9")
    ran.rcs[0] = 7
    sock, port = _listener()
    try:
        _pidfile(EdgeState(root), pid=os.getpid(), port=port)
        assert main(["update"]) == 7
    finally:
        sock.close()
    assert ran.calls == [["/bin/uv", "tool", "upgrade", "nakagai-edge"]]
    assert "still" in capsys.readouterr().err


def test_a_failed_restart_says_the_old_code_still_serves(
        root, ran, monkeypatch, capsys):
    _index(monkeypatch, "9.9.9")
    monkeypatch.setattr("nakagai_edge.edge.daemon.relaunch_argv0",
                        lambda: "/x/bin/nakagai-edge")
    ran.rcs[1] = 5
    sock, port = _listener()
    try:
        _pidfile(EdgeState(root), pid=os.getpid(), port=port)
        assert main(["update"]) == 5
    finally:
        sock.close()
    assert "nakagai-edge restart" in capsys.readouterr().err


def test_without_uv_nothing_runs(root, ran, monkeypatch, capsys):
    _index(monkeypatch, "9.9.9")
    monkeypatch.setattr("shutil.which", lambda name: None)
    assert main(["update"]) == 2
    assert ran.calls == []
    assert "uv" in capsys.readouterr().err


def test_status_names_the_one_word_on_the_uv_tool(root, monkeypatch, capsys):
    _index(monkeypatch, "9.9.9")
    assert main(["status"]) == 0
    err = capsys.readouterr().err
    assert "run:     nakagai-edge update" in err
    assert "then:" not in err
