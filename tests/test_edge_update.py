"""`nakagai-edge update`: one word for "get the new release and serve it".

The owner starts it; the edge never does. Every refusal happens before
anything on disk changes, because the worst outcome is new code installed and
the old code still serving with nobody told. Success is claimed only after
the edge that came back says it runs the new version.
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
from nakagai_edge.identity import package_version

TOOL = "/Users/x/.local/share/uv/tools/nakagai-edge"
EXE = "/x/bin/nakagai-edge"
UV = ["/bin/uv", "tool", "upgrade", "nakagai-edge"]
ASK = [EXE, "--version"]
RESTART = [EXE, "restart"]


@pytest.fixture
def root(tmp_path, monkeypatch):
    monkeypatch.setenv("NAKAGAI_EDGE_ROOT", str(tmp_path))
    monkeypatch.setattr("nakagai_edge.edge.daemon.DEFAULT_PORT", 1)
    monkeypatch.setattr("nakagai_edge.edge.daemon.relaunch_argv0", lambda: EXE)
    monkeypatch.setattr(sys, "prefix", TOOL)
    monkeypatch.setattr("shutil.which", lambda name: f"/bin/{name}")
    # No login service: a unit the manager does not have.
    svc = service.Service(platform="darwin", home=tmp_path / "home", uid=501,
                          user="x", runner=lambda cmd: (113, ""))
    monkeypatch.setattr(service.Service, "here", classmethod(lambda cls: svc))
    return tmp_path


@pytest.fixture
def ran(monkeypatch):
    """Every subprocess `update` starts, in order.

    `rcs` sets an exit code by position (a missing entry is success),
    `version` is what the install answers to `--version` after the upgrade,
    and `on_restart` stands in for the new daemon coming up.
    """
    box = SimpleNamespace(calls=[], rcs={}, version="9.9.9",
                          on_restart=lambda: None)

    def fake_run(cmd, **kw):
        box.calls.append(list(cmd))
        rc = box.rcs.get(len(box.calls) - 1, 0)
        if cmd[1:2] == ["restart"] and rc == 0:
            box.on_restart()
        return SimpleNamespace(returncode=rc, stdout=box.version + "\n")

    monkeypatch.setattr("subprocess.run", fake_run)
    return box


def _index(monkeypatch, version):
    monkeypatch.setattr("nakagai_edge.edge.freshness.latest_release",
                        lambda **kw: version)


def _listener():
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    # Nothing accepts here, so each probe stays in the backlog. A test that
    # runs the command twice needs room for every probe.
    s.listen(32)
    return s, s.getsockname()[1]


def _pidfile(state, *, port, version="0.2.1", pid=None):
    state.pid_path.parent.mkdir(parents=True, exist_ok=True)
    state.pid_path.write_text(json.dumps(
        {"pid": os.getpid() if pid is None else pid, "port": port,
         "started_at": 1.0, "version": version}))


def _armed(state):
    state.supervised_path.parent.mkdir(parents=True, exist_ok=True)
    state.supervised_path.write_text(json.dumps({"p1": {
        "position_id": "p1", "symbol": "AAPL", "quantity": 120,
        "stop_price": 224.10, "state": "armed", "blocked": ""}}))


@pytest.fixture
def serving(root, ran):
    """An edge this root can prove is its own, on an old version. A restart
    that succeeds brings it back on 9.9.9."""
    sock, port = _listener()
    state = EdgeState(root)
    _pidfile(state, port=port)
    ran.on_restart = lambda: _pidfile(state, port=port, version="9.9.9")
    yield SimpleNamespace(state=state, port=port)
    sock.close()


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
    _index(monkeypatch, package_version())
    assert main(["update"]) == 0
    assert ran.calls == []
    assert "newest" in capsys.readouterr().out


def test_with_no_edge_running_it_upgrades_and_starts_nothing(
        root, ran, monkeypatch, capsys):
    _index(monkeypatch, "9.9.9")
    assert main(["update"]) == 0
    assert ran.calls == [UV, ASK]
    assert "no edge was running" in capsys.readouterr().out


def test_a_running_edge_is_upgraded_then_restarted_by_the_new_code(
        serving, ran, monkeypatch, capsys):
    """The restart is a fresh process, so the code that restarts is the code
    that was just installed, never this process's older imports."""
    _index(monkeypatch, "9.9.9")
    assert main(["update"]) == 0
    assert ran.calls == [UV, ASK, RESTART]
    assert "9.9.9 is serving" in capsys.readouterr().out


def test_a_daemon_behind_a_current_install_is_restarted_not_called_newest(
        serving, ran, monkeypatch, capsys):
    """The tool was upgraded by hand and nothing restarted the daemon. The
    install reads as current; the daemon's own version does not."""
    _index(monkeypatch, package_version())
    ran.on_restart = lambda: _pidfile(serving.state, port=serving.port,
                                      version=package_version())
    assert main(["update"]) == 0
    assert ran.calls == [RESTART]
    assert "newest" not in capsys.readouterr().out


def test_an_upgrade_that_upgraded_nothing_restarts_nothing(
        serving, ran, monkeypatch, capsys):
    """uv exits 0 on an install pinned to a version. The brake watch is not
    cut for that, and nothing is called installed that is not."""
    _index(monkeypatch, "9.9.9")
    ran.version = package_version()
    assert main(["update"]) == 1
    assert ran.calls == [UV, ASK]
    err = capsys.readouterr().err
    assert "nothing was restarted" in err
    assert "uv tool install --upgrade nakagai-edge" in err


def test_an_edge_that_comes_back_on_old_code_is_not_a_success(
        serving, ran, monkeypatch, capsys):
    """A login service written from another install relaunches that install.
    The restart reports success; the version that came back is the proof."""
    _index(monkeypatch, "9.9.9")
    ran.on_restart = lambda: None
    assert main(["update"]) == 1
    assert ran.calls == [UV, ASK, RESTART]
    err = capsys.readouterr().err
    assert "0.2.1, not 9.9.9" in err
    assert "nakagai-edge service install" in err


def test_a_login_service_with_no_edge_up_is_started_on_the_new_code(
        root, ran, monkeypatch):
    _index(monkeypatch, "9.9.9")
    svc = SimpleNamespace(
        installed=lambda: True,
        installed_config=lambda: {"argv0": EXE, "port": 1, "root": str(root)})
    monkeypatch.setattr(service.Service, "here", classmethod(lambda cls: svc))
    sock, port = _listener()
    try:
        ran.on_restart = lambda: _pidfile(EdgeState(root), port=port,
                                          version="9.9.9")
        assert main(["update"]) == 0
    finally:
        sock.close()
    assert ran.calls == [UV, ASK, RESTART]


def test_a_login_service_for_another_root_is_named_not_restarted(
        root, ran, monkeypatch, capsys):
    _index(monkeypatch, "9.9.9")
    svc = SimpleNamespace(
        installed=lambda: True,
        installed_config=lambda: {"argv0": EXE, "port": 1, "root": "/other"})
    monkeypatch.setattr(service.Service, "here", classmethod(lambda cls: svc))
    assert main(["update"]) == 0
    assert ran.calls == [UV, ASK]
    assert "/other" in capsys.readouterr().err


def test_an_armed_brake_refuses_before_anything_is_installed(
        serving, ran, monkeypatch, capsys):
    _index(monkeypatch, "9.9.9")
    _armed(serving.state)
    assert main(["update"]) == 3
    assert ran.calls == []
    err = capsys.readouterr().err
    assert "AAPL" in err
    assert "nakagai-edge update --force" in err

    assert main(["update", "--force"]) == 0
    assert ran.calls == [UV, ASK, [*RESTART, "--force"]]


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


def test_a_failed_upgrade_restarts_nothing(serving, ran, monkeypatch, capsys):
    _index(monkeypatch, "9.9.9")
    ran.rcs[0] = 7
    assert main(["update"]) == 7
    assert ran.calls == [UV]
    assert "still installed" in capsys.readouterr().err


def test_a_failed_restart_says_the_old_code_still_serves(
        serving, ran, monkeypatch, capsys):
    _index(monkeypatch, "9.9.9")
    ran.rcs[2] = 5
    assert main(["update"]) == 5
    assert "old code is still serving" in capsys.readouterr().err


def test_without_uv_nothing_runs(root, ran, monkeypatch, capsys):
    _index(monkeypatch, "9.9.9")
    monkeypatch.setattr("shutil.which", lambda name: None)
    assert main(["update"]) == 2
    assert ran.calls == []
    assert "uv" in capsys.readouterr().err


def test_status_names_the_one_word_on_the_uv_tool(root, monkeypatch, capsys):
    _index(monkeypatch, "9.9.9")
    assert main(["status"]) == 0
    out = capsys.readouterr()
    assert json.loads(out.out)["upgrade"] == "nakagai-edge update"
    assert "run:     nakagai-edge update" in out.err
    assert "then:" not in out.err
