"""Intel Macs (osx-x86_64) are not supported: the commands that run QoD on this machine refuse at
once, before anything is downloaded, and every other command keeps working."""

import pytest

from qod_cli import launcher
from qod_cli.main import app


def _never():
    raise AssertionError("asked whether the host is Apple Silicon")


def test_an_intel_mac_is_pointed_at_docker():
    got = launcher.unsupported_host("darwin", "x86_64", apple_silicon=lambda: False)
    assert got == launcher.INTEL_MAC_UNSUPPORTED
    assert "Docker" in got


def test_an_x86_64_python_on_apple_silicon_is_told_to_use_an_arm64_python():
    got = launcher.unsupported_host("darwin", "x86_64", apple_silicon=lambda: True)
    assert got == launcher.ROSETTA_PYTHON
    assert "arm64 Python" in got


@pytest.mark.parametrize(
    "os_name,machine",
    [("darwin", "arm64"), ("linux", "x86_64"), ("linux", "aarch64"), ("win32", "AMD64")],
)
def test_every_other_host_runs_and_is_never_probed(os_name, machine):
    assert launcher.unsupported_host(os_name, machine, apple_silicon=_never) is None


@pytest.fixture
def intel_mac(monkeypatch):
    """An Intel Mac on which any download, Java lookup or release lookup fails the test."""
    monkeypatch.setattr(launcher, "unsupported_host", lambda: launcher.INTEL_MAC_UNSUPPORTED)
    called = []

    def forbidden(name):
        def stub(*args, **kwargs):
            called.append(name)
            raise AssertionError(f"{name} ran on an unsupported host")

        return stub

    for name in (
        "find_java", "ensure_jre", "ensure_jar", "latest_release_version", "ensure_duckdb_cli",
        "ensure_libduckdb", "materialize_spawn_scripts", "newer_release_hint",
    ):
        monkeypatch.setattr(launcher, name, forbidden(name))
    monkeypatch.setenv("QOD_NO_UPDATE_CHECK", "1")
    return called


@pytest.mark.parametrize(
    "args",
    [
        ["start"],
        ["start", "--demo"],
        ["serve", "--demo"],
        ["serve", "."],
        ["fleet", "join", "--manager", "http://m:20900", "--join-token", "t"],
    ],
)
def test_the_commands_that_run_qod_here_refuse_before_anything_else(runner, intel_mac, args):
    out = runner.invoke(app, args)
    assert out.exit_code == 1, out.output
    assert launcher.INTEL_MAC_UNSUPPORTED in out.output
    assert intel_mac == []


def test_a_command_talking_to_a_manager_still_runs(runner, intel_mac):
    out = runner.invoke(app, ["--help"])
    assert out.exit_code == 0
    assert launcher.INTEL_MAC_UNSUPPORTED not in out.output
