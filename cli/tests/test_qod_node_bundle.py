"""The qod wheel bundles qod-node for `qod fleet join` (qod_cli/qod_node.py).

The bundle is CI's binaries: git tracks none, and scripts/release/stage-qod-node-binaries.sh places a
qod-node.yml run's in cli/src/qod_cli/qod-node and native/qod-node/binaries alike (in every workflow
that builds the wheel, and through scripts/dev/fetch-qod-node-binaries.sh in a checkout). These tests
pin that git keeps them out, that the wheel and the sdist take them all the same, and that the two
trees agree; then how a bundled binary is installed beside the pinned libduckdb and how its version is
read.
"""

import os
import shutil
import subprocess
import sys
from pathlib import Path

import pytest

try:
    import tomllib
except ModuleNotFoundError:  # Python 3.10
    import tomli as tomllib

from qod_cli import qod_node

REPO = Path(__file__).resolve().parents[2]
STAGED = REPO / "native" / "qod-node" / "binaries"
BUNDLED = REPO / "cli" / "src" / "qod_cli" / "qod-node"

MARKER = (
    f"qod-node-build-info:protocol={qod_node.NODE_PROTOCOL};duckdb=v2.0.0;duckdb_source=d54cbbe3df;exchange=true"
)


def test_git_tracks_no_qod_node_binary():
    if shutil.which("git") is None or not (REPO / ".git").exists():
        pytest.skip("not a git checkout")
    tracked = subprocess.run(
        ["git", "ls-files", "--", "native/qod-node/binaries", "cli/src/qod_cli/qod-node"],
        cwd=REPO, capture_output=True, text=True, check=True,
    ).stdout.split()
    assert tracked == [], "CI builds the qod-node binaries; git keeps none (git rm them)"


def test_the_wheel_and_the_sdist_take_the_staged_binaries():
    with open(REPO / "cli" / "pyproject.toml", "rb") as f:
        targets = tomllib.load(f)["tool"]["hatch"]["build"]["targets"]
    for target in ("wheel", "sdist"):
        assert "src/qod_cli/qod-node/*/qod-node" in targets[target].get("artifacts", []), target


def test_the_two_staged_trees_agree():
    for bundled in BUNDLED.glob("*/qod-node"):
        staged = STAGED / bundled.relative_to(BUNDLED)
        if staged.is_file():
            assert bundled.read_bytes() == staged.read_bytes(), \
                f"{bundled.relative_to(REPO)} differs from {staged.relative_to(REPO)}: stage both again"


def test_the_bundled_binary_of_this_machine_is_found():
    plat = qod_node.platform_dir()
    if plat is None or not (BUNDLED / plat / "qod-node").is_file():
        pytest.skip(f"no qod-node is staged for {plat or sys.platform}")
    assert qod_node.bundled(plat).read_bytes() == (BUNDLED / plat / "qod-node").read_bytes()


@pytest.mark.parametrize("os_name,arch,expected", [
    ("linux", "x86_64", "linux-x86_64"), ("linux", "aarch64", "linux-aarch64"),
    ("darwin", "arm64", "osx-aarch64"), ("darwin", "x86_64", None), ("win32", "AMD64", None),
])
def test_platform_dir(os_name, arch, expected):
    assert qod_node.platform_dir(os_name, arch) == expected


@pytest.mark.skipif(sys.platform == "win32", reason="symlinked lib directory")
def test_install_puts_the_binary_beside_a_lib_link_and_never_replaces_another_build(tmp_path, monkeypatch):
    fake = tmp_path / "bundle" / "qod-node"
    fake.parent.mkdir()
    fake.write_bytes(b"#!/bin/sh\necho build-1\n")
    monkeypatch.setattr(qod_node, "bundled", lambda plat: fake)
    lib = tmp_path / "duckdb" / "2.0.0" / "lib"
    lib.mkdir(parents=True)
    exe = qod_node.install(tmp_path / "cache", lib, os_name="linux", arch="x86_64")
    assert exe.name == "qod-node" and exe.parent.name == "bin"
    assert exe.parent.parent.parent == tmp_path / "cache" / "qod-node"
    assert os.access(exe, os.X_OK)
    assert os.readlink(exe.parent.parent / "lib") == str(lib)
    # The same build installs to the same place; another libduckdb re-points the link.
    lib2 = tmp_path / "duckdb2" / "lib"
    lib2.mkdir(parents=True)
    assert qod_node.install(tmp_path / "cache", lib2, os_name="linux", arch="x86_64") == exe
    assert os.readlink(exe.parent.parent / "lib") == str(lib2)
    # Another build gets a directory of its own: a running node's binary is never replaced.
    fake.write_bytes(b"#!/bin/sh\necho build-2\n")
    other = qod_node.install(tmp_path / "cache", lib, os_name="linux", arch="x86_64")
    assert other != exe and exe.read_bytes() == b"#!/bin/sh\necho build-1\n"


def test_install_names_both_ways_when_nothing_is_bundled(tmp_path):
    with pytest.raises(RuntimeError, match="--qod-node-bin") as refused:
        qod_node.install(tmp_path, tmp_path, os_name="win32", arch="AMD64")
    assert "scripts/dev/fetch-qod-node-binaries.sh" in str(refused.value)


class _Done:
    def __init__(self, out, rc=0):
        self.stdout, self.returncode = out, rc


def test_probe_version_reads_the_build_marker():
    assert qod_node.probe_version(Path("q"), run=lambda *a, **kw: _Done(MARKER + "\n")) == "2.0.0"


def test_probe_version_is_none_when_the_binary_does_not_start(tmp_path):
    # A shared build that cannot load its libduckdb, or loads another release, fails --build-info.
    assert qod_node.probe_version(Path("q"), run=lambda *a, **kw: _Done(MARKER, rc=1)) is None
    assert qod_node.probe_version(Path("q"), run=lambda *a, **kw: _Done("garbage")) is None

    def boom(*a, **kw):
        raise OSError("no such file")

    assert qod_node.probe_version(Path("q"), run=boom) is None

    def slow(*a, **kw):
        raise subprocess.TimeoutExpired("q", 10)

    assert qod_node.probe_version(Path("q"), run=slow) is None


def test_the_node_protocol_is_the_one_qod_node_compiles_in():
    cmake = (REPO / "native" / "qod-node" / "CMakeLists.txt").read_text()
    assert f"set(QOD_NODE_PROTOCOL {qod_node.NODE_PROTOCOL})" in cmake


def test_probe_version_refuses_a_qod_node_without_the_exchange():
    for out in (MARKER.replace(";exchange=true", ";exchange=false"), MARKER.replace(";exchange=true", "")):
        with pytest.raises(qod_node.NoExchange, match="does not serve the distributed engine's exchange"):
            qod_node.probe_version(Path("q"), run=lambda *a, **kw: _Done(out + "\n"))


def test_probe_version_refuses_a_qod_node_of_another_protocol():
    # A node one protocol behind enforces nothing in the engine; the manager's handles keep it
    # unroutable, and the join refuses to start it at all.
    for other in (qod_node.NODE_PROTOCOL - 1, qod_node.NODE_PROTOCOL + 1, 14):
        out = MARKER.replace(f"protocol={qod_node.NODE_PROTOCOL};", f"protocol={other};")
        with pytest.raises(qod_node.WrongProtocol, match=f"node protocol {other}"):
            qod_node.probe_version(Path("q"), run=lambda *a, **kw: _Done(out + "\n"))
