import subprocess
import sys

import pytest
from typer.testing import CliRunner

from qod_cli import __version__
from qod_cli import main as main_mod
from qod_cli.main import app

runner = CliRunner()


def test_version_flag():
    result = runner.invoke(app, ["--version"])
    assert result.exit_code == 0
    assert __version__ in result.output


def test_every_command_names_the_profile_file_on_stderr(isolated_env):
    result = runner.invoke(app, ["--profile", "prod", "config", "profiles"])
    path = isolated_env / "config.toml"
    assert f"qod: profile 'prod' from {path} (not found)" in result.stderr
    assert "qod: profile" not in result.stdout


def test_new_release_notice_on_a_terminal(monkeypatch):
    from qod_cli import launcher, main

    monkeypatch.setattr(main, "_stderr_is_tty", lambda: True)
    monkeypatch.setattr(launcher, "cached_release_hint", lambda current: "note: qod 99.0.0 is available")
    result = runner.invoke(app, ["config", "profiles"])
    assert "note: qod 99.0.0 is available" in result.stderr
    assert "99.0.0" not in result.stdout


def test_new_release_notice_never_breaks_a_command(monkeypatch):
    from qod_cli import launcher, main

    def boom(current):
        raise RuntimeError("offline")

    monkeypatch.setattr(main, "_stderr_is_tty", lambda: True)
    monkeypatch.setattr(launcher, "cached_release_hint", boom)
    result = runner.invoke(app, ["config", "profiles"])
    assert result.exit_code == 0


def test_new_release_notice_is_quiet_off_a_terminal(monkeypatch):
    from qod_cli import launcher

    called = []
    monkeypatch.setattr(launcher, "cached_release_hint", lambda current: called.append(1))
    runner.invoke(app, ["config", "profiles"])
    assert not called


def test_version_hint_on_a_terminal(monkeypatch):
    monkeypatch.setattr(main_mod, "_stdout_is_tty", lambda: True)
    result = runner.invoke(app, ["--version"])
    assert result.output == f"qod {__version__}  --.- --- -..\n"


def test_version_plain_off_a_terminal(monkeypatch):
    monkeypatch.setattr(main_mod, "_stdout_is_tty", lambda: False)
    assert runner.invoke(app, ["--version"]).output == f"qod {__version__}\n"


def test_morse_signal_is_absent_from_help():
    result = runner.invoke(app, ["--help"])
    assert result.exit_code == 0
    assert "--.-" not in result.output and "QOD?" not in result.output


MORSE = ["--.-", "---", "-.."]


@pytest.mark.parametrize(
    "argv",
    [[], ["--version"], ["--json", *MORSE], ["sql", *MORSE], ["--", *MORSE], [*MORSE, "1", "2"],
     ["--profile", *MORSE], ["--profile=p", "--json", *MORSE]],
)
def test_main_hands_every_other_argv_to_typer_untouched(monkeypatch, argv):
    from qod_cli import morse

    original = ["qod", *argv]
    monkeypatch.setattr(sys, "argv", list(original))
    monkeypatch.setattr(morse, "run", lambda signal: pytest.fail("run must not be called"))
    seen = []
    monkeypatch.setattr(main_mod, "app", lambda: seen.append(list(sys.argv)))
    main_mod.main()
    assert seen == [original]


def test_importing_main_does_not_import_morse():
    code = "import sys, qod_cli.main; sys.exit(1 if 'qod_cli.morse' in sys.modules else 0)"
    assert subprocess.run([sys.executable, "-c", code], timeout=60).returncode == 0


def test_morse_signal_with_a_closed_pipe_exits_silently(tmp_path):
    # The morse signal runs before Click, so main() itself must treat a reader
    # that left (EPIPE) like Click does: no message on stderr, exit code 1.
    import os

    read_fd, write_fd = os.pipe()
    env = {
        **os.environ,
        "QOD_CONFIG_FILE": str(tmp_path / "config.toml"),
        "QOD_MANAGER_URL": "http://127.0.0.1:1",
        "PYTHONIOENCODING": "cp1252",
    }
    code = (
        "import sys, time; from qod_cli.main import main; "
        "sys.argv = ['qod', '--.-', '---', '-..', '6']; "
        "time.sleep(1); main()"
    )
    proc = subprocess.Popen(
        [sys.executable, "-c", code],
        stdout=write_fd,
        stderr=subprocess.PIPE,
        env=env,
    )
    os.close(write_fd)
    os.close(read_fd)
    _, err = proc.communicate(timeout=60)
    assert b"BrokenPipeError" not in err
    assert err == b""
    assert proc.returncode == 1
