"""The hidden `qod --.- --- -..` signal: parse_signal, run and the main() hook.

No test reaches the network or sleeps for real: an autouse guard makes `morse.listen`,
`morse_doors._tcp_open` and run's default `sleep` fail unless a test replaces them.
"""

import io
import sys

import httpx
import pytest

from qod_cli import main as main_mod
from qod_cli import morse, morse_doors
from qod_cli.config import config_path, save_profile, set_default_profile
from qod_cli.morse import Signal, parse_signal, run
from qod_cli.morse_doors import Door, Station

BASE = "http://localhost:20900"
S = ["--.-", "---", "-.."]
STATIC = "QOD? QOD? QOD?\nQRK 1. QRT.\n"
TOKEN, PASSWORD = "qod_pat_SECRET", "hunter2"
ADDRESSES = [f"{BASE}/mcp", "grpc+tls://localhost:31338", "quack:localhost:9494",
             f"{BASE}/data/v1", f"{BASE}/ui"]
NAMES = ["MCP", "Flight SQL", "Quack", "REST data", "Console"]


def _refuse(*args, **kwargs):
    raise AssertionError("a test reached the network or slept for real")


@pytest.fixture(autouse=True)
def no_network_no_sleep(monkeypatch):
    monkeypatch.setattr(morse, "listen", _refuse)
    monkeypatch.setattr(morse_doors, "_tcp_open", _refuse)
    # run(sleep=time.sleep) binds its default at import: patching time.sleep would not reach it.
    monkeypatch.setattr(run, "__defaults__", (None, _refuse))


class Tty(io.StringIO):
    def isatty(self) -> bool:
        return True


def _cp1252_console():
    """A Windows console: writing a character cp1252 lacks raises UnicodeEncodeError."""

    class Console(io.TextIOWrapper):
        def isatty(self) -> bool:
            return True

    raw = io.BytesIO()
    return Console(raw, encoding="cp1252", errors="strict", newline="\n", write_through=True), raw


def _station(states: str) -> Station:
    """One letter per door: `o` open, `x` off (the server says so), `-` no answer."""
    hosts = [("", 0, False), ("localhost", 31338, True), ("localhost", 9494, False)] + [("", 0, False)] * 2
    return Station(BASE, tuple(
        Door(n, NAMES[n], s == "o", ADDRESSES[n], *hosts[n], off=s == "x") for n, s in enumerate(states)
    ))


OPEN, MIXED = _station("ooooo"), _station("o-xxo")


def _answer(monkeypatch, station):
    seen = []
    monkeypatch.setattr(morse, "listen", lambda url: seen.append(url) or station)
    return seen


@pytest.mark.parametrize("argv, signal", [
    (S, Signal(None, None)),
    ([*S, "x"], Signal(None, "x")),
    (["--profile", "prod", *S, "1"], Signal("prod", "1")),
    (["--profile=prod", *S], Signal("prod", None)),
])
def test_parse_signal_accepts_the_documented_shapes(argv, signal):
    copy = list(argv)
    assert parse_signal(argv) == signal
    assert argv == copy


# Review Focus 5: morse in another position or beside other root options is not the signal.
@pytest.mark.parametrize("argv", [
    [], ["--version"], ["--json", *S], ["sql", *S], ["--", *S], ["--.-", "---"],
    [*S, "1", "2"], ["--.-", "-..", "---"], ["--.- --- -.."], [*S, "--profile", "prod"],
    ["--profile", *S], ["--profile", "a", "--profile", "b", *S], ["--profile=p", "--json", *S],
])
def test_parse_signal_rejects_other_shapes(argv):
    assert parse_signal(argv) is None


@pytest.mark.parametrize("tty", [False, True], ids=["pipe", "tty"])
def test_static_when_nobody_answers(monkeypatch, tty):
    # Review Focus 2 and 3 at run's level: listen found no QoD (None): static, exit 1. The
    # stream run writes to decides the decoration, not sys.stdout.
    _answer(monkeypatch, None)
    monkeypatch.setattr(sys, "stdout", Tty())
    out, slept = (Tty() if tty else io.StringIO()), []
    assert run(Signal(None, None), out, slept.append) == 1
    assert out.getvalue().endswith(STATIC) and sys.stdout.getvalue() == ""
    if tty:
        assert slept and sum(slept) <= 2.0 and "\r" in out.getvalue()
    else:
        assert (out.getvalue(), slept) == (STATIC, [])


@pytest.mark.parametrize("where", ["first frame", "third frame", "listen"])
def test_ctrl_c_answers_130(monkeypatch, where):
    # R5: a Ctrl-C while the probes run is a 130 too, never a traceback.
    def interrupt(*args):
        raise KeyboardInterrupt

    monkeypatch.setattr(morse, "listen", interrupt if where == "listen" else lambda url: None)
    calls = []

    def sleep(seconds):
        calls.append(seconds)
        if len(calls) == (3 if where == "third frame" else 1):
            raise KeyboardInterrupt

    assert run(Signal(None, None), Tty(), sleep) == 130


@pytest.mark.parametrize("states, rows", [
    ("o-xxo", ["MCP        ✓  " + ADDRESSES[0], "Flight SQL ✗  no answer", "Quack      ✗  off",
               "REST data  ✗  off (QOD_DATA_EDGE_ENABLED)", "Console    ✓  " + ADDRESSES[4]]),
    ("xo--x", ["MCP        ✗  off", "Flight SQL ✓  " + ADDRESSES[1], "Quack      ✗  no answer",
               "REST data  ✗  no answer", "Console    ✗  off"]),
])
def test_station_listing(monkeypatch, states, rows):
    # R4: a door is open, off or silent; only an off REST door names QOD_DATA_EDGE_ENABLED.
    _answer(monkeypatch, _station(states))
    plain, tty = io.StringIO(), Tty()
    assert run(Signal(None, None), plain, pytest.fail) == 0
    header = f"QOD? signal received from {BASE}. Ready to quack."
    assert plain.getvalue().splitlines() == [header, *(f"QOD{n}  {r}" for n, r in enumerate(rows))]
    run(Signal(None, None), tty, pytest.fail)  # a terminal adds the duck above, and no sleep
    duck = tty.getvalue().removesuffix(plain.getvalue())
    assert tty.getvalue().endswith(plain.getvalue()) and 1 <= len(duck.splitlines()) <= 6


@pytest.mark.parametrize("states, door, code, expected", [
    ("oooxo", "3", 0, "QOD3 REST data: off on this station. It opens with QOD_DATA_EDGE_ENABLED=true.\n"),
    ("xoooo", "0", 0, "QOD0 MCP: off on this station.\n"),
    ("o-ooo", "1", 0, f"QOD1 Flight SQL: no answer from {ADDRESSES[1]}.\n"),
    ("ooo-o", "3", 0, f"QOD3 REST data: no answer from {ADDRESSES[3]}.\n"),
    (None, "5", 0, "QOD5? Italian? This station speaks QOD0 to QOD4 only.\n"),
    (None, "6", 0, "QOD6? Japanese? This station speaks QOD0 to QOD4 only.\n"),
    (None, "9", 0, "QOD9? Spanish? This station speaks QOD0 to QOD4 only.\n"),
    *[(None, bad, 2, "QOD? Only 0 to 9 on this frequency.\n") for bad in ["x", "12", "-1", ""]],
])
def test_one_line_answers(monkeypatch, states, door, code, expected):
    if states:  # else the guard proves that no probe runs
        _answer(monkeypatch, _station(states))
    out = Tty()
    assert run(Signal(None, door), out, pytest.fail) == code
    assert out.getvalue() == expected


@pytest.mark.parametrize("door", "01234")
def test_detail_of_an_open_door(monkeypatch, door):
    _answer(monkeypatch, OPEN)
    out = io.StringIO()
    assert run(Signal(None, door), out, pytest.fail) == 0
    lines = out.getvalue().splitlines()
    assert lines[0] == f"QOD{door}  {NAMES[int(door)]}  {ADDRESSES[int(door)]}"
    assert any(line.startswith("    ") for line in lines[1:])
    assert door != "2" or "\n    ATTACH 'quack:localhost:9494'" in out.getvalue()


@pytest.mark.parametrize("station, door", [(MIXED, None), (None, None), *[(OPEN, d) for d in "01234"]],
                         ids=["listing", "static", *[f"door{d}" for d in "01234"]])
def test_every_output_fits_a_cp1252_console(monkeypatch, station, door):
    # Review Focus 1: the console is strict, so a character cp1252 lacks would raise here.
    _answer(monkeypatch, station)
    out, raw = _cp1252_console()
    run(Signal(None, door), out, lambda s: None)
    text = raw.getvalue().decode("cp1252")
    assert text and "✓" not in text and "✗" not in text
    if station is MIXED:
        assert f"QOD0  MCP        +  {BASE}/mcp\nQOD1  Flight SQL x  no answer\n" in text


def test_profile_flag_beats_env_which_beats_sticky_default(monkeypatch):
    for name in ("flag", "env", "sticky"):
        save_profile(name, {"manager_url": f"http://{name}.example:1"})
    set_default_profile("sticky")
    seen = _answer(monkeypatch, None)
    run(Signal(None, None), io.StringIO(), pytest.fail)
    monkeypatch.setenv("QOD_PROFILE", "env")
    run(Signal(None, None), io.StringIO(), pytest.fail)
    run(Signal("flag", None), io.StringIO(), pytest.fail)
    assert seen == [f"http://{n}.example:1" for n in ("sticky", "env", "flag")]


def _config_bytes():
    return config_path().read_bytes() if config_path().exists() else None


@pytest.mark.parametrize("logged_in", [True, False], ids=["login", "no-login"])
@pytest.mark.parametrize("source", ["profile", "env"])
def test_no_secret_for_any_door(monkeypatch, capsys, source, logged_in):
    # Review Focus 4, and read-only: the config file is neither created nor changed.
    values = {"tenant": "acme", "pool": "p1", "sql_user": "alice", "sql_password": PASSWORD}
    values.update({"token": TOKEN} if logged_in else {})
    env = {"tenant": "QOD_TENANT", "pool": "QOD_POOL", "sql_user": "QOD_USER",
           "sql_password": "QOD_PASSWORD", "token": "QOD_TOKEN"}
    if source == "profile":
        save_profile("default", values)
    for key, value in values.items() if source == "env" else ():
        monkeypatch.setenv(env[key], value)
    before = _config_bytes()
    for station in (OPEN, None):
        _answer(monkeypatch, station)
        for door in [None, *"0123456789", "x"]:
            out = Tty()
            run(Signal(None, door), out, lambda s: None)
            assert TOKEN not in out.getvalue() and PASSWORD not in out.getvalue(), door
            if station and door == "2":  # proof the settings reached the detail
                user = "user=alice" if logged_in else "user=<user>"
                assert f"{user}&password=<password>" in out.getvalue()
    assert _config_bytes() == before and capsys.readouterr() == ("", "")


def test_password_in_manager_url_is_never_shown(monkeypatch, respx_mock):
    # R2, through the real listen (HTTP mocked by respx, TCP faked): read-only, even logged in.
    save_profile("default", {"manager_url": "http://u:s3cret@example.test:20900/?k=v#f", "token": TOKEN})
    clean = "http://example.test:20900"
    respx_mock.get(f"{clean}/api/config/client").mock(return_value=httpx.Response(200, json={}))
    for path, status in (("/mcp", 405), ("/data/v1/tenant/qod/database/qod/schemas", 401), ("/ui/", 200)):
        respx_mock.get(f"{clean}{path}").mock(return_value=httpx.Response(status))
    monkeypatch.setattr(morse_doors, "_tcp_open", lambda host, port: True)
    monkeypatch.setattr(morse, "listen", morse_doors.listen)
    for door in [None, *"01234"]:
        out = io.StringIO()
        assert run(Signal(None, door), out, pytest.fail) == 0
        assert "s3cret" not in out.getvalue(), door
        assert door or out.getvalue().startswith(f"QOD? signal received from {clean}. Ready")
    assert len(respx_mock.calls) == 6 * 4  # one GET per probe and run: no retry
    for call in respx_mock.calls:
        assert call.request.method == "GET" and "authorization" not in call.request.headers
        assert "s3cret" not in str(call.request.url)


@pytest.mark.parametrize("argv, station, expected", [
    (["--profile=prod", *S, "2"], OPEN, (0, "ATTACH 'quack:localhost:9494'")),
    (["--profile", "prod", *S], None, (1, STATIC)),
])
def test_main_runs_the_signal_on_stdout(monkeypatch, capsys, argv, station, expected):
    save_profile("prod", {"manager_url": "http://prod.example:1234"})
    seen = _answer(monkeypatch, station)
    monkeypatch.setattr(sys, "argv", ["qod", *argv])
    monkeypatch.setattr(main_mod, "app", lambda: pytest.fail("app must not run"))
    with pytest.raises(SystemExit) as exc:
        main_mod.main()  # run's default sleep is the guard's: stdout is no terminal, so no sleep
    assert (exc.value.code, seen) == (expected[0], ["http://prod.example:1234"])
    assert expected[1] in capsys.readouterr().out
