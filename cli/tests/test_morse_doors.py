"""`listen`: which doors a station speaks. HTTP goes through respx, TCP through monkeypatch."""

import json
import threading
from unittest.mock import MagicMock

import httpx
import pytest

from qod_cli import morse_doors
from qod_cli.morse_doors import PROBE_TIMEOUT_S, listen

BASE = "http://localhost:20900"
SCHEMAS = "/data/v1/tenant/qod/database/qod/schemas"
REAL_TCP_OPEN = morse_doors._tcp_open


@pytest.fixture(autouse=True)
def no_real_tcp(monkeypatch):
    monkeypatch.setattr(morse_doors, "_tcp_open", MagicMock(side_effect=AssertionError("real network")))


@pytest.fixture
def tcp(monkeypatch):
    """Every TCP probe answers; the list records what was probed."""
    seen = []
    monkeypatch.setattr(morse_doors, "_tcp_open", lambda h, p: seen.append((h, p)) or True)
    return seen


def _reply(answer):
    if isinstance(answer, Exception):
        return {"side_effect": answer}
    return {"return_value": answer if isinstance(answer, httpx.Response) else httpx.Response(answer)}


def _mock(respx_mock, config, base=BASE, mcp=405, schemas=401, ui=200):
    # No method on the routes, so a POST would be answered too, and seen.
    body = config if isinstance(config, bytes) else json.dumps(config).encode()
    respx_mock.route(url=f"{base}/api/config/client").mock(return_value=httpx.Response(200, content=body))
    for path, answer in (("/mcp", mcp), (SCHEMAS, schemas), ("/ui/", ui)):
        respx_mock.route(url=f"{base}{path}").mock(**_reply(answer))


def _assert_read_only(respx_mock, base=BASE):
    urls = sorted(str(c.request.url) for c in respx_mock.calls)  # each once: no retry
    assert urls == sorted(f"{base}{p}" for p in ("/api/config/client", "/mcp", SCHEMAS, "/ui/"))
    assert {c.request.method for c in respx_mock.calls} == {"GET"}
    assert all("authorization" not in c.request.headers for c in respx_mock.calls)


@pytest.mark.parametrize(
    "url, base, host",
    [
        (BASE, BASE, "localhost"),
        ("http://qod.example:20900/qod//", "http://qod.example:20900/qod", "qod.example"),
        ("http://u:s3cret@example.test:20900/?token=zz#frag", "http://example.test:20900", "example.test"),
        ("http://u:pw@[::1]:20900", "http://[::1]:20900", "::1"),
    ],
)
def test_all_doors_open_read_only(respx_mock, tcp, url, base, host):  # R2, R7
    _mock(respx_mock, {"quackEnabled": True, "flightSqlHost": "0.0.0.0", "quackHost": ""}, base)
    station = listen(url)
    h = f"[{host}]" if ":" in host else host
    assert station.manager_url == base
    assert [(d.number, d.name) for d in station.doors] == list(
        enumerate(["MCP", "Flight SQL", "Quack", "REST data", "Console"])
    )
    assert [d.address for d in station.doors] == [
        f"{base}/mcp", f"grpc+tls://{h}:31338", f"quack:{h}:9494", f"{base}/data/v1", f"{base}/ui",
    ]
    assert all(d.open and not d.off for d in station.doors)
    assert (station.doors[1].host, station.doors[1].port, station.doors[1].tls) == (host, 31338, True)
    assert sorted(tcp) == [(host, 9494), (host, 31338)]
    _assert_read_only(respx_mock, base)
    assert not any("s3cret" in d.address for d in station.doors)


@pytest.mark.parametrize(
    "answer",
    [
        httpx.Response(404),
        httpx.Response(200, text="<html>not qod</html>"),
        httpx.Response(200, json=[1, 2]),
        httpx.Response(200, content=b"null"),
        httpx.ConnectError("refused"),
        httpx.ConnectTimeout("black hole"),
        httpx.InvalidURL("bad"),  # R1
        UnicodeError("idna"),  # R1
    ],
)
def test_non_qod_or_no_answer_is_silence(respx_mock, answer):  # Review Focus 2 and 3
    route = respx_mock.get(f"{BASE}/api/config/client").mock(**_reply(answer))
    assert listen(BASE) is None
    assert route.call_count == 1 and len(respx_mock.calls) == 1  # no retry, no door probe


@pytest.mark.parametrize("url", ["http://exa mple:20900", "http://[::1:20900", "http://h:notaport"])
def test_unreadable_manager_url_is_silence(respx_mock, url):  # R1
    respx_mock.route().mock(side_effect=httpx.ConnectError("no such host"))  # httpx may encode the space
    assert listen(url) is None


@pytest.mark.parametrize(
    "probe, number, answer, expected",
    [
        ("mcp", 0, 405, (True, False)), ("mcp", 0, 404, (False, True)), ("mcp", 0, 503, (False, False)),
        ("mcp", 0, httpx.ConnectTimeout("slow"), (False, False)),
        ("schemas", 3, 401, (True, False)), ("schemas", 3, 404, (False, True)), ("schemas", 3, 503, (False, False)),
        ("ui", 4, 200, (True, False)), ("ui", 4, 404, (False, True)), ("ui", 4, 302, (False, False)),
    ],
)
def test_http_door_is_open_off_or_silent(respx_mock, tcp, probe, number, answer, expected):  # R4
    _mock(respx_mock, {}, **{probe: answer})
    door = listen(BASE).doors[number]
    assert (door.open, door.off) == expected
    _assert_read_only(respx_mock)  # a failed probe is not retried either


@pytest.mark.parametrize(
    "config, tcp_answer, quack",
    [
        ({"flightSqlTls": False, "quackEnabled": True}, False, (False, False)),
        ({"quackEnabled": False, "quackPort": 9494}, True, (False, True)),
        ({"quackEnabled": True, "quackPort": 0}, True, (False, True)),
        ({"quackEnabled": True, "quackTls": True}, True, (True, False)),
    ],
)
def test_flight_and_quack_follow_tcp_and_config(respx_mock, monkeypatch, config, tcp_answer, quack):  # R3, R4
    _mock(respx_mock, config)
    ports = []
    monkeypatch.setattr(morse_doors, "_tcp_open", lambda h, p: ports.append(p) or tcp_answer)
    flight, door = listen(BASE).doors[1:3]
    assert (flight.open, flight.off) == (tcp_answer, False)  # Flight SQL has no switch
    assert flight.address.startswith("grpc+tls://" if config.get("flightSqlTls", True) else "grpc://")
    assert (door.open, door.off) == quack
    assert door.tls is config.get("quackTls", False)
    assert (9494 in ports) is (not door.off) and 0 not in ports  # an off Quack is never probed


@pytest.mark.parametrize(
    "advertised, kept",
    [(h, False) for h in ["", None, 5, "0.0.0.0", "::", "evil\x1b[31m", 'a"b', "a b", "-lead", "host\n",
                          "fe80::1%eth0"]]
    + [(h, True) for h in ["edge_1.example-x.org", "10.1.2.3", "2001:db8::1"]],
)
def test_advertised_host_is_kept_only_when_usable(respx_mock, tcp, advertised, kept):  # R6, R7
    _mock(respx_mock, {"flightSqlHost": advertised, "quackHost": advertised, "quackEnabled": True})
    flight, quack = listen(BASE).doors[1:3]
    host = advertised if kept else "localhost"
    assert flight.host == quack.host == host
    assert flight.address == f"grpc+tls://{f'[{host}]' if ':' in host else host}:31338"
    assert (host, 31338) in tcp


@pytest.mark.parametrize(
    "port, expected",
    [("65535", (65535, 65535, False)), ("1", (1, 1, False)), ("0", (31338, 0, True))]
    + [(bad, (31338, 9494, False)) for bad in ["-1", "65536", '"9"', "true", "1.5", "null", "[1]", "1e999"]],
)
def test_advertised_port_is_kept_only_when_valid(respx_mock, tcp, port, expected):  # R1, R6
    config = '{"flightSqlPort": %s, "quackPort": %s, "quackEnabled": true, "flightSqlTls": "maybe"}'
    _mock(respx_mock, (config % (port, port)).encode())
    doors = listen(BASE).doors
    assert (doors[1].port, doors[2].port, doors[2].off) == expected
    assert doors[1].address == f"grpc+tls://localhost:{expected[0]}"


def test_the_five_door_probes_run_concurrently(respx_mock, monkeypatch):
    # Each probe waits for the four others: run one after the other, the barrier breaks.
    _mock(respx_mock, {"quackEnabled": True})
    barrier = threading.Barrier(5, timeout=2)
    codes = {"/mcp": 405, SCHEMAS: 401, "/ui/": 200}

    def after_the_others(value):
        barrier.wait()
        return value

    monkeypatch.setattr(morse_doors, "_http_status", lambda url: after_the_others(codes[url[len(BASE):]]))
    monkeypatch.setattr(morse_doors, "_tcp_open", lambda h, p: after_the_others(True))
    assert all(d.open for d in listen(BASE).doors)
    assert not barrier.broken


@pytest.mark.parametrize(
    "answer, status",
    [(httpx.Response(302), 302), (httpx.ConnectError("refused"), 0), (httpx.InvalidURL("bad"), 0),
     (UnicodeError("idna"), 0)],
)
def test_http_probe_is_short_never_follows_and_never_raises(monkeypatch, answer, status):  # R1
    seen = []

    def get(url, **kw):
        seen.append(kw)
        if isinstance(answer, Exception):
            raise answer
        return answer

    monkeypatch.setattr(morse_doors.httpx, "get", get)
    assert morse_doors._http_status(f"{BASE}/ui/") == status
    assert (seen[0]["timeout"], seen[0]["follow_redirects"]) == (PROBE_TIMEOUT_S, False)


@pytest.mark.parametrize("error", [None, OSError("closed"), TimeoutError("black hole"), ValueError("null")])
def test_tcp_probe_is_short_and_never_raises(monkeypatch, error):  # R1
    sock = MagicMock()
    connect = MagicMock(side_effect=error, return_value=sock)
    monkeypatch.setattr(morse_doors.socket, "create_connection", connect)
    assert REAL_TCP_OPEN("h.example", 31338) is (error is None)
    connect.assert_called_once_with(("h.example", 31338), timeout=PROBE_TIMEOUT_S)
    assert (sock.close.called or sock.__exit__.called) is (error is None)
