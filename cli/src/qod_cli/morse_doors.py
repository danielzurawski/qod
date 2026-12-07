"""Probe which doors a QoD station speaks (the data behind the hidden QOD? signal).

Doors are numbered 0 MCP, 1 Flight SQL, 2 Quack, 3 REST data, 4 Console, and the numbering
is frozen (the name of the signal is explained in `morse.py`). Read-only: GET requests and
TCP connects, with a short timeout each. A door is open, off (the server proved it is off)
or silent (no usable answer).
"""

from __future__ import annotations

import ipaddress
import re
import socket
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from urllib.parse import urlsplit, urlunsplit

import httpx

PROBE_TIMEOUT_S = 1.5

# `commands/status.py` has `_get_json` and `_tcp_open` doing nearly the same work, but their
# 5 s and 2 s timeouts suit an operator's diagnostic, and this signal must never make anyone
# wait. So the two small helpers below are re-implemented with PROBE_TIMEOUT_S; this is the
# only deliberate duplication.

_DEFAULT_FLIGHT_PORT = 31338
_DEFAULT_QUACK_PORT = 9494
# Made-up tenant and database: the REST data edge authenticates before any lookup, so a
# request with no credentials answers 401 when the edge is on and 404 when it is off.
_REST_DATA_PROBE_PATH = "/data/v1/tenant/qod/database/qod/schemas"

_HOSTNAME = re.compile(r"[A-Za-z0-9_]([A-Za-z0-9_.-]{0,251}[A-Za-z0-9_])?")
_MAX_PORT = 65535


@dataclass(frozen=True)
class Door:
    number: int
    name: str
    open: bool
    address: str
    host: str = ""
    port: int = 0
    tls: bool = False
    off: bool = False  # proved off by the server; neither open nor off means no answer


@dataclass(frozen=True)
class Station:
    manager_url: str
    doors: tuple[Door, ...]  # always five, ordered 0-4


def _http_status(url: str) -> int:
    """Status code of a GET, 0 on any failure. Never raises."""
    try:
        return httpx.get(url, timeout=PROBE_TIMEOUT_S, follow_redirects=False).status_code
    except (httpx.HTTPError, httpx.InvalidURL, ValueError):
        return 0


def _tcp_open(host: str, port: int) -> bool:
    try:
        with socket.create_connection((host, port), timeout=PROBE_TIMEOUT_S):
            return True
    except (OSError, ValueError):  # ValueError: a name IDNA cannot encode, a NUL
        return False


def _client_config(base: str) -> dict | None:
    """The public `/api/config/client` object, or None when nothing QoD-like answers."""
    try:
        resp = httpx.get(
            f"{base}/api/config/client", timeout=PROBE_TIMEOUT_S, follow_redirects=False
        )
    except (httpx.HTTPError, httpx.InvalidURL, ValueError):
        return None
    if resp.status_code != 200:
        return None
    try:
        body = resp.json()
    except ValueError:
        return None
    return body if isinstance(body, dict) else None


def _url_host(host: str) -> str:
    """A host as it is written in a URL: IPv6 literals in brackets."""
    return f"[{host}]" if ":" in host else host


def _clean_base(manager_url: str) -> tuple[str, str]:
    """`(base, host)`: the manager URL with no userinfo, query or fragment. Raises ValueError."""
    parts = urlsplit(manager_url.strip())
    host = parts.hostname
    port = parts.port  # ValueError on an unreadable port
    if not host or parts.scheme not in ("http", "https"):
        raise ValueError("unreadable manager URL")
    netloc = _url_host(host) + (f":{port}" if port is not None else "")
    return urlunsplit((parts.scheme, netloc, parts.path.rstrip("/"), "", "")), host


def _advertised_host(cfg: dict, key: str, manager_host: str) -> str:
    # Only a literal IP or a plain host name is kept: nothing the server sends reaches the
    # screen or a snippet otherwise. A server bound to 0.0.0.0 (or ::) is reached at the
    # manager's host, as in `qod status`.
    host = cfg.get(key)
    if not isinstance(host, str) or "%" in host:
        return manager_host
    try:
        if ipaddress.ip_address(host).is_unspecified:
            return manager_host
        return host
    except ValueError:
        pass
    return host if _HOSTNAME.fullmatch(host) else manager_host


def _port(value: object, default: int, allow_zero: bool = False) -> int:
    if type(value) is int and (1 <= value <= _MAX_PORT or (allow_zero and value == 0)):
        return value
    return default


def _status_door(number: int, name: str, status: int, address: str, open_on: int, off_on: int) -> Door:
    return Door(number, name, status == open_on, address, off=status == off_on)


def listen(manager_url: str) -> Station | None:
    """Ask the station at `manager_url` which doors it speaks; None when nobody answers."""
    try:
        base, manager_host = _clean_base(manager_url)
    except ValueError:
        return None
    cfg = _client_config(base)
    if cfg is None:
        return None

    flight_host = _advertised_host(cfg, "flightSqlHost", manager_host)
    flight_port = _port(cfg.get("flightSqlPort"), _DEFAULT_FLIGHT_PORT)
    flight_tls = bool(cfg.get("flightSqlTls", True))
    quack_host = _advertised_host(cfg, "quackHost", manager_host)
    quack_port = _port(cfg.get("quackPort"), _DEFAULT_QUACK_PORT, allow_zero=True)
    quack_tls = cfg.get("quackTls") is True
    quack_on = cfg.get("quackEnabled") is True and quack_port != 0

    # The five probes run in parallel, so after the config call the worst case is about one
    # more PROBE_TIMEOUT_S. Every connection and every read is bounded by PROBE_TIMEOUT_S; the
    # DNS resolution of a host name is not.
    with ThreadPoolExecutor(max_workers=5) as pool:
        mcp = pool.submit(_http_status, f"{base}/mcp")
        flight = pool.submit(_tcp_open, flight_host, flight_port)
        quack = pool.submit(_tcp_open, quack_host, quack_port) if quack_on else None
        rest = pool.submit(_http_status, f"{base}{_REST_DATA_PROBE_PATH}")
        console = pool.submit(_http_status, f"{base}/ui/")
        mcp_status = mcp.result()
        flight_open = flight.result()
        quack_open = quack.result() if quack is not None else False
        rest_status = rest.result()
        console_status = console.result()

    scheme = "grpc+tls" if flight_tls else "grpc"
    doors = (
        _status_door(0, "MCP", mcp_status, f"{base}/mcp", 405, 404),
        Door(
            1,
            "Flight SQL",
            flight_open,
            f"{scheme}://{_url_host(flight_host)}:{flight_port}",
            flight_host,
            flight_port,
            flight_tls,
        ),
        Door(
            2,
            "Quack",
            quack_open,
            f"quack:{_url_host(quack_host)}:{quack_port}",
            quack_host,
            quack_port,
            quack_tls,
            off=not quack_on,
        ),
        _status_door(3, "REST data", rest_status, f"{base}/data/v1", 401, 404),
        _status_door(4, "Console", console_status, f"{base}/ui", 200, 404),
    )
    return Station(base, doors)
