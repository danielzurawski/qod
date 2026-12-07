import json

import pytest

from qod_cli.config import Settings
from qod_cli.morse_doors import Door
from qod_cli.morse_snippets import MARITIME_LANGUAGES, SnippetValues, connection_blocks, values_for

BASE = "http://localhost:20900"
V = SnippetValues("acme", "p1", "alice", tls_verify=False)
MCP = Door(0, "MCP", True, f"{BASE}/mcp")
REST = Door(3, "REST data", True, f"{BASE}/data/v1")


def _flight(host="flight.example", tls=True):
    return Door(1, "Flight SQL", True, "x", host, 31338, tls)


def _quack(host="quack.example", tls=False):
    return Door(2, "Quack", True, "x", host, 9494, tls)


def _blocks(door, values=V):
    return dict(connection_blocks(door, values))


@pytest.mark.parametrize(
    "settings, expected",
    [
        (dict(token="", tenant="acme", pool="p1", sql_user="alice"), ("<tenant>", "<pool>", "<user>", False)),
        (dict(token="x", tenant="acme", pool="p1", sql_user="alice"), ("acme", "p1", "alice", False)),
        (dict(token="x", edge_tls_verify=True, superuser=True), ("<tenant>", "<pool>", "<user>", True, True)),
    ],
    ids=["no-login", "login", "login-empty-fields"],
)
def test_values_come_from_the_profile_only_with_a_login(settings, expected):  # R12: superuser carried
    assert values_for(Settings(**settings)) == SnippetValues(*expected)


def test_mcp_blocks():
    blocks = _blocks(MCP)
    assert blocks["Claude Code"] == (
        f'claude mcp add --transport http qod {BASE}/mcp --header "Authorization: Bearer <pat>"'
    )
    server = json.loads(blocks["Claude Desktop (claude_desktop_config.json)"])["mcpServers"]["qod"]
    assert (server["command"], server["args"]) == (
        "npx", ["-y", "mcp-remote", f"{BASE}/mcp", "--header", "Authorization: Bearer <pat>"]
    )
    assert len(blocks) == 2


def test_flight_sql_blocks_self_signed():
    blocks = _blocks(_flight())
    assert list(blocks) == ["JDBC", "ADBC (Python)", "ODBC", "DBeaver"]
    assert blocks["JDBC"] == (
        "jdbc:arrow-flight-sql://flight.example:31338/?useEncryption=true&token=<pat>"
        "&tenant=acme&pool=p1&disableCertificateVerification=true"
    )
    assert blocks["ODBC"] == (
        "Driver={Arrow Flight SQL ODBC Driver};Host=flight.example;Port=31338;UseEncryption=true;"
        "UID=token;PWD=<pat>;TENANT=acme;POOL=p1;DisableCertificateVerification=true"
    )
    for part in ('uri="grpc+tls://flight.example:31338"', '"username": "token"', '"password": "<pat>"',
                 'hdr + "tenant": "acme"', 'DatabaseOptions.TLS_SKIP_VERIFY.value: "true"'):
        assert part in blocks["ADBC (Python)"]
    steps = blocks["DBeaver"].splitlines()
    assert steps[0].startswith("1. Database > New Database Connection") and steps[-1] == "3. Test Connection"
    assert "SELECT" not in blocks["DBeaver"]
    assert "superuser" not in (blocks["JDBC"] + blocks["ADBC (Python)"] + blocks["ODBC"]).lower()


@pytest.mark.parametrize("tls, verify", [(True, True), (False, False)])
def test_flight_sql_skips_verification_only_on_unverified_tls(tls, verify):  # R7: IPv6 bracketed in URLs
    blocks = _blocks(_flight("2001:db8::1", tls), SnippetValues("acme", "p1", "alice", tls_verify=verify))
    on = str(tls).lower()
    assert f"jdbc:arrow-flight-sql://[2001:db8::1]:31338/?useEncryption={on}&" in blocks["JDBC"]
    assert f"Host=2001:db8::1;Port=31338;UseEncryption={on};" in blocks["ODBC"]
    assert f'uri="{"grpc+tls" if tls else "grpc"}://[2001:db8::1]:31338"' in blocks["ADBC (Python)"]
    for code in blocks.values():
        assert "isableCertificateVerification" not in code and "TLS_SKIP_VERIFY" not in code


@pytest.mark.parametrize(
    "host, tls, attach, ssl",
    [
        ("quack.example", False, "'quack:quack.example:9494'", ", DISABLE_SSL true"),
        ("10.0.0.5", False, "'quack:10.0.0.5:9494'", ", DISABLE_SSL true"),
        ("quack.example", True, "'quack:quack.example:9494'", ""),
        ("localhost", False, "'quack:localhost:9494'", ""),
        ("127.0.0.1", False, "'quack:127.0.0.1:9494'", ""),
        ("::1", False, "'quack:[::1]:9494'", ""),
    ],
)
def test_quack_block_disables_ssl_only_for_a_remote_plain_host(host, tls, attach, ssl):  # R3, R7
    blocks = _blocks(_quack(host, tls))
    assert blocks == {"DuckDB": (
        f"ATTACH {attach} AS qod "
        f"(TYPE quack, TOKEN 'tenant=acme&pool=p1&user=alice&password=<password>'{ssl});"
    )}
    assert "pat=" not in blocks["DuckDB"]


def test_rest_and_console_blocks():  # R8
    assert _blocks(REST) == {
        "curl": f'curl -H "Authorization: Bearer <pat>" "{BASE}/data/v1/tenant/acme/database/<database>/schemas"'
    }
    assert _blocks(Door(4, "Console", True, f"{BASE}/ui")) == {"Browser": f"{BASE}/ui"}


def test_superuser_flag_in_every_data_block():  # R12
    su = SnippetValues("acme", "p1", "alice", tls_verify=False, superuser=True)
    blocks = _blocks(_flight(), su)
    assert "&superuser=true" in blocks["JDBC"]
    assert 'hdr + "superuser": "true",' in blocks["ADBC (Python)"]
    assert ";SUPERUSER=true" in blocks["ODBC"]
    assert "&pool=p1&superuser=true&user=alice&" in _blocks(_quack(), su)["DuckDB"]


@pytest.mark.parametrize(
    "values, tenant, pool, user",
    [
        (SnippetValues("a b&c", "p/1", "al ice", False), "a%20b%26c", "p%2F1", "al%20ice"),
        (values_for(Settings()), "<tenant>", "<pool>", "<user>"),
    ],
    ids=["encoded", "placeholders-raw"],
)
def test_real_values_are_percent_encoded_and_placeholders_raw(values, tenant, pool, user):  # R12
    assert f"&tenant={tenant}&pool={pool}" in _blocks(_flight(), values)["JDBC"]
    assert f"tenant={tenant}&pool={pool}&user={user}&password=<password>" in _blocks(_quack(), values)["DuckDB"]
    assert f"/tenant/{tenant}/database/<database>/schemas" in _blocks(REST, values)["curl"]


@pytest.mark.parametrize("door", [MCP, _flight(), _quack(), REST, Door(4, "Console", True, f"{BASE}/ui")])
def test_every_block_is_secret_free(door):  # Review Focus 4
    settings = Settings(token="qod_pat_SECRET", sql_password="hunter2", tenant="acme", pool="p1", sql_user="alice")
    for _, code in connection_blocks(door, values_for(settings)):
        assert "qod_pat_SECRET" not in code and "hunter2" not in code


def test_every_digit_has_a_maritime_language():
    assert sorted(MARITIME_LANGUAGES) == list(range(10)) and MARITIME_LANGUAGES[2] == "French"
