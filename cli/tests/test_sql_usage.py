import pytest

from qod_cli.main import app


def test_sql_without_user_is_usage_error(runner):
    result = runner.invoke(app, ["sql", "SELECT 1"])
    assert result.exit_code == 2
    assert "run qod login or set QOD_USER" in result.output


def test_sql_missing_adbc_driver_fails_with_platform_hint(monkeypatch, capsys):
    """No wheels exist for adbc-driver-flightsql on some platforms (Windows on
    ARM64), where pyproject markers skip the dependency: connecting must fail
    with a clear message, not an ImportError traceback."""
    import sys as _sys

    from qod_cli.config import Settings
    from qod_cli.sql import SqlClient

    monkeypatch.setitem(_sys.modules, "adbc_driver_flightsql", None)
    settings = Settings(sql_user="alice", sql_password="pw", tenant="acme", pool="bi")
    with pytest.raises(SystemExit):
        SqlClient.connect(settings)
    err = capsys.readouterr().err
    assert "adbc-driver-flightsql" in err
    assert "ARM64" in err


from qod_cli.config import Settings  # noqa: E402
from qod_cli.sql import credentials  # noqa: E402


def test_pat_in_qod_token_is_sent_as_basic_password():
    s = Settings(token="qod_pat_abc", sql_user="", sql_password="")
    assert credentials(s) == ("token", "qod_pat_abc")


def test_explicit_password_wins_over_token():
    s = Settings(token="qod_pat_abc", sql_user="alice", sql_password="pw")
    assert credentials(s) == ("alice", "pw")


def test_session_token_is_not_a_sql_credential():
    s = Settings(token="eyJhbGciOi.session.jwt", sql_user="alice", sql_password="pw")
    assert credentials(s) == ("alice", "pw")


@pytest.mark.parametrize(
    "args",
    [
        ["--profile", "warehouse", "sql", "SELECT 1"],
        ["sql", "--aws-iam", "--tenant", "acme", "--pool", "bi", "SELECT 1"],
    ],
)
def test_sql_aws_iam_connects_without_prompt(runner, monkeypatch, args):
    from qod_cli.commands import sql_cmd
    from qod_cli.config import save_profile

    save_profile("warehouse", {"aws_iam": True, "tenant": "acme", "pool": "bi"})

    def connect(settings):
        assert settings.aws_iam
        assert settings.sql_user == ""
        assert settings.sql_password == ""
        raise RuntimeError("reached Flight connection")

    monkeypatch.setattr(sql_cmd.SqlClient, "connect", connect)
    result = runner.invoke(app, args)
    assert result.exit_code == 1
    assert "reached Flight connection" in result.output


def test_sql_aws_iam_sends_bearer_with_verified_tls(monkeypatch, tmp_path):
    import adbc_driver_flightsql.dbapi as flight_sql
    from adbc_driver_flightsql import DatabaseOptions
    from qod_cli import sql

    ca = tmp_path / "ca.pem"
    ca.write_text("test CA", encoding="utf-8")
    settings = Settings(
        aws_iam=True,
        edge_host="warehouse.example.com",
        edge_tls_ca_file=str(ca),
        sql_password="saved-password",
        tenant="acme",
        pool="bi",
    )

    def sign(*, region, audience):
        assert region == ""
        assert audience == "warehouse.example.com"
        return "Bearer qod_iam_v1_example"

    def connect(*, uri, db_kwargs, autocommit):
        assert uri == "grpc+tls://warehouse.example.com:31338"
        assert db_kwargs == {
            DatabaseOptions.AUTHORIZATION_HEADER.value: "Bearer qod_iam_v1_example",
            DatabaseOptions.TLS_ROOT_CERTS.value: "test CA",
            DatabaseOptions.RPC_CALL_HEADER_PREFIX.value + "tenant": "acme",
            DatabaseOptions.RPC_CALL_HEADER_PREFIX.value + "pool": "bi",
        }
        assert autocommit
        return object()

    monkeypatch.setattr(sql, "aws_iam_authorization", sign)
    monkeypatch.setattr(flight_sql, "connect", connect)
    sql.SqlClient.connect(settings)


@pytest.mark.parametrize(
    ("settings", "message"),
    [
        (Settings(aws_iam=True, edge_tls=False), "requires Flight SQL over TLS"),
        (Settings(aws_iam=True, superuser=True), "requires a tenant session"),
    ],
)
def test_sql_aws_iam_rejects_incompatible_connection(settings, message):
    from qod_cli.sql import SqlClient

    with pytest.raises(ValueError, match=message):
        SqlClient.connect(settings)


def test_sql_aws_iam_uses_sdk_environment_credentials(monkeypatch):
    import base64
    from urllib.parse import parse_qs

    pytest.importorskip("boto3")
    from qod_cli.aws_iam import aws_iam_authorization

    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "EXAMPLEACCESSKEY0001")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "synthetic-secret")
    monkeypatch.setenv("AWS_SESSION_TOKEN", "synthetic/+token=")
    monkeypatch.setenv("AWS_DEFAULT_REGION", "us-east-1")

    header = aws_iam_authorization(region="", audience="warehouse.example.com")
    prefix = "Bearer qod_iam_v1_"
    assert header.startswith(prefix)
    encoded = header[len(prefix) :]
    query = parse_qs(base64.urlsafe_b64decode(encoded + "=" * (-len(encoded) % 4)).decode())
    assert query["X-Amz-SignedHeaders"] == ["host;x-qod-iam-audience"]
    assert query["X-Amz-Security-Token"] == ["synthetic/+token="]
    assert query["X-Amz-Expires"] == ["60"]
    assert query["X-Amz-Credential"][0].endswith("/us-east-1/sts/aws4_request")
