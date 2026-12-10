import argparse
import base64
from pathlib import Path
from urllib.parse import urlsplit

import adbc_driver_flightsql.dbapi as flight_sql
import boto3
from adbc_driver_flightsql import DatabaseOptions
from botocore.auth import SigV4QueryAuth
from botocore.awsrequest import AWSRequest


def iam_authorization(session: boto3.Session, region: str, audience: str) -> str:
    credentials = session.get_credentials()
    if credentials is None:
        raise RuntimeError("No AWS credentials found")
    suffix = "amazonaws.com.cn" if region.startswith("cn-") else "amazonaws.com"
    request = AWSRequest(
        method="GET",
        url=f"https://sts.{region}.{suffix}/?Action=GetCallerIdentity&Version=2011-06-15",
        headers={"x-qod-iam-audience": audience},
    )
    SigV4QueryAuth(credentials.get_frozen_credentials(), "sts", region, expires=60).add_auth(
        request
    )
    query = urlsplit(request.url).query.encode("ascii")
    proof = base64.urlsafe_b64encode(query).rstrip(b"=").decode("ascii")
    return f"Bearer qod_iam_v1_{proof}"


def main() -> None:
    parser = argparse.ArgumentParser(description="Query QoD Flight SQL using an AWS role.")
    parser.add_argument("--uri", required=True, help="QoD grpc+tls://host:port URI")
    parser.add_argument("--region", required=True, help="STS region configured on QoD")
    parser.add_argument("--audience", required=True, help="IAM audience configured on QoD")
    parser.add_argument("--tenant", required=True)
    parser.add_argument("--pool", required=True)
    parser.add_argument("--ca-file", type=Path, help="PEM for a private server CA")
    args = parser.parse_args()
    if urlsplit(args.uri).scheme != "grpc+tls":
        parser.error("--uri must use grpc+tls")

    header = DatabaseOptions.RPC_CALL_HEADER_PREFIX.value
    options = {
        DatabaseOptions.AUTHORIZATION_HEADER.value: iam_authorization(
            boto3.Session(), args.region, args.audience
        ),
        header + "tenant": args.tenant,
        header + "pool": args.pool,
    }
    if args.ca_file:
        options[DatabaseOptions.TLS_ROOT_CERTS.value] = args.ca_file.read_text()
    with flight_sql.connect(args.uri, db_kwargs=options, autocommit=True) as conn:
        with conn.cursor() as cursor:
            cursor.execute("SELECT 1")
            print(cursor.fetchone())


if __name__ == "__main__":
    main()
