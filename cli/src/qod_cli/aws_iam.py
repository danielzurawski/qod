import base64
import os
import re
from urllib.parse import urlsplit


def aws_iam_authorization(*, region: str, audience: str) -> str:
    try:
        import boto3
        from botocore.auth import SigV4QueryAuth
        from botocore.awsrequest import AWSRequest
    except ImportError as exc:
        raise RuntimeError("Install the AWS IAM extra with `pip install 'qod[aws-iam]'`") from exc

    session = boto3.Session()
    region = region or os.getenv("AWS_REGION") or session.region_name
    if not region:
        raise ValueError("Set an AWS region in your profile or set QOD_AWS_IAM_REGION")
    if not re.fullmatch(r"(?:[a-z]{2}|us-gov)-[a-z]+-[0-9]+", region) or region.startswith("us-iso"):
        raise ValueError("AWS IAM authentication requires a supported regional STS endpoint")
    credentials = session.get_credentials()
    if credentials is None:
        raise RuntimeError("The AWS SDK could not find credentials")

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
