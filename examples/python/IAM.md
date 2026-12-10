# AWS IAM authentication for Flight SQL

QoD Flight SQL clients can open sessions using AWS assumed-role credentials from sources such as
workload identity, instance profiles or IAM Identity Center (AWS SSO). The client signs an AWS STS
`GetCallerIdentity` request with its current credentials. QoD sends that request to STS, verifies the
returned identity against its role mappings and opens a normal tenant session. QoD applies the
mapped user's existing pool and SQL grants.

## Configure the manager

Add an optional `quack-flightsql.iam` block to the manager's HOCON configuration. For a JVM
configuration override, use `-Dconfig.file=/path/to/qod.conf` and include the bundled
`application.conf` for the defaults.

```hocon
include classpath("application.conf")

quack-flightsql.iam {
  region = "us-east-1"
  audience = "warehouse.example.com"
  mappings = [
    { tenant = "acme", roleArn = "arn:aws:iam::123456789012:role/ExampleReader", username = "reader" }
  ]
}
```

- Leave Flight SQL TLS enabled. Configure a certificate the clients trust and permit outbound HTTPS
  from the manager to the configured regional STS endpoint.
- Choose an audience unique to this deployment. Use the same region, audience and mappings on
  every manager replica. Start or restart the managers to load changes.
- Use the QoD tenant ID and an existing, enabled tenant username. Configure that user's pool and SQL
  permissions in QoD. Every session of the mapped AWS role shares that QoD identity. Use separate
  roles and mappings when access or audit identities must differ.
- Specify the AWS partition, account and role name in pathless IAM ARN form. For a role with an IAM
  path, including an Identity Center permission set role, omit the path and keep the exact role
  name including its suffix. STS returns the role name and session name, with no IAM path.
- Keep your management login configured. The optional block adds a tenant-only Flight SQL
  authentication method alongside the existing methods. IAM users still send the `tenant` and
  `pool` headers.

## Connect from a client

The [Python example](iam_client.py) uses the AWS SDK credential chain and the
ADBC Flight SQL driver's authorization header option. If you use an Identity Center profile, run
`aws sso login --profile <profile>` first and select the profile with `AWS_PROFILE`. Workload
credentials are discovered by the SDK when the workload environment provides them.

```sh
uv run --with boto3 --with adbc-driver-flightsql --with pyarrow \
  examples/python/iam_client.py \
  --uri grpc+tls://warehouse.example.com:31338 --region us-east-1 \
  --audience warehouse.example.com --tenant acme --pool analytics
```

Add `--ca-file` for a privately issued certificate. Pass the server's returned
`authorization` bearer on subsequent RPCs, as ADBC does. Generate a fresh proof when opening
a new session or recovering from an expired session.

### Wire format

1. Presign an HTTPS GET to `https://sts.<region>.amazonaws.com/` (use `amazonaws.com.cn` for
   China regions) for the AWS Query API with `Action=GetCallerIdentity` and `Version=2011-06-15`.
   Use SigV4 with service `sts`, the configured region, and a lifetime of at most 60 seconds.
   Include the session token when signing with temporary credentials. Sign the `host` and
   `x-qod-iam-audience` headers, with the latter set to the configured audience.
2. Encode the raw query string without its leading `?` as unpadded base64url. Send it as
   `authorization: Bearer qod_iam_v1_<encoded-query>` over TLS. Treat the proof like a credential
   for its short replay window.
3. QoD verifies the proof against STS and returns a Flight SQL session bearer. The normal Flight
   SQL session TTL applies after the AWS credential expires or the IAM mapping changes. Use
   QoD's user and grant revocation for existing access.
