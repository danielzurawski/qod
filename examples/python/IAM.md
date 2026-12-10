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

Install the AWS IAM extra with `pip install 'qod[aws-iam]'`. For AWS SSO, sign in with
`aws sso login --profile <profile>` and select that AWS profile. The same command uses available
workload credentials when running on AWS.

```sh
AWS_PROFILE=engineering QOD_HOST=warehouse.example.com \
  qod sql --aws-iam --tenant acme --pool analytics 'SELECT 1'
```

The client gets credentials and the region from the AWS SDK and uses the Flight hostname as the
audience. Set `QOD_AWS_IAM_REGION` or `QOD_AWS_IAM_AUDIENCE` for a deployment that uses different
values. AWS IAM mode verifies the Flight server certificate. Set `QOD_TLS_CA_FILE` for a private CA.

Save the connection once in `~/.qod/config.toml` to make the auth mode, target, and TLS trust
part of the connection profile.

```toml
[profiles.warehouse]
aws_iam = true
edge_host = "warehouse.example.com"
tenant = "acme"
pool = "analytics"
```

```sh
qod --profile warehouse sql 'SELECT 1'
```

The [Python example](iam_client.py) reads the same profile and uses the same connection helper.

```sh
uv run --project cli --extra aws-iam examples/python/iam_client.py --profile warehouse
```

The driver uses QoD's session bearer for subsequent RPCs. Opening another connection signs a
fresh proof.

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
