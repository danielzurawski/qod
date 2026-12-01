# Security Policy

## Reporting a vulnerability

Please do not open a public issue for a security problem.

Report it privately through GitHub:
[Report a vulnerability](https://github.com/starlake-ai/qod/security/advisories/new).

Include the affected version or commit, the steps to reproduce, and the impact
you observed. Remove any real credentials or data from what you send.

We acknowledge reports on a best-effort basis and will keep you updated until a
fix is released. We credit reporters in the release notes unless they prefer to
stay anonymous.

## Supported versions

Security fixes go to the latest release. Older versions are not patched.

## Scope

In scope: the gateway (authentication, ACL and row/column security enforcement,
the admin API and console, the MCP endpoint, the Flight SQL edge) and the
published container image.

Out of scope: vulnerabilities in DuckDB, DuckLake or other upstream projects
(report them upstream), and findings that need a deployment already configured
insecurely, such as a default admin password left in place.
