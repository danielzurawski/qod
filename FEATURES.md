# Quack on Demand features

The full list behind the summary in the [README](README.md). Each table lists what Quack on Demand adds on top of a bare DuckDB process plus a DuckLake catalog.

## Connectivity

| Feature | Description | Added value over DuckDB / DuckLake alone |
|---|---|---|
| Arrow Flight SQL edge (`:31338`) | gRPC endpoint with TLS on by default (auto-generated self-signed cert; drop in a CA-signed one for prod) | DuckDB has no network listener. Any JDBC / ODBC / ADBC / PyArrow / Spark / DBeaver / Power BI / Tableau client connects without a DuckDB library on the client side |
| Native Quack front door (`:9494`) | A plain DuckDB client runs `ATTACH 'quack:host:9494'` and queries remotely, result bytes relayed untouched | Turns a local DuckDB into a thin client of the shared warehouse, with hybrid local-plus-remote joins, while the base tables never leave the server |
| REST data edge (`/data/v1` on `:20900`, opt-in) | Read-only `GET /data/v1/...` over tables and views, JSON or CSV, filters, paging and DuckLake time travel, PAT bearer only | HTTP-only tools read governed data with no driver and no SQL, through the same grants, policies, audit and caps |
| `qod serve <target>` | One command over a `.duckdb` file, a parquet/csv directory, or an object-store prefix, control plane on a bundled embedded Postgres | Zero-install path from "files on disk" to a secured multi-user endpoint |
| Query exports (opt-in) | A tenant user runs one `SELECT` in the background and its whole result lands as one CSV or Parquet file in an object-store folder an admin of their tenant set up, from the CLI, an AI agent (MCP) or REST, with a download link | Users take out a large result without holding keys to the bucket, through their own grants, masks and row policies, each export audited |
| `qod sql` and MCP query | Ad-hoc SQL from the CLI or from an AI agent, with optional `--branch` targeting | Scripted and agentic access share the same auth, ACL and audit path as BI users |

## Authentication and identity

| Feature | Description | Added value |
|---|---|---|
| Pluggable authenticators | Postgres / any JDBC backend (BCrypt passwords), external JWT (HS256 / RS256 / PEM), or OIDC (Keycloak with ROPC, Google, Azure AD, AWS Cognito) | DuckDB has no users. QoD ties every connection to an identity from your IdP |
| [Workload identity for Flight SQL](examples/python/WORKLOAD_IDENTITY.md) | AWS IAM roles, Azure managed identities or service principals and Google Cloud service accounts sign in over ADBC with no password, each mapped per tenant to an existing user | Pipelines on AWS, Azure or Google Cloud reach QoD with their own cloud identity: no stored secret, and the audit names the identity |
| OIDC SSO for the admin console | Browser SSO, JWT session in an HttpOnly cookie | Admin access follows corporate identity |
| Personal access tokens | Self-scoped, tenant-inferred tokens with restrictions such as read-only, one database, or branch-only, and a maximum lifetime set per manager, tenant and user | Least-privilege credentials for agents and CI |
| SCIM 2.0 provisioning | Users and groups pushed by Okta / Entra, authenticated with a tenant-admin personal access token | Joiner-mover-leaver lifecycle drives RBAC membership automatically |
| Account lockout and self-service reset | A sign-in throttle on every account, on by default (from the 5th failed password in a row, a lock doubling from 1 s to 15 min), opt-in lockout after N failed attempts (`QOD_AUTH_LOCKOUT_ENABLED`), single-use emailed reset link over SMTP. Database users can carry an email; an email-format username is its own email | Standard account hygiene the engine cannot provide |
| Forced password change | `mustChangePassword` blocks both the REST login and the FlightSQL handshake until the password is rotated | Onboarding and rotation policies enforced on the wire |
| Revocation kills statements | Revoking a grant or token cancels that principal's in-flight statements | Access removal is immediate, not "at next connect" |

## Authorization and data security

| Feature | Description | Added value |
|---|---|---|
| RBAC graph | Users, roles, groups, role permissions and pool permissions, computed into a cached **EffectiveSet** per session; two gates at handshake (user-scope, pool-access). See the [RBAC model](https://docs.starlake.ai/qod/operating/rbac-model) | Table-level grants for a database that has no `GRANT` statement |
| Per-statement ACL | Each node matches the objects of the plan DuckDB bound (verb collapsed to Read / Write / Ddl) against the session's grants, asking the manager for a signed verdict that it caches; a tenant can hand those decisions to its own OPA policy | Enforcement is independent of the client, and judges what DuckDB actually resolved rather than the SQL text |
| Row-level security | Per-role predicates applied by native RLS as filters on the bound base-table scans, before any mask; a principal holding a row policy cannot write the tables it covers, INSERT included, and gets no row-count estimate from the catalog listings (`QOD_RLS_ENABLED=false` as kill switch) | Same data, different rows per user, with no views to maintain |
| Column-level security and masking | Per-role policies on `catalog.schema.table.column` either **deny** the column or **mask** it through a custom SQL transform, enforced by native CLS on bound source scans, with type-preserving masks and explicit refusals for unsupported policies (`QOD_CLS_ENABLED=false` as kill switch) | Dynamic masking without copying tables |
| Protected-write guard | Fail-closed deny on any write that wraps or references a masked or filtered table | Closes the classic "write it somewhere I can read" bypass |
| Attached-catalog resolution and ATTACH governance | Names judged as DuckDB binds them, on the node; `ATTACH` reserved to superusers; read-only federated catalogs refuse writes to every principal, superusers included | Prevents catalog-alias confusion from leaking cross-tenant data |
| Encryption at rest | `qod database create --encrypted` makes a DuckLake database write encrypted Parquet (DuckLake mints a key per file into its own catalog) or a `duckdb-file` database an AES-256-GCM encrypted file. Create-time only, per database, with `QOD_REQUIRE_ENCRYPTION` as the manager-wide policy gate. | DuckLake supports it but nothing forces it. QoD makes it a policy and keeps the key inside the control plane |
| Audit log | Every statement, admin mutation and autoscale action recorded with its actor, filterable in the console | DuckDB keeps no history of who ran what |

## Serving and routing

| Feature | Description | Added value |
|---|---|---|
| Node pools per tenant-db | Child DuckDB processes (local) or pods (Kubernetes) with roles `READONLY` / `WRITEONLY` / `DUAL` | DuckDB is single-process, single-writer. Pools give many concurrent users a compatible node each |
| Statement classification and least-loaded routing | Each statement is classified READ / WRITE / DDL and sent to a compatible, least-loaded node | Writes are funneled to write-capable nodes so DuckLake's single-writer constraint is enforced for the user, not by the user |
| Cache-aware routing | Reader affinity so repeated scans hit warm nodes | Better cache hit rates than random placement across N processes |
| Self-healing on restart | The registry is reconciled against the runtime backend; dead nodes are respawned before the edge accepts traffic. Full matrix in [Resilience](https://docs.starlake.ai/qod/operating/resilience) | Nothing in DuckDB restarts a crashed engine for you |
| Resume-on-query | A suspended pool wakes on the first statement with a bounded hold | Scale-to-zero without client-side retry logic |
| Distributed queries | Per pool (`qod pool set-split`, off by default; `QOD_SPLIT_ENABLED=false` turns it off on every pool): a large lone `SELECT` over the pool's DuckLake tables runs on several idle nodes as stages that read ranges of the tables' files and exchange rows node to node over Arrow Flight, when the planner predicts a gain. Every task runs as the caller on one DuckLake snapshot; a failed run reruns on one node. The console shows each run's stage graph and node timeline | One DuckDB process uses one machine. QoD turns a pool's idle nodes into one faster query, under the same grants and policies |

Non-force scale-down, stop, delete and suspension wait for the current manager's work on the
draining nodes to finish: FlightSQL statements in flight and, except on suspension, native front
door results the client is still fetching and open native transactions. A scale-down drains only
the nodes it removes; stop, delete and suspension drain the whole pool at once, so new statements
are refused while they wait. New statements to a draining node are refused before dispatch and go
to another node. Statements of an open native transaction still run on its node until COMMIT or
ROLLBACK; a FlightSQL transaction is not waited for, and its statements on a draining node are
refused. A suspension does not wait for native transactions or unread results: a transaction's
next statement wakes the pool and is told the transaction was aborted. Reads the manager runs
without load bookkeeping (catalog and Iceberg previews, data diffs, restore dry runs) are neither
refused nor waited for. The wait is bounded by `QOD_POOL_DRAIN_TIMEOUT_SEC` (default 20 s, below
the `qod` CLI's 30 s REST timeout): past it the nodes are stopped anyway, and a native transaction
left open on one is answered "the transaction's node left the pool" on its next statement.
`force=true` skips the wait on scale, stop and delete. Reconcile, autoscale and hibernation skip a
pool while a drain holds it and take it on a later pass. This is a local drain, not coordination
across manager replicas, and a FlightSQL result stream is not waited for once the node has
answered.

## Multi-tenancy and isolation

| Feature | Description | Added value |
|---|---|---|
| Tenants, tenant-dbs, pools | Registry of tenants, each owning databases (`ducklake`, `duckdb-file`, `memory`) and pools; each DuckLake catalog DB (`${tenant}_${tenantDb}`) is auto-provisioned next to the control-plane DB | DuckLake has no notion of tenant. QoD isolates tenants at the Postgres-database boundary, not just row level |
| Tenant resource caps and quotas | Per-tenant limits on nodes and pools, enforced on every scale action including autoscale | Shared infrastructure without one tenant starving the others |
| In-engine authorization | Every node decides each tenant statement on the plan DuckDB bound for it (tables, views, columns, functions, settings, files), always on and on every pool, with the grants or the tenant's OPA policy | A DuckDB process can read any path its OS user can and runs any function. The node refuses what the user may not reach, wherever it hides in the statement |
| Filtered metadata | `information_schema` and `duckdb_*` catalog functions are filtered to what the principal may see | DuckDB shows every table to everyone. QoD hides what you cannot query |
| Regular-user profile sessions | Non-admin users log into the console for their own usage and statements only | Self-service without exposing the admin plane |

## Data lifecycle on DuckLake

| Feature | Description | Added value |
|---|---|---|
| Snapshot browser and time travel | Browse snapshots, query as-of a snapshot or timestamp from the UI or CLI | DuckLake stores snapshots. QoD makes them navigable without SQL archaeology |
| Table history timeline and data diff | Per-table change feed and diff between two snapshots | Turns raw `ducklake_snapshot_changes` into a reviewable change set |
| Tags and pinning | Named tags on snapshots; pinned snapshots survive maintenance | Human-readable release points that expiry cannot delete |
| Undrop | Recover a dropped table from an earlier snapshot | Operational safety net on top of DuckLake's retention |
| Restore and rollback | Roll a database back to a snapshot as a new snapshot | Point-in-time recovery as a one-liner |
| Managed maintenance | Scheduled expire-snapshots, merge-adjacent-files, cleanup-old-files and orphan sweep, leader-gated | DuckLake ships the functions; QoD schedules them, respects pins, and skips branches |
| Branches for agents and pipelines | `qod branch create` clones a DuckLake database at its current head without copying data (the branch reads the parent's Parquet in place and writes its own files), served by its own pool. Agents target it with the FlightSQL `branch` connection header or the MCP `branch` argument, review the change set (`qod branch changes` / `diff`, or the tenant page's Branches tab), propose a merge, and a *different* human merges it into main in one stamped, tagged snapshot (every table the branch modified merges cell by cell, and a conflict refuses the merge unless the proposal names a winner). A branch-only personal access token (`--branch-only`) makes writes on the live database impossible for that agent. Maintenance on main never expires a snapshot a live branch was forked from | Git-style workflow for agents and pipelines that DuckLake does not have |
| Database init SQL | Per-database or per-pool SQL run at node spawn | Consistent extensions, settings and secrets on every node |

## Storage and federation

| Feature | Description | Added value |
|---|---|---|
| Per-database object-store credentials | Each database carries its own endpoint and keys, injected as node secrets | Multiple buckets and clouds behind one gateway |
| Managed object storage | QoD provisions an id-keyed bucket prefix, with a retention window and purge sweep on delete | Self-service databases with no bucket plumbing by the user |
| Statement-level federation | Registered external sources (Postgres, MySQL, other catalogs) attached on the nodes, secrets resolved per source | Federated queries governed by the same ACL |
| External Iceberg REST catalogs | Attach Iceberg catalogs next to DuckLake, with SQL screening | One endpoint over lakehouse formats you did not create |
| Default metastore sparse create | Metastore keys omitted at create resolve from the manager defaults | Fewer secrets to hand around |

## Elasticity and high availability

| Feature | Description | Added value |
|---|---|---|
| Pool suspend / resume | Scale to zero keeping the role distribution; wake on REST, query, module, or idle policy | Pay for compute only while queried |
| Idle hibernation | Leader-gated sweep suspends pools after an idle window | Automatic cost control per pool |
| Demand scale-out | Owner-declared min / max band; readers added under load and shed when quiet | Elastic read capacity with a hard cap and quota gating |
| Active-active manager HA | N managers on Kubernetes or a fleet of servers, Postgres advisory locks elect one leader for the singleton work and one node leader per node protocol, caches synced by LISTEN / NOTIFY | No single point of failure for the control plane |
| Kubernetes backend | Pod plus Service per node, Secrets for tokens, federation SQL and metastore passwords, pod resources and templates, registry-drift healing | Production deployment shape, with the local backend for a single box |

## Operability and administration

| Feature | Description | Added value |
|---|---|---|
| React admin console | `http://localhost:20900/ui/`: left sidebar with a tenant switcher, tenant-scoped pages with bookmarkable URLs (`/ui/t/acme/pools`), Quick Connect for tenant members (`/ui/connect`: a database, a pool, one token, the setup of each tool), tenant / pool / user CRUD, per-user "Effective permissions" drilldown, live node dashboard (in-flight, total served, EWMA latency), incident-response actions | Ops visibility DuckDB never had |
| Python CLI `qod` | Full REST parity with a pytest gate, profiles, install via `uvx` and PyPI | Scriptable operations, same contract as the API |
| Admin REST API | Every operation guarded by a session from `/api/auth/login` (`qod login`) or a personal access token, sent as `X-API-Key` (the browser rides an HttpOnly cookie), tenant scope checked on every RBAC endpoint | Automation hook for IaC and portals |
| SQL admin dialect | Administer users, grants and pools over FlightSQL itself | DBA tools become admin tools |
| MCP server for AI agents | `POST /mcp`: agents authenticate with a personal access token (self-scoped, tenant-inferred), and reach the full admin control plane (identity, access, pools and nodes, databases, maintenance and tags, time travel, federation, manifest, PATs, telemetry) gated by the same server-side guards as REST. See `skills/quack-on-demand/SKILL.md` ("Administering over MCP") | Agent-native administration and querying |
| Manifest YAML export / import | Whole-perimeter config as YAML with round-trip and fragments | GitOps for tenants, pools, grants and federation |
| Observability | Prometheus `/metrics`, or push to CloudWatch / Azure Monitor / GCP. Ships two Grafana dashboards: [single-node](deploy/observability/grafana-dashboard-single.json) and [Kubernetes](deploy/observability/grafana-dashboard-k8s.json). Statement history and trends in the console | Per-node latency, in-flight and served counters that an embedded engine does not expose |
| Usage accounting and metering | Per-tenant and per-user usage, statement history | Chargeback and hosted billing inputs |
| Incident response | Reader eviction, node restart, pool stop, blunt node reset | Operator levers for a live fleet |
| Manager module SPI | Jars on the classpath add tables, endpoints, SPA mounts, event sinks and leader-gated tasks | Hosted-service extensions without forking |
| Configuration | Every config key is overridable via a `QOD_*` env var | Twelve-factor deployment out of the box |
| Distribution | One command (`uvx`), a jar or Docker, native Linux / Apple Silicon macOS / Windows including ARM, GitHub Releases, Claude Code plugin with the operator runbook | Install path measured in one command |

What QoD does not do yet: task-level retries and a shuffle through object storage. A distributed run streams rows between a few nodes up to a few dozen and reruns on one node when it fails, so workloads that need hundreds of workers still belong to Trino or Dremio.

## Data residency - the base tables never leave the server

When Power BI or Tableau connect with a **live / DirectQuery** connection, each user interaction issues SQL over the FlightSQL wire. The query runs on a Quack node, against DuckLake data that stays in your object storage, and only the *result rows* stream back as an Arrow batch. The base tables never cross the trust boundary onto the analyst's machine.

```mermaid
flowchart LR
    subgraph client["BI client (Power BI / Tableau)"]
        bi["user / password<br/>or OAuth (OIDC / JWT)"]
    end

    subgraph server["Quack on Demand · your infrastructure"]
        edge["FlightSQL edge :31338<br/>Quack front door :9494<br/>REST data edge /data/v1 :20900<br/>authn + policies"]
        node["Quack nodes (qod-node)<br/>DuckDB + DuckLake<br/>per-statement authorization"]
        store[("Postgres catalog +<br/>object storage<br/>S3 · GCS · FS")]
        edge --> node
        node -. data at rest .-> store
    end

    bi -- "SQL over TLS" --> edge
    edge -- "Arrow result rows only" --> bi
```

> **Live / DirectQuery only.** Power BI **Import** mode and Tableau **extract** mode copy the full dataset into a local `.pbix` / `.hyper` file by design - that data lands on the client regardless of the gateway. Use a live / DirectQuery connection when server-side residency is the goal.
