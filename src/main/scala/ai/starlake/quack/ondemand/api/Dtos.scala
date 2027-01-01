package ai.starlake.quack.ondemand.api

import ai.starlake.quack.model.{NodePlacement, NodeToleration, PoolCohort, RoleDistribution}
import ai.starlake.quack.ondemand.federation.iceberg.IcebergRestConfig
import ai.starlake.quack.ondemand.federation.rdbms.RdbmsConfig
import io.circe.{Codec, Decoder, DecodingFailure, Encoder, Json}
import io.circe.derivation.{Configuration, ConfiguredCodec}
import io.circe.generic.semiauto.{deriveCodec, deriveDecoder, deriveEncoder}

final case class NodeTolerationDto(
    key: String,
    operator: String = "Equal",
    value: Option[String] = None,
    effect: Option[String] = None
)
final case class NodePlacementDto(
    nodeSelector: Map[String, String] = Map.empty,
    tolerations: List[NodeTolerationDto] = Nil
)
final case class PoolCohortDto(
    placement: NodePlacementDto = NodePlacementDto(),
    distribution: RoleDistribution
)

object PoolCohortDto:
  def fromModel(c: PoolCohort): PoolCohortDto =
    PoolCohortDto(
      placement = NodePlacementDto(
        nodeSelector = c.placement.nodeSelector,
        tolerations =
          c.placement.tolerations.map(t => NodeTolerationDto(t.key, t.operator, t.value, t.effect))
      ),
      distribution = c.distribution
    )
  def toModel(d: PoolCohortDto): PoolCohort =
    PoolCohort(
      placement = NodePlacement(
        nodeSelector = d.placement.nodeSelector,
        tolerations =
          d.placement.tolerations.map(t => NodeToleration(t.key, t.operator, t.value, t.effect))
      ),
      distribution = d.distribution
    )

final case class CreatePoolRequest(
    tenant: String,
    tenantDb: String,
    pool: String,
    size: Int,
    roleDistribution: RoleDistribution,
    // Hibernation window in seconds: -1 (default) inherits the manager-wide
    // quack-on-demand.hibernation default, 0 opts this pool out, a positive value
    // sets its idle window (5-minute floor applied by the sweep).
    idleTimeoutSec: Int = -1,
    maxConcurrentPerNode: Int = 0,
    // Optional placement plan. When empty, the supervisor schedules
    // every node with no constraint. When non-empty, the per-cohort
    // RoleDistributions must sum to `roleDistribution` and the total
    // count must equal `size`. Ignored in non-K8s mode.
    cohorts: List[PoolCohortDto] = Nil,
    // When true, the pool is persisted with `disabled = true` so the
    // FlightSQL edge rejects fresh handshakes until enabled. Nodes are
    // still spawned (the pool is "warm but not serving"); this matches
    // the semantics of `setPoolDisabled` applied after the fact.
    disabled: Boolean = false,
    // When true, the pool is persisted suspended and NO nodes are spawned;
    // the first statement (or POST /api/pool/resume) cold-starts it.
    startSuspended: Boolean = false,
    /** Free-form per-pool SQL prepended to the resolved federation blob and shipped to
      * spawn-quack-node.sh via the node's `$extraSetupSql` env var. PRAGMAs / SET / INSTALL / LOAD
      * live here ("SET memory_limit='8GB'", "INSTALL httpfs", etc.); ATTACH aliases live on
      * federation sources. Empty by default. Editing on a running pool takes effect on the NEXT
      * node spawn (scale-up, crash-recovery, manual restart); running nodes keep their old setup.
      */
    initSql: Option[String] = None,
    cpu: String = "",
    memory: String = "",
    podTemplateYaml: String = "",
    /** Owner-declared demand scale-out band. Both bounds must be set together (one-sided is refused
      * with 400 `invalid_band`); both absent = fixed size, the pool never autoscales. Validated by
      * [[ai.starlake.quack.model.AutoscaleBand.validate]] against the requested distribution/size
      * and the manager's `autoscale.hardCap`. Elastic pools cannot carry authored cohorts (scaling
      * clears them).
      */
    minNodes: Option[Int] = None,
    maxNodes: Option[Int] = None,
    // Distributed queries: off by default.
    split: Boolean = false
)

/** One declared catalog that is not attached on a node, with the DuckDB error that says why.
  * Populated from the in-memory AttachStatusRegistry, so it reflects THIS manager replica's view of
  * ITS OWN process state: under HA each replica verifies only the nodes it tracks, so the same node
  * can show a different (or absent) failure list depending on which replica answered the request.
  */
final case class CatalogAttachFailureDto(
    alias: String,
    error: String,
    at: String,
    attempts: Int
)

final case class NodeInfo(
    nodeId: String,
    role: String,
    host: String,
    port: Int,
    maxConcurrent: Int = 0,
    // Live metrics from NodeLoadTracker. inFlight = currently executing,
    // totalServed = lifetime counter since manager start, avgDurationMs =
    // EWMA of completed-statement latency. healthy/draining mirror the
    // tracker for UI status badges. p50/p95/p99 are sampled over a
    // rolling 256-statement window per node - see LatencyRing.
    inFlight: Int = 0,
    totalServed: Long = 0L,
    avgDurationMs: Double = 0.0,
    p50Ms: Double = 0.0,
    p95Ms: Double = 0.0,
    p99Ms: Double = 0.0,
    healthy: Boolean = true,
    draining: Boolean = false,
    // Operator quarantine, mirrored from NodeLoad for the UI badge and action toggle.
    quarantined: Boolean = false,
    // DuckDB engine internals scraped by the HealthProbe (EngineStats): buffer-manager
    // memory, temp storage, and live spill files. None until the first successful scrape.
    duckdbMemoryBytes: Option[Long] = None,
    duckdbTempStorageBytes: Option[Long] = None,
    duckdbSpillFiles: Option[Long] = None,
    duckdbSpillBytes: Option[Long] = None,
    // Declared catalogs that failed to ATTACH on this node (Iceberg REST today). Empty is the
    // healthy case; a non-empty list means the node serves everything EXCEPT these catalogs.
    catalogAttachFailures: List[CatalogAttachFailureDto] = Nil,
    // Fleet mode only: the server hosting the node and its liveness
    // (reachable | unreachable | dead). None on every other runtime.
    serverName: Option[String] = None,
    serverState: Option[String] = None,
    // Why the node is unhealthy, while it is (None when healthy): a fixed code (unreachable,
    // database_closed, probe_lost, probe_refused, file_not_attached, schema_missing,
    // handle_refused, unenforced, local_files_on, probe_error, statement_failed, fleet_leftover,
    // foreign_row), one line written by the manager (never a node's own error text) and when the
    // run of failures began, ISO-8601. lastProbeAt is the health probe's last answer for it.
    unhealthyReason: Option[String] = None,
    unhealthyDetail: Option[String] = None,
    unhealthySince: Option[String] = None,
    lastProbeAt: Option[String] = None,
    // Claims of distributed runs on this node, each running one of the run's tasks: the node works
    // although no statement of its own is in flight. Replica-local, like the other metrics.
    runClaims: Int = 0,
    // Tasks of distributed runs this node answered, and their summed time from send to answer.
    // Counted apart from statements: neither is in totalServed, avgDurationMs or the percentiles.
    // Replica-local, like the other metrics.
    tasksRun: Long = 0L,
    taskTimeMs: Long = 0L
)

final case class PoolResponse(
    tenant: String,
    tenantDb: String,
    pool: String,
    nodes: List[NodeInfo],
    status: String, // ready | disabled | blocked
    metastore: Map[String, String] =
      Map.empty, // effective metastore inherited from the tenant-db, password redacted
    disabled: Boolean = false,  // when true, the edge rejects fresh handshakes targeting this pool
    suspended: Boolean = false, // scale-to-zero state; wakes on first statement
    id: String = "", // qodstate_pool.id; needed by RBAC pool-grant UI to map (tenant, pool) -> id
    cohorts: List[PoolCohortDto] = Nil, // persisted placement plan, empty when none was supplied
    initSql: String = "",               // operator-authored init SQL; empty when none was supplied
    cpu: String = "",                   // Kubernetes cpu request=limit; empty when unset
    memory: String = "",                // Kubernetes memory request=limit; empty when unset
    // Owner-declared demand scale-out band; both None on a fixed-size pool.
    minNodes: Option[Int] = None,
    maxNodes: Option[Int] = None,
    // Fleet: slots the distribution wants that no node fills yet, and why the last spawn attempt
    // left them pending ("none_free" | "none_upgraded" | "none_fits" | "none_match", the most
    // pressing of a batch);
    // 0 / None on every other backend. A dead node kept on its unreachable server because no
    // other is free is a node, not a pending slot: it does not count in `pending`, but
    // `pendingReason` still says why it was not moved. That kept-dead record is replica-local
    // too: under HA a follower shows `pending = 0` and no reason for a pool whose only node sits
    // on a dead server.
    // `pendingReason` is replica-local (it explains the last spawn attempt of the replica that
    // answers): under HA a follower may report pending > 0 with pendingReason = None.
    pending: Int = 0,
    pendingReason: Option[String] = None,
    // The sentence behind pendingReason: servers by state and the next command. Replica-local too.
    pendingDetail: Option[String] = None,
    // Read-only: whether initSql was written by a superuser or the manager (nodes run it as
    // written) rather than a tenant admin (nodes run it under the tenant initSql allowlist).
    initSqlTrusted: Boolean = false,
    // Set on a create whose tenant-admin initSql this manager could not check (see TenantDbResponse).
    initSqlWarning: Option[String] = None,
    // When `status` is `blocked`: why the pool's database is blocked and the fix. Its nodes are
    // never started, so any node listed is a stale record of an earlier run. Replica-local: an HA
    // follower runs no DuckLake init, so it reports `ready` for a block only that init finds, and a
    // local data path with local files off as `blocked`, as it reads that from the row.
    // With any other `status`: each node the health probe holds out of routing, as it did not show
    // local files off (QOD_NODE_ALLOW_LOCAL_FILES=false), and the fix. Replica-local too.
    statusDetail: Option[String] = None,
    // Whether the pool's distributed queries are on.
    split: Boolean = false,
    // The pool's own statement time limit in seconds, null when it takes the manager's, 0 for none.
    statementTimeoutSec: Option[Int] = None,
    // Whether a superuser set it: one a tenant admin set never runs past the manager's limit.
    statementTimeoutBySuperuser: Boolean = false,
    // The limit its statements run under: the pool's, else the manager's. Null: no limit.
    effectiveStatementTimeoutSec: Option[Int] = None,
    // Whether every query export of the pool's database runs on this pool.
    exports: Boolean = false
)

/** POST /api/pool/setInitSql: replace a pool's initSql (CONTRACT Addendum 4 item 27). A tenant
  * admin's is judged by the tenant initSql allowlist (400 init_sql_refused); a superuser's is
  * trusted. Takes effect on the next node spawn.
  */
final case class SetPoolInitSqlRequest(
    tenant: String,
    tenantDb: String,
    pool: String,
    initSql: String
)

final case class SetPoolResourcesRequest(
    tenant: String,
    tenantDb: String,
    pool: String,
    cpu: String,
    memory: String
)

final case class SetPoolTemplateRequest(
    tenant: String,
    tenantDb: String,
    pool: String,
    podTemplateYaml: String
)

/** Sets or clears the pool's demand scale-out band. Both bounds Some = set (validated against the
  * pool's CURRENT distribution and size); both None = clear back to fixed size; one-sided is
  * refused with 400 `invalid_band`.
  */
final case class SetPoolAutoscaleRequest(
    tenant: String,
    tenantDb: String,
    pool: String,
    minNodes: Option[Int] = None,
    maxNodes: Option[Int] = None
)

/** POST /api/pool/setSplit: turns a pool's distributed queries on or off. Applies from the pool's
  * next statement, on every replica.
  */
final case class SetPoolSplitRequest(tenant: String, tenantDb: String, pool: String, split: Boolean)

/** POST /api/pool/setExports: every query export of the pool's database runs on this pool, or, with
  * `enabled` false, it no longer does. On, it turns the switch off for the database's other pools.
  * Applies to the exports started next, on every replica; one that runs stays on its pool.
  */
final case class SetPoolExportsRequest(
    tenant: String,
    tenantDb: String,
    pool: String,
    enabled: Boolean
)

/** POST /api/pool/setStatementTimeout: the pool's own statement time limit, in seconds
  * (GHSA-5px6-7m8w-p99q). Absent (null) takes the manager's `QOD_STATEMENT_TIMEOUT_SEC`; 0 is no
  * limit. A tenant admin may set from 1 up to the manager's limit, or take the manager's; only a
  * superuser sets more, or none. Applies from the pool's next statement, on every replica.
  */
final case class SetPoolStatementTimeoutRequest(
    tenant: String,
    tenantDb: String,
    pool: String,
    statementTimeoutSec: Option[Int] = None
)

final case class ScalePoolRequest(
    tenant: String,
    tenantDb: String,
    pool: String,
    targetSize: Int,
    roleDistribution: RoleDistribution,
    force: Boolean = false
)

final case class StopPoolRequest(
    tenant: String,
    tenantDb: String,
    pool: String,
    force: Boolean = false
)

final case class DeletePoolRequest(
    tenant: String,
    tenantDb: String,
    pool: String,
    force: Boolean = false
)

final case class SuspendPoolRequest(tenant: String, tenantDb: String, pool: String)
final case class ResumePoolRequest(tenant: String, tenantDb: String, pool: String)

final case class PoolListResponse(pools: List[PoolResponse])

/** One pool of `GET /api/profile/pools`: the identifying fields and the `status` values of
  * `/api/pool/list`, and nothing else (no nodes, sizes, settings or flags).
  */
final case class ProfilePool(tenant: String, tenantDb: String, pool: String, status: String)
final case class ProfilePoolsResponse(pools: List[ProfilePool])

/** One database of `GET /api/profile/databases`: a database of the caller's tenant holding a pool
  * the caller may connect to (the pools `/api/profile/pools` lists), with the `tableCount` the
  * database list shows (-1 for a node-held catalog, None when the catalog could not be read), and
  * `branchOf`, the parent database's id, on a branch.
  */
final case class ProfileDatabase(
    tenant: String,
    tenantDb: String,
    tableCount: Option[Int],
    branchOf: Option[String]
)
final case class ProfileDatabasesResponse(databases: List[ProfileDatabase])
final case class HealthResponse(status: String, poolsCount: Int, nodesCount: Int)

final case class ClientConfigResponse(
    flightSqlHost: String, // may be "0.0.0.0" - UI should substitute window.location.hostname
    flightSqlPort: Int,
    flightSqlTls: Boolean,
    // The native Quack front door (DuckDB `ATTACH 'quack:host:port'`). Host follows the same
    // 0.0.0.0 substitution rule as flightSqlHost; port 0 when the front door is disabled.
    quackEnabled: Boolean = false,
    quackHost: String = "",
    quackPort: Int = 0,
    quackTls: Boolean = false,
    // True iff any basic / bearer auth provider is configured. When false,
    // the UI skips the login screen entirely (there's no credential
    // backend to validate against; `/api/auth/login` would 503).
    authEnabled: Boolean = true,
    // True iff the runtime backend is Kubernetes (i.e. supports
    // nodeSelector / tolerations placement). The UI hides the per-pool
    // cohort/placement controls when false.
    placementSupported: Boolean = false,
    // True iff the runtime backend is fleet (QOD_RUNTIME_TYPE=fleet). The UI shows the
    // Fleet servers page only when true.
    fleetEnabled: Boolean = false,
    // "db" or "oidc". When "oidc" the UI renders no password form and instead
    // redirects to /api/auth/oidc/start.
    identitySource: String = "db",
    // Best-effort label for the SSO provider (the issuer host, e.g.
    // "accounts.google.com"); empty in db mode. Cosmetic only (UI copy).
    ssoProviderName: String = "",
    // True iff telemetry.store != none; the UI uses this to show or hide
    // the audit-log page.
    telemetryEnabled: Boolean = true,
    // True iff distributed queries can run on this manager (QOD_SPLIT_ENABLED); a pool also needs
    // its own `split`. The console shows the nodes' task counters only where both hold.
    splitEnabled: Boolean = false,
    // Starlake base URL when the SSO integration is on (SL_ENABLED=true and SL_URL
    // non-empty); None otherwise. The UI renders the Starlake menu link only when set.
    starlakeUrl: Option[String] = None,
    // The sidebar links the loaded modules declare (ManagerModule.consoleLinks), in module load
    // order then declaration order; the console shows each to its audience.
    consoleLinks: List[ConsoleLinkView] = Nil,
    // The OAuth issuer of MCP while chat clients may sign in with OAuth (QOD_MCP_OAUTH_ENABLED);
    // None otherwise. The console shows Connected apps, the tenant's switch and Quick Connect's
    // chat connector only while it is set; a tenant's URL is `<issuer>/mcp/t/<tenant id>`.
    mcpOAuthIssuer: Option[String] = None
)

/** A module's console sidebar link: `audience` is `tenant`, `staff` or `everyone`; `group` is `top`
  * or `audit`.
  */
final case class ConsoleLinkView(
    module: String,
    id: String,
    label: String,
    href: String,
    audience: String,
    group: String = "top"
)

/** One row of the admin UI Config page: a single scalar from `application.conf` with its env-var
  * override and a short description. `value` is masked (`"(set)"` / `"(unset)"`) when `sensitive`
  * is true.
  */
final case class ConfigEntryView(
    path: String,
    envVar: String,
    description: String,
    value: String,
    sensitive: Boolean,
    isSet: Boolean
)

final case class ConfigListResponse(entries: List[ConfigEntryView])

final case class ManifestImportSummary(
    tenants: Int,
    tenantDbs: Int,
    pools: Int,
    roles: Int,
    groups: Int,
    users: Int
)

final case class SetMaxConcurrentRequest(
    tenant: String,
    tenantDb: String,
    pool: String,
    nodeId: String,
    max: Int
)
final case class NodeOpRequest(tenant: String, tenantDb: String, pool: String, nodeId: String)

/** Fleet heartbeat from `qod fleet join` (POST /api/fleet/heartbeat). `state` is one of none | starting | running
  * | failed | stopped; `startedAt` is ISO-8601.
  */
final case class FleetNodeReportDto(
    assignmentEpoch: Long,
    nodeId: Option[String],
    state: String,
    pid: Option[Long],
    error: Option[String],
    startedAt: Option[String],
    action: Option[String] = None,
    // Hex SHA-256 of the token of the assignment this report is about.
    tokenSha256: Option[String] = None
)
final case class FleetHeartbeatRequest(
    name: String,
    advertiseHost: String,
    nodePort: Int,
    qodVersion: Option[String],
    os: Option[String],
    duckdbVersion: Option[String],
    cpus: Option[Int],
    memoryBytes: Option[Long],
    node: FleetNodeReportDto,
    labels: Option[Map[String, String]] = None,
    // The node protocol of the qod-node the join process runs; None from an earlier release, whose
    // server the manager then neither claims nor hands an assignment.
    nodeProtocol: Option[Int] = None
)
final case class FleetPoolKeyDto(tenant: String, tenantDb: String, pool: String)

/** The manager's extension policy for the node (spec decision 17), as the join process hands it to
  * the spawn script. Derived per heartbeat from `quack-on-demand.nodeExtensions`, never stored.
  */
final case class FleetNodeExtensionsDto(
    allowCommunity: Boolean,
    allowUnsigned: Boolean,
    autoinstallKnown: Boolean
)

/** Whether the node may open local files, as the join process hands it to the spawn script. Derived
  * per heartbeat from `quack-on-demand.nodeFiles`, never stored.
  */
final case class FleetNodeFilesDto(allowLocal: Boolean)

/** The manager's decide limits for the node, as the join process hands them to qod-node. Derived
  * per heartbeat from `quack-on-demand.nodeAuthzLimits`, never stored.
  */
final case class FleetNodeAuthzLimitsDto(decideTimeoutMs: Int, cacheEntries: Int)
final case class FleetAssignmentDto(
    epoch: Long,
    nodeId: String,
    poolKey: FleetPoolKeyDto,
    port: Int,
    token: String,
    authzKey: String,
    kind: String,
    env: Map[String, String],
    resourceSql: String,
    objectStoreSql: String,
    extraSetupSql: String,
    nodeExtensions: FleetNodeExtensionsDto,
    nodeFiles: FleetNodeFilesDto,
    authzLimits: FleetNodeAuthzLimitsDto,
    tenantDbInitSql: String,
    tenantDbInitTrusted: Boolean,
    tenantPoolInitSql: String,
    tenantPoolInitTrusted: Boolean,
    // The manager's default-store credentials (secret files on the server) and settings (spawn
    // env), empty for a node whose database has a store of its own.
    storeSecrets: Map[String, String],
    storeEnv: Map[String, String]
)

/** `approval` is approved | pending: a pending server gets no assignment until it is approved (`qod
  * fleet approve`, or its address added to QOD_FLEET_AUTO_APPROVE).
  */
final case class FleetHeartbeatResponse(
    heartbeatSec: Int,
    assignment: Option[FleetAssignmentDto],
    approval: String,
    // The answering manager's node protocol. A manager that names one answers "no assignment" to a
    // server of another protocol only when the shared store holds no claim for it (with a claim it
    // answers 409), so a server acts on that answer whatever the number. A manager that names none
    // (0.20.0 or earlier) also withholds an assignment it holds, and is not believed.
    nodeProtocol: Option[Int] = None
)

/** One fleet server (GET /api/fleet/servers). `liveness` is reachable | unreachable | dead;
  * `silentSeconds` is measured on the database clock. The pool key fields come from the current
  * assignment and are None while the server is idle.
  */
final case class FleetServerDto(
    name: String,
    advertiseHost: String,
    nodePort: Int,
    liveness: String,
    silentSeconds: Long,
    unschedulable: Boolean,
    assignedNodeId: Option[String],
    tenant: Option[String],
    tenantDb: Option[String],
    pool: Option[String],
    nodeState: String,
    nodeError: Option[String],
    qodVersion: Option[String],
    duckdbVersion: Option[String],
    cpus: Option[Int],
    memoryBytes: Option[Long],
    joinedAt: String,
    lastHeartbeatAt: String,
    approval: String,           // approved | pending
    approvedBy: Option[String], // auto | upgrade | the approving admin
    approvedAt: Option[String],
    sourceAddr: Option[String],        // resolved address of the latest heartbeat
    approvedSource: Option[String],    // the source an approved server is bound to
    nodeAction: Option[String] = None, // suggested fix for nodeError, from qod fleet join
    labels: Map[String, String] = Map.empty
)
final case class FleetServerListResponse(servers: List[FleetServerDto])
final case class FleetServerOpRequest(name: String)

final case class ActiveStatementInfo(
    id: String,
    user: String,
    tenant: String,
    pool: String,
    nodeId: String,
    sql: String,
    startedAt: String, // ISO-8601 UTC
    elapsedMs: Long
)
final case class ActiveStatementsResponse(statements: List[ActiveStatementInfo])
final case class KillStatementRequest(id: String)
final case class KillStatementResponse(status: String) // accepted | already-completed

/** A suggested fix attached to an error. `where` is `manager` (any host with an admin qod profile)
  * or `server` (the fleet server named in the error's `details("server")`). Several actions on one
  * error are alternatives; a fix that takes several steps is one action whose `note` names the
  * rest.
  */
final case class ErrorAction(where: String, command: String, note: Option[String] = None)

/** `details` (facts), `actions` (suggested fixes) and `retryable` (false when no wait can fix it)
  * are optional and left out of the JSON when unset, so a body that sets none of them is
  * byte-identical to the two-field shape every client already parses.
  */
final case class ErrorResponse(
    error: String,
    message: String,
    details: Option[Map[String, String]] = None,
    actions: Option[List[ErrorAction]] = None,
    retryable: Option[Boolean] = None
)

final case class TenantRequest(
    // Slug key (required): a lowercase identifier that IS the tenant's one
    // key, used in URLs, sessions, scope checks, and FKs. e.g. "acme".
    id: String,
    // Free-form human label (caps / spaces allowed). Defaults to `id` when
    // empty. e.g. "Acme Corporation".
    displayName: String = "",
    // Auth provider for every user in this tenant. One of
    // {db, keycloak, google, azure, aws}; defaults to `db` so existing
    // wire callers and the bootstrap path keep working.
    authProvider: String = "db",
    // Provider-specific config. Empty for `db`; for OIDC providers
    // expect `issuer` (full URL) plus one of `realm` / `hd` /
    // `tenantId` / `userPoolId`.
    authConfig: Map[String, String] = Map.empty
)
final case class TenantResponse(
    // The slug key. Also exposed as `id` (identical) for callers that key on
    // either field; both hold the slug.
    name: String,
    id: String,
    // Free-form human label. May differ from `id` (e.g. "Acme Corporation").
    displayName: String,
    // Pool natural keys under this tenant, formatted as `tenantDb/pool`
    // (the tenant prefix is implicit). Storage configuration lives on
    // `qodstate_tenant_db` rows, not here.
    pools: List[String],
    disabled: Boolean = false,
    authProvider: String = "db",
    authConfig: Map[String, String] = Map.empty,
    // Data-access authorization (per-tenant OPA). aclMode None = the manager default
    // (QOD_ACL_MODE). The OPA bearer token is write-only: only whether one is set is exposed.
    aclMode: Option[String] = None,
    opaUrl: Option[String] = None,
    opaPolicyPath: Option[String] = None,
    opaTokenSet: Boolean = false,
    opaSendStatementText: Boolean = false,
    // The tenant's OIDC client secret is write-only: only whether one is stored is exposed.
    clientSecretSet: Boolean = false,
    // qodstate_tenant.policy_version. Values come from one global sequence: compare them, never
    // subtract them or read them as a count of RBAC changes.
    policyVersion: Long = 0L,
    // False when this manager refuses every tenant delete (QOD_TENANT_DELETE_ENABLED=false), so a
    // client can grey out its delete instead of asking for a name it will refuse.
    deleteEnabled: Boolean = true,
    /** The maximum personal access token lifetime set on this row, in seconds; absent: none. */
    patMaxTtlSec: Option[Long] = None,
    /** Whether chat clients may sign in on MCP with OAuth for this tenant (the opt-out off). */
    mcpOAuth: Boolean = true,
    /** Whether statement history records why this tenant's statements were allowed or refused:
      * `on`, `off` or `default` (`telemetry.accessDecisions`).
      */
    accessDecisions: String = "default",
    /** On the answer of a switch to `on`: this manager has no store to record them in. */
    accessDecisionsWarning: Option[String] = None
)
final case class TenantListResponse(tenants: List[TenantResponse])
final case class TenantOpRequest(name: String)

final case class SetTenantDisabledRequest(name: String, disabled: Boolean)

/** A tenant's sign-in configuration. `authConfig` replaces the stored map whole. `clientSecret` is
  * the write-only OIDC client secret: omitted keeps the stored one only while `issuerUrl` is
  * unchanged, `""` removes it, a value replaces it (whitespace-only is refused). Every rule is in
  * [[ai.starlake.quack.ondemand.auth.TenantSignInWrite]]; `toString` redacts the secret.
  */
final case class SetTenantAuthRequest(
    name: String,
    authProvider: String,
    authConfig: Map[String, String] = Map.empty,
    clientSecret: Option[String] = None
):
  override def toString: String =
    val secret = clientSecret.map(_ => ai.starlake.quack.model.FederatedSecret.RedactedMarker)
    s"SetTenantAuthRequest(name=$name,authProvider=$authProvider,authConfig=$authConfig," +
      s"clientSecret=$secret)"

/** Patch of a tenant's data-access authorization. An omitted field keeps the stored value; `""`
  * clears it (mode `""` = the manager default, opaToken `""` = no token). `mode` must be exactly
  * `qod` or `opa`. `opaToken` is write-only: no response ever carries it back.
  */
final case class SetTenantAclRequest(
    name: String,
    mode: Option[String] = None,
    opaUrl: Option[String] = None,
    opaPolicyPath: Option[String] = None,
    opaToken: Option[String] = None,
    sendStatementText: Option[Boolean] = None
)

/** `POST /api/tenant/setAccessDecisions`: `mode` is `on`, `off` or `default` (the manager's
  * `telemetry.accessDecisions`).
  */
final case class SetAccessDecisionsRequest(tenant: String, mode: String)

/** `POST /api/tenant/setPatMaxTtl`: the tenant's maximum personal access token lifetime in seconds,
  * `0` clearing it. `dryRun` writes nothing and only answers what the value would stop.
  */
final case class SetTenantPatMaxTtlRequest(
    tenant: String,
    maxTtlSec: Long,
    dryRun: Boolean = false
)

/** `stops`: the tokens live now, of the tenant's users holding no value of their own, that the
  * value stops (at once, for a write). `stopsCaller`: whether the calling token is one of them
  * (false for a session).
  */
final case class TenantPatMaxTtlResponse(tenant: String, stops: Int, stopsCaller: Boolean)

/** One authorized local folder of a tenant (`POST /api/tenant/location/{list,add,remove}`).
  * `createdAt` is epoch milliseconds. S3 is per user (`/api/profile/s3/{list,add,remove}`).
  */
final case class TenantLocationDto(
    id: String,
    tenant: String,
    kind: String,
    location: String,
    createdAt: Long,
    createdBy: Option[String]
)

final case class TenantLocationListRequest(tenant: String)

final case class TenantLocationListResponse(locations: List[TenantLocationDto])

/** Authorize `location`, an absolute folder under `<QOD_TENANT_FILES_ROOT>/<tenant>/`, for
  * `tenant`.
  */
final case class AddTenantLocationRequest(tenant: String, location: String)

final case class RemoveTenantLocationRequest(tenant: String, id: String)

/** The location added or removed. A local folder needs nothing pushed to running nodes. */
final case class TenantLocationChangeResponse(location: TenantLocationDto)

// ---- Workload identity (POST /api/tenant/workload/...) ----

/** One of a tenant's workload issuers. `config` is the kind's own settings (an `aws` issuer's
  * `{"regions": [...]}`); `issuerKey` is the identity space it covers, unique per tenant. Times are
  * epoch milliseconds.
  */
final case class WorkloadIssuerDto(
    name: String,
    kind: String,
    config: io.circe.Json,
    issuerKey: String,
    audience: Option[String],
    /** The audience proofs must be signed for: the issuer's, else the deployment's; None refuses
      * every sign-in through the issuer.
      */
    effectiveAudience: Option[String],
    createdAt: Long,
    updatedAt: Long
)

/** An issuer the console offers ready-made (`quack-flightsql.workloadIdentity.presets`). */
final case class WorkloadPresetDto(
    name: String,
    kind: String,
    config: io.circe.Json,
    audience: Option[String]
)

/** What the deployment brings to a new issuer: whether sign-in is on, its audience, the AWS regions
  * the console suggests, the operator's presets and the kinds this release verifies.
  */
final case class WorkloadDefaultsDto(
    enabled: Boolean,
    audience: Option[String],
    awsRegions: List[String],
    presets: List[WorkloadPresetDto],
    kinds: List[String]
)
final case class WorkloadIssuerListRequest(tenant: String)
final case class WorkloadIssuerListResponse(
    issuers: List[WorkloadIssuerDto],
    defaults: WorkloadDefaultsDto
)
final case class WorkloadIssuerCreateRequest(
    tenant: String,
    name: String,
    kind: String,
    config: io.circe.Json,
    audience: Option[String] = None
)
final case class WorkloadIssuerUpdateRequest(
    tenant: String,
    name: String,
    config: Option[io.circe.Json] = None,
    /** None keeps the audience, an empty value clears it. */
    audience: Option[String] = None
)
final case class WorkloadIssuerDeleteRequest(tenant: String, name: String)
final case class WorkloadIssuerResponse(issuer: WorkloadIssuerDto)

/** One identity of an issuer, signed in as `user` of the issuer's tenant. */
final case class WorkloadMappingDto(
    id: String,
    issuer: String,
    subject: String,
    user: String,
    createdAt: Long
)
final case class WorkloadMappingListRequest(tenant: String, issuer: Option[String] = None)
final case class WorkloadMappingListResponse(mappings: List[WorkloadMappingDto])
final case class WorkloadMappingCreateRequest(
    tenant: String,
    issuer: String,
    subject: String,
    user: String
)
final case class WorkloadMappingDeleteRequest(tenant: String, issuer: String, subject: String)
final case class WorkloadMappingResponse(mapping: WorkloadMappingDto)

/** A dry run of a workload proof (`proof`, with or without `Bearer `) for `tenant`. The proof signs
  * in until it expires, so `toString` redacts it.
  */
final case class WorkloadCheckRequest(tenant: String, proof: String):
  override def toString: String =
    s"WorkloadCheckRequest(tenant=$tenant,proof=${ai.starlake.quack.model.FederatedSecret.RedactedMarker})"

/** What the proof resolves to, or why it fails (`reason`, a `WorkloadCategory`, explained). */
final case class WorkloadCheckResponse(
    ok: Boolean,
    reason: Option[String],
    explanation: Option[String],
    issuer: Option[String],
    subject: Option[String],
    caller: Option[String],
    user: Option[String],
    mappingId: Option[String]
)

/** One of a user's own S3 credentials (`POST /api/profile/s3/{list,add,remove}`,
  * `POST /api/user/s3/{list,remove}`). Never the secret or the session token: `secretSet` is always
  * true (a credential without a secret is never stored), `sessionTokenSet` says whether a token is.
  * `endpoint` as stored (`host[:port]` TLS, `http://host[:port]` plain), None for AWS's own. Times
  * are epoch milliseconds.
  */
final case class S3CredentialDto(
    id: String,
    userId: String,
    scope: String,
    accessKeyId: String,
    secretSet: Boolean,
    sessionTokenSet: Boolean,
    region: Option[String],
    endpoint: Option[String],
    urlStyle: Option[String],
    createdAt: Long,
    updatedAt: Long
)

final case class S3CredentialListResponse(credentials: List[S3CredentialDto])

/** `POST /api/profile/s3/list`: the caller's own credentials; no field. */
final case class ProfileS3ListRequest()

/** One credential of the caller's own (`POST /api/profile/s3/add`); a scope the caller already
  * holds is replaced. The secret and the session token are write-only.
  */
final case class ProfileS3AddRequest(
    scope: String,
    accessKeyId: String,
    secretAccessKey: String,
    sessionToken: Option[String] = None,
    region: Option[String] = None,
    endpoint: Option[String] = None,
    urlStyle: Option[String] = None
):
  override def toString: String =
    s"ProfileS3AddRequest(scope=$scope,accessKeyId=$accessKeyId," +
      s"secretAccessKey=${ai.starlake.quack.model.FederatedSecret.RedactedMarker}," +
      s"sessionToken=${sessionToken.map(_ => ai.starlake.quack.model.FederatedSecret.RedactedMarker)}," +
      s"region=$region,endpoint=$endpoint,urlStyle=$urlStyle)"

final case class ProfileS3RemoveRequest(id: String)

final case class UserS3ListRequest(userId: String)

final case class UserS3RemoveRequest(userId: String, id: String)

/** One OAuth grant of MCP (issue #496), as the grant lists show it: the client, the access level
  * and the times; never a token. `live` is false once it is revoked, its owner or tenant stops it,
  * it lapses unused or passes its cap.
  */
final case class OAuthGrantEntry(
    id: String,
    userId: String,
    username: String,
    tenant: String,
    clientId: String,
    clientHost: String,
    clientName: Option[String],
    /** `RO` (read only) or `RW` (read and write). */
    access: String,
    createdAt: java.time.Instant,
    lastUsedAt: Option[java.time.Instant],
    capAt: Option[java.time.Instant],
    live: Boolean,
    revokedAt: Option[java.time.Instant],
    revokedReason: Option[String]
)

final case class OAuthGrantListResponse(grants: List[OAuthGrantEntry])

/** `POST /api/profile/apps/list`: the caller's own grants; no field. */
final case class ProfileAppsListRequest()

final case class OAuthGrantRevokeRequest(id: String)

final case class UserAppsListRequest(userId: String)

/** `tenant`: the tenant's id. */
final case class SetTenantMcpOAuthRequest(tenant: String, enabled: Boolean)

/** `revoked`: the grants turning OAuth off revoked (0 when it was off already, or turned on). */
final case class TenantMcpOAuthResponse(tenant: String, enabled: Boolean, revoked: Int)

/** `POST /api/export/start`: one SELECT, run as the caller, whose result goes to one of the
  * tenant's export destinations as one file (issue 495). `sql` holds at most 100,000 characters.
  * `pool` names one of the database's pools; without it the manager picks one. `format` is `csv` or
  * `parquet`. `spreadsheet`, for a CSV only, writes the file so that a spreadsheet opens every text
  * cell as text and runs no formula.
  */
final case class ExportStartRequest(
    database: String,
    pool: Option[String] = None,
    sql: String,
    destination: String,
    format: String = "csv",
    spreadsheet: Boolean = false
)

/** One export, by its id (`POST /api/export/{get,cancel,link,open}`). */
final case class ExportIdRequest(id: String)

/** `POST /api/export/list`: the caller's own exports, or with `tenant` (its id) every export of a
  * tenant they administer. A `limit` outside 1 to 200 is read as the nearest bound.
  */
final case class ExportListRequest(tenant: Option[String] = None, limit: Int = 50)

/** `POST /api/export/destinations`: the caller's own tenant's; no field. */
final case class ExportDestinationsRequest()

/** One export. `status` is `running`, `succeeded`, `failed`, `cancelled` or `killed`; `errorCode`
  * and `error` say why it did not succeed; `rows` and `bytes` are the file's, once it is published.
  * `sql` is the whole statement, except in a listing, which keeps the start of a long one:
  * `sqlTruncated` is then true, `errorCode` alone is given, `error` being left empty, and
  * `/api/export/get` answers both whole.
  */
final case class ExportJobDto(
    id: String,
    tenant: String,
    user: String,
    destination: String,
    database: String,
    pool: String,
    sql: String,
    sqlTruncated: Boolean,
    format: String,
    spreadsheet: Boolean,
    status: String,
    tries: Int,
    location: String,
    rows: Option[Long],
    bytes: Option[Long],
    errorCode: Option[String],
    error: Option[String],
    createdAt: java.time.Instant,
    finishedAt: Option[java.time.Instant]
)

final case class ExportJobResponse(job: ExportJobDto)

/** `enabled`: whether this manager starts exports at all. */
final case class ExportListResponse(enabled: Boolean, exports: List[ExportJobDto])

/** A link to an export's file. Without `signIn` it is the store's own, and anyone holding it
  * downloads the file until `expiresAt`; with it, it leads to the console, where the export's owner
  * alone downloads the file, until `expiresAt`, when the export leaves the lists. `toString` never
  * prints it.
  */
final case class ExportLinkResponse(url: String, expiresAt: java.time.Instant, signIn: Boolean):
  override def toString: String =
    s"ExportLinkResponse(<url>, expiresAt=$expiresAt, signIn=$signIn)"

/** The store's own link to an export's file, for its owner to download it now: anyone holding it
  * downloads the file until `expiresAt`, so `toString` never prints it.
  */
final case class ExportOpenResponse(url: String, expiresAt: java.time.Instant):
  override def toString: String = s"ExportOpenResponse(<url>, expiresAt=$expiresAt)"

/** A tenant's export destination: a folder of a bucket, `s3://<bucket>/<folder>/`. Never the
  * secret: `secretSet` is always true (one without a secret is never stored). `endpoint` as stored
  * (`host[:port]` TLS, `http://host[:port]` plain), None for AWS's own. `maxBytes`: the largest
  * file, None for the manager's own limit. `linkSeconds`: how long a download link lives, 0 for a
  * destination that gives none or one with `signedInLinks`, whose links lead to the console and
  * open for the export's owner alone. Both as stored for the tenant's admins, and as they apply
  * now, the manager's limits counted, for its users.
  */
final case class ExportDestinationDto(
    tenant: String,
    name: String,
    location: String,
    endpoint: Option[String],
    region: Option[String],
    urlStyle: Option[String],
    maxBytes: Option[Long],
    linkSeconds: Int,
    signedInLinks: Boolean,
    /** Shown on the tenant's own destination routes only, never to a tenant user. */
    accessKeyId: Option[String],
    secretSet: Boolean,
    createdAt: java.time.Instant,
    updatedAt: java.time.Instant,
    /** An admin's login name, shown where `accessKeyId` is: never to a tenant user. */
    createdBy: Option[String]
)

final case class ExportDestinationListResponse(destinations: List[ExportDestinationDto])

/** `tenant`: the tenant's id, here and in the three requests below. */
final case class TenantExportDestinationListRequest(tenant: String)

/** A new export destination. The secret is write-only. */
final case class TenantExportDestinationAddRequest(
    tenant: String,
    name: String,
    location: String,
    accessKeyId: String,
    secretAccessKey: String,
    region: Option[String] = None,
    endpoint: Option[String] = None,
    urlStyle: Option[String] = None,
    maxBytes: Option[Long] = None,
    linkSeconds: Option[Int] = None,
    signedInLinks: Option[Boolean] = None
):
  override def toString: String =
    s"TenantExportDestinationAddRequest(tenant=$tenant,name=$name,location=$location," +
      s"accessKeyId=$accessKeyId," +
      s"secretAccessKey=${ai.starlake.quack.model.FederatedSecret.RedactedMarker}," +
      s"region=$region,endpoint=$endpoint,urlStyle=$urlStyle,maxBytes=$maxBytes," +
      s"linkSeconds=$linkSeconds,signedInLinks=$signedInLinks)"

/** A change of the destination `name`: a field left out stays as it is. An empty `region`,
  * `endpoint` or `urlStyle` clears it, and so does a `maxBytes` of 0.
  */
final case class TenantExportDestinationUpdateRequest(
    tenant: String,
    name: String,
    location: Option[String] = None,
    accessKeyId: Option[String] = None,
    secretAccessKey: Option[String] = None,
    region: Option[String] = None,
    endpoint: Option[String] = None,
    urlStyle: Option[String] = None,
    maxBytes: Option[Long] = None,
    linkSeconds: Option[Int] = None,
    signedInLinks: Option[Boolean] = None
):
  override def toString: String =
    s"TenantExportDestinationUpdateRequest(tenant=$tenant,name=$name,location=$location," +
      s"accessKeyId=$accessKeyId," +
      s"secretAccessKey=${secretAccessKey.map(_ =>
          ai.starlake.quack.model.FederatedSecret.RedactedMarker
        )}," +
      s"region=$region,endpoint=$endpoint,urlStyle=$urlStyle,maxBytes=$maxBytes," +
      s"linkSeconds=$linkSeconds,signedInLinks=$signedInLinks)"

final case class TenantExportDestinationRemoveRequest(tenant: String, name: String)

/** OPA dry run for `user` on `pool`: without `sql`, the `connect` decision the edge would send;
  * with it, the statement run through a node of the (running) pool as the user, its `statement`
  * decision evaluated against the tenant's OPA. Nothing is executed and the decision cache is not
  * touched.
  */
final case class OpaTestRequest(
    tenant: String,
    pool: String,
    user: String,
    sql: Option[String] = None
)

/** `outcome` is one of allow | deny | error; `input` is the full `{"input": ...}` document sent. */
final case class OpaTestResponse(
    rule: String,
    input: Json,
    outcome: String,
    reason: Option[String],
    decisionId: Option[String]
)
final case class SetPoolDisabledRequest(
    tenant: String,
    tenantDb: String,
    pool: String,
    disabled: Boolean
)

// ----- Tenant databases (qodstate_tenant_db) -----------------------------
// One row per `(tenant, name)` -- the name being composed
// `${tenant}_${suffix}` and used verbatim as the actual Postgres
// database name on the shared server.
final case class TenantDbRequest(
    tenant: String,
    // Suffix typed by the user; the supervisor composes the full
    // database name as `${tenant}_${suffix}` (idempotent if the caller
    // already passed the full form).
    name: String,
    kind: String = "ducklake", // wire value: ducklake | duckdb-file | memory
    metastore: Map[String, String] = Map.empty,
    dataPath: String = "",
    objectStore: Map[String, String] = Map.empty,
    defaultDatabase: Option[String] = None,
    defaultSchema: Option[String] = None,
    initSql: String = "",
    // Carve the storage out of the operator-managed bucket instead of
    // supplying it: exclusive with `dataPath` / `objectStore`, requires
    // kind=ducklake and an enabled managed-store config. The resolved
    // location comes back on the response's `dataPath`.
    managedStorage: Boolean = false,
    /** Encrypt this database's data at rest. Create-time only: neither DuckLake nor DuckDB can
      * encrypt an existing database in place, so there is no field for it on the update request.
      */
    encrypted: Boolean = false,
    /** BYO key for `kind=duckdb-file`. Omit and QoD mints one. Refused for `kind=ducklake`, which
      * manages its own per-file keys, and refused without `encrypted`. Never returned by any
      * endpoint: `TenantDb.SecretKeys` keeps it out of every response.
      */
    encryptionKey: Option[String] = None,
    /** Attach a `kind=duckdb-file` database's file read-only: several nodes can open it, and nobody
      * writes it. Create-time only. Refused for the other kinds.
      */
    readOnly: Boolean = false
)
final case class TenantDbResponse(
    id: String,
    tenant: String,
    name: String,
    kind: String, // wire value
    metastore: Map[String, String],
    dataPath: String,
    objectStore: Map[String, String] = Map.empty,
    defaultDatabase: Option[String] = None,
    defaultSchema: Option[String] = None,
    disabled: Boolean = false,
    federatedSourceCount: Int = 0,
    initSql: String = "",
    // Resolved data path (stored value, or default base + db name when stored
    // is empty), so the UI can show the real location instead of a dash.
    effectiveDataPath: String = "",
    // Tables across all schemas via the DuckLake catalog reader; -1 (not counted, still
    // browsable) for duckdb-file / memory, whose catalog lives inside the node; None when the
    // catalog is unreachable.
    tableCount: Option[Int] = None,
    // The parent database's id, on a branch (its catalog is the parent's, cloned).
    branchOf: Option[String] = None,
    encrypted: Boolean = false,
    // Read-only: whether initSql was written by a superuser or the manager (nodes run it as
    // written) rather than a tenant admin (nodes run it under the tenant initSql allowlist).
    initSqlTrusted: Boolean = false,
    // Set on a write whose tenant-admin initSql this manager could not check (no local qod-node):
    // the nodes still run only its allowlisted statements.
    initSqlWarning: Option[String] = None,
    // A duckdb-file database whose file every node attaches read-only.
    readOnly: Boolean = false
)
final case class TenantDbListResponse(tenantDbs: List[TenantDbResponse])

/** Resolved `quack-on-demand.defaultMetastore` connection defaults, backing the admin UI's
  * database-create form ("QoD default Postgres" mode). Deliberately has no `pgPassword` field: the
  * browser has no use for the secret and it must never reach a response surface.
  */
final case class MetastoreDefaultsResponse(
    pgHost: String = "",
    pgPort: String = "",
    pgUser: String = "",
    schemaName: String = ""
)
final case class TenantDbOpRequest(
    tenant: String,
    name: String,
    // Delete-only: makes a managed database's storage eligible for the purge
    // worker immediately instead of after retainDays. Ignored (with a WARN)
    // for a BYO / default-path database, and meaningless on any other
    // endpoint that reuses this request shape.
    purgeManagedData: Boolean = false
)

final case class UpdateTenantDbRequest(
    tenant: String,
    name: String,
    metastore: Option[Map[String, String]] = None,
    objectStore: Option[Map[String, String]] = None,
    defaultDatabase: Option[String] = None,
    defaultSchema: Option[String] = None,
    initSql: Option[String] = None
)
final case class FailedRestart(nodeId: String, message: String)
final case class UpdateTenantDbResponse(
    db: TenantDbResponse,
    restartedNodes: List[String] = Nil,
    failedRestarts: List[FailedRestart] = Nil
)

// ----- Federation -----

final case class FederatedSourceCreateRequest(
    alias: String,
    // `sql` sources only. Optional since the iceberg_rest type carries `config` instead;
    // supplying both is a 400.
    setupSql: Option[String] = None,
    description: Option[String] = None,
    disabled: Boolean = false,
    // "sql" (default), "iceberg_rest", "postgres" or "mysql".
    sourceType: Option[String] = None,
    // iceberg_rest only. Credential fields carry {{secret.NAME}} placeholders, never values,
    // so this object is safe to echo back on the response.
    config: Option[IcebergRestConfig] = None,
    // Omitted means: false for a sql source, true for every typed source.
    readOnly: Option[Boolean] = None,
    // postgres / mysql only: the typed connection. A field of its own rather than a second shape
    // of `config`, whose every field is defaulted, so a connection object would decode there as an
    // empty Iceberg declaration instead of failing. `password` is a {{secret.NAME}} placeholder,
    // never a value, so this object is safe to echo back on the response too.
    connection: Option[RdbmsConfig] = None,
    // Module-provided source types only: the provider's own config object, stored verbatim. Like
    // `config`, credentials in it are {{secret.NAME}} placeholders, never values, so it is safe to
    // echo back on the response.
    pluginConfig: Option[io.circe.Json] = None
)

final case class FederatedSourceResponse(
    id: String,
    tenantDbId: String,
    alias: String,
    setupSql: Option[String] = None,
    description: Option[String] = None,
    disabled: Boolean = false,
    sourceType: String = "sql",
    config: Option[IcebergRestConfig] = None,
    readOnly: Boolean = false,
    // Live attach state aggregated across the pool's nodes, typed (rendered) sources only.
    attachStatus: Option[String] = None,
    connection: Option[RdbmsConfig] = None,
    pluginConfig: Option[io.circe.Json] = None
)

final case class FederatedSourceListResponse(sources: List[FederatedSourceResponse])

final case class FederatedSecretUpsertRequest(
    name: String,
    value: Option[String] = None,      // postgres-resolver backed
    externalRef: Option[String] = None // external-resolver backed
)

final case class FederatedSecretResponse(
    id: String,
    federatedSourceId: String,
    name: String,
    value: Option[String], // ALWAYS redacted in response: "***REDACTED***" if stored as non-null
    externalRef: Option[String]
)

final case class FederatedSecretListResponse(secrets: List[FederatedSecretResponse])

// ----- UI login -----
/** `tenant` is the optional tenant id (e.g. `t-02d0e86e`). Leave it `None`/blank for a system-admin
  * login (`qodstate_user.tenant IS NULL`). Tenant-scoped users (`qodstate_user.tenant = ?`) must
  * send their tenant id.
  */
final case class LoginRequest(
    username: String,
    password: String,
    tenant: Option[String] = None
)

/** Pre-session self-service password change: the current password IS the credential, so this works
  * without a session or API key (public like /api/auth/login). Serves both the forced change flow
  * (must_change_password) and voluntary rotation.
  */
final case class ChangePasswordRequest(
    tenant: Option[String] = None, // None/empty = superuser (system scope)
    username: String,
    currentPassword: String,
    newPassword: String
)

/** Public `POST /api/auth/forgot-password` request. `tenant` is the optional tenant id (or display
  * name); omit / blank for a superuser (system-scope) account. The endpoint ALWAYS answers 200
  * regardless of whether the `(tenant, username)` account exists or carries an email -- the
  * response never becomes an account-existence oracle.
  */
final case class ForgotPasswordRequest(
    tenant: Option[String] = None,
    username: String
)

/** Public `POST /api/auth/reset-password` request. `token` is the single-use link token minted by
  * `forgot-password`; `newPassword` is bounded to bcrypt's 71 UTF-8 bytes and must be non-empty.
  */
final case class ResetPasswordRequest(
    token: String,
    newPassword: String
)

/** Login response. Carries the session token + the authority bits the UI needs to decide what to
  * render. `role` is deliberately NOT here: it was a tautology of the gate back when every minted
  * session was admin by construction. UIs that want to show the user's authoritative role read
  * [[WhoamiResponse.role]] (sourced from the auth backend's profile) instead; `admin` is the single
  * bit the SPA branches on, since a tenant-scoped regular user now gets a session too.
  */
final case class LoginResponse(
    token: String,
    username: String,
    tenant: Option[String] = None,
    superuser: Boolean = false,
    manageableTenants: List[String] = Nil,
    // False for a tenant-scoped regular-user session: the SPA routes it to the
    // profile-only view and the API guard demotes it to the profile allowlist.
    admin: Boolean = true,
    // True for a platform staff session (issue #274): a tenant-less staff row signed in through the
    // system login. Neither admin nor superuser; its rights are its platform permissions.
    staff: Boolean = false
)

/** A personal access token named by a warning (whoami's `expiringTokens` and `stoppedTokens`). */
final case class PatNoticeEntry(
    id: String,
    name: String,
    expiresAt: java.time.Instant,
    limitedBy: Option[String] = None
)
final case class WhoamiResponse(
    username: String,
    role: String,
    tenant: Option[String] = None,
    superuser: Boolean = false,
    manageableTenants: List[String] = Nil,
    // A platform staff session (issue #274) and its live platform permissions, sorted; empty for
    // any other session.
    staff: Boolean = false,
    permissions: List[String] = Nil,
    /** Seconds until the presented session token expires (the console's idle deadline when it is
      * the browser's cookie); None for a personal access token.
      */
    expiresInSec: Option[Long] = None,
    /** The caller's maximum personal access token lifetime in seconds (the global ceiling capped by
      * the user's value, else the tenant's), absent when none. The console caps its expiry picker
      * with it; the server enforces it at creation either way.
      */
    patMaxTtlSec: Option[Long] = None,
    /** The caller's own tokens worth a warning that are expiring (the console's banner). */
    expiringTokens: List[PatNoticeEntry] = Nil,
    /** The caller's tokens a maximum stopped, used in the last 7 days. */
    stoppedTokens: List[PatNoticeEntry] = Nil,
    /** For a session of a tenant, on a manager that offers OAuth sign-in to chat clients (issue
      * #496): whether the tenant allows it (false: it turned it off). None for any other session
      * and when the manager does not offer it. Quick Connect reads it.
      */
    mcpOAuth: Option[Boolean] = None
)

/** `POST /api/auth/refresh`'s answer: seconds until the renewed browser session expires. */
final case class RefreshResponse(expiresInSec: Long)

/** Resolved admin-UI login mode for a scope, returned by the unauthenticated `GET /api/auth/mode`.
  * The SPA reads this per the tenant in the URL to decide whether to render the password form
  * (`db`) or redirect to `/api/auth/oidc/start` (`oidc`).
  */
final case class AuthModeResponse(
    // "db" -> render the password form; "oidc" -> redirect to /api/auth/oidc/start.
    mode: String,
    // Cosmetic provider label (issuer host for a tenant, manager-wide provider for system).
    ssoProviderName: String = ""
)

// ----- Starlake SSO handoff -----
// A logged-in QoD session mints a single-use ticket (POST .../sso/ticket, session-authed);
// Starlake redeems it server-to-server (POST .../sso/redeem, public -- the ticket is the
// credential) to obtain the caller's QoD session token without ever seeing the caller's
// password. See ai.starlake.quack.ondemand.api.SsoTicketStore.
final case class SsoTicketResponse(ticket: String)
final case class SsoRedeemRequest(ticket: String)
final case class SsoRedeemResponse(
    token: String,
    username: String,
    tenant: Option[String],
    admin: Boolean,
    superuser: Boolean
)

// ----- Personal access tokens -----

/** Mint request. `name` is an operator-facing label (what the token is for), not an identifier: it
  * is never unique and never resolves anything. `expiresAt` absent means "no expiry" -- revocation
  * is then the only way to retire the token, EXCEPT that a child minted under a PAT parent always
  * inherits the parent's expiry when it asks for none, and is clamped to it when it asks for later
  * (see `TokenRestriction.narrow`).
  *
  * The scope fields (`roles` .. `maxRows`) are read relative to the caller presenting the request,
  * never in absolute terms:
  *   - from a session credential, they are the token's OWN restriction (the caller's grants are the
  *     ceiling, i.e. `TokenRestriction.Unrestricted`);
  *   - from a PAT credential, they narrow the presenting token's OWN restriction, and any axis that
  *     would widen it is refused `400 pat_scope_widens` naming the axis.
  *
  * `None` on a set axis means "unrestricted on this axis" (inherit the caller's), `Some(Set())`
  * means "nothing on this axis" -- see `TokenRestriction`'s scaladoc for why the two must stay
  * distinct. `verbCeiling` is upcased before it reaches `TokenRestriction.narrow`, so `"ro"` and
  * `"RO"` are equivalent on the wire.
  */
final case class PatCreateRequest(
    name: String,
    expiresAt: Option[java.time.Instant] = None,
    roles: Option[Set[String]] = None,
    databases: Option[Set[String]] = None,
    pools: Option[Set[String]] = None,
    tools: Option[Set[String]] = None,
    verbCeiling: Option[String] = None,
    dropAdmin: Boolean = false,
    stmtTimeoutMs: Option[Int] = None,
    maxRows: Option[Int] = None,
    // Epic 1: writes only on branches (reads unchanged). Inherited by every child token.
    branchOnly: Boolean = false
)

/** The ONLY response that ever carries the raw `token`: it is stored hashed, so a caller that loses
  * this value must mint a new one.
  */
final case class PatCreateResponse(
    id: String,
    name: String,
    token: String,
    expiresAt: Option[java.time.Instant] = None
)

/** Read-only summary of a token's `TokenRestriction`, surfaced on `PatEntry` so a client can render
  * what a token may do without decoding the raw axes. Mirrors `TokenRestriction` field for field,
  * except `expiresAt`, which `PatEntry.expiresAt` already carries.
  */
final case class PatScope(
    roles: Option[Set[String]] = None,
    databases: Option[Set[String]] = None,
    pools: Option[Set[String]] = None,
    tools: Option[Set[String]] = None,
    verbCeiling: Option[String] = None,
    dropAdmin: Boolean = false,
    stmtTimeoutMs: Option[Int] = None,
    maxRows: Option[Int] = None,
    branchOnly: Boolean = false
)

/** Listing row: metadata only, deliberately without the raw token or its hash. `revoked` collapses
  * the store's `revokedAt` timestamp to the one bit a client acts on. `parentId` / `depth` place
  * the row in its delegation chain (`None` / `0` for a root token minted by a session); `scope`
  * summarizes the token's own restriction for display.
  */
final case class PatEntry(
    id: String,
    name: String,
    createdAt: java.time.Instant,
    expiresAt: Option[java.time.Instant] = None,
    lastUsedAt: Option[java.time.Instant] = None,
    revoked: Boolean = false,
    parentId: Option[String] = None,
    depth: Int = 0,
    scope: Option[PatScope] = None,

    /** Which bound ends the token: `token` (its own expiry), `user`, `tenant` or `global` (the
      * owner's maximum and where it came from); absent when it never expires.
      */
    limitedBy: Option[String] = None,
    /** Live and in its last stretch (`PatLifetime.expiring`): the list marks it. */
    expiring: Boolean = false
)

final case class PatListResponse(tokens: List[PatEntry] = Nil)

/** One name valid on a token's `tools` axis, as `GET /api/auth/pat/tools` lists it (see
  * `McpToolCatalog`). `group` is `data` (an MCP tool any token may be offered), `admin` (an MCP
  * tool offered only to a token whose owner is an admin) or `surface` (a reserved name of another
  * surface, such as `rest` for the REST data edge). `label` is how a person reads the name: the
  * name itself for an MCP tool. `readOnly` says whether a token with a ceiling of `RO` keeps it.
  */
final case class PatToolEntry(
    name: String,
    label: String,
    group: String,
    readOnly: Boolean,
    description: String
)

final case class PatToolsResponse(tools: List[PatToolEntry] = Nil)

final case class PatRevokeRequest(id: String)

/** Outcome of a revoke: `killedStatements` counts the live statements stopped on the replica that
  * served the call; kills on other replicas are best-effort via qod_pat_kill and land in statement
  * history as `killed`.
  */
final case class PatRevokeResponse(status: String = "ok", killedStatements: Int = 0)

/** An admin's list of one user's tokens. */
final case class UserPatListRequest(userId: String)

/** An admin's revoke of one of a user's tokens. */
final case class UserPatRevokeRequest(userId: String, id: String)

/** Discard a dead (revoked or expired) token row from the listing; a live id is refused. */
final case class PatDeleteRequest(id: String)

// ----- Recent statement history -----
final case class StatementHistoryEntry(
    ts: String, // ISO-8601 UTC
    user: String,
    tenant: String,
    pool: String,
    nodeId: String,
    sql: String,
    durationMs: Long,
    // ok | denied | transient | permanent | no-node | no-pool | resume-timeout | pin-lost |
    // killed | timeout | cancelled
    status: String,
    error: Option[String],
    /** Time the FlightSQL Prepare-time LIMIT-0 probe spent on the node, when this Execute belongs
      * to a prepared-statement round. The UI renders it as subtext under the Execute duration ("57
      * ms / prep 28 ms"). Absent for one-shot statements and for SkipExecute Prepare paths (DML /
      * DDL / transaction control).
      */
    prepareDurationMs: Option[Long] = None,
    /** Fleet mode only: the server that hosted the node when the statement ran. */
    serverName: Option[String] = None
)
final case class StatementHistoryResponse(statements: List[StatementHistoryEntry])

// ----- History: trends and statement search ------------------------------

final case class TrendBucketEntry(
    bucketStart: String,
    tenant: String,
    pool: String,
    username: String,
    stmtCount: Long,
    errorCount: Long,
    deniedCount: Long,
    engineMsSum: Long,
    p50Ms: Option[Double],
    p95Ms: Option[Double],
    p99Ms: Option[Double]
)
final case class TrendsResponse(buckets: List[TrendBucketEntry])

/** One task of a distributed run on a history row: node, mode, duration, status; never its SQL. */
final case class StatementTaskEntry(node: String, mode: String, durationMs: Long, status: String)

final case class StatementHistoryRowEntry(
    id: String,
    ts: String,
    username: String,
    tenant: String,
    pool: String,
    nodeId: String,
    sql: String,
    durationMs: Long,
    prepareMs: Option[Long],
    status: String,
    error: Option[String],
    patId: Option[String] = None,
    shape: Option[String] = None,
    runMode: String = "one_node",
    fragments: Option[Int] = None,
    bytesRead: Option[Long] = None,
    splitReason: Option[String] = None,
    tasks: List[StatementTaskEntry] = Nil,
    computeMs: Option[Long] = None,
    /** The client host of the OAuth grant of MCP that ran the statement (issue #496), while the
      * grant exists; None for any other statement.
      */
    client: Option[String] = None,
    /** Why the statement was allowed or refused ([[ai.starlake.quack.edge.authz.AccessLog]]), on
      * the admin history list only, when recording is on for the tenant.
      */
    accessDecision: Option[io.circe.Json] = None
)
final case class StatementSearchResponse(
    statements: List[StatementHistoryRowEntry],
    nextBefore: Option[String],
    nextAfter: Option[String] = None
)

/** How one distributed statement ran (`GET /api/history/statements/{id}/run`, `GET
  * /api/profile/statements/{id}/run`): its run mode, whether its shape was kept (false for a
  * principal holding column or row policies, whose run keeps none), and its profile
  * ([[ai.starlake.quack.split.engine.RunProfile]], format v1) when one was recorded.
  */
final case class StatementRunResponse(
    runMode: String,
    shapeShown: Boolean,
    profile: Option[io.circe.Json]
)

// ----- Usage and accounting ------------------------------------------------

final case class UsageDayEntry(
    day: String,
    statements: Long,
    errors: Long,
    engineMs: Long,
    /** Compute time (plan E): the admin usage's alone, absent from the JSON when None. */
    computeMs: Option[Long] = None
)
final case class UsageGroupEntry(
    tenant: String,
    pool: Option[String],
    username: Option[String],
    statements: Long,
    errors: Long,
    denied: Long,
    engineMs: Long,
    days: List[UsageDayEntry],
    /** Compute time (plan E): the admin usage's alone, absent from the JSON when None. */
    computeMs: Option[Long] = None
)
final case class UsageResponse(
    from: String,
    to: String,
    groupBy: String,
    dataStart: Option[String],
    groups: List[UsageGroupEntry]
)

// ----- Audit log ---------------------------------------------------------

final case class AuditEventEntry(
    id: String,
    ts: String,
    family: String,
    actor: String,
    actorRealm: String,
    tenant: Option[String],
    action: String,
    target: Option[String],
    outcome: String,
    origin: String,
    detail: Map[String, String],
    patId: Option[String] = None
)
final case class AuditListResponse(
    events: List[AuditEventEntry],
    nextBefore: Option[String],
    nextAfter: Option[String] = None
)
final case class AuditActionsResponse(actions: List[String])

// ----- RBAC: users -------------------------------------------------------

final case class UserCreateRequest(
    tenant: Option[String] = None, // None = superuser
    username: String,
    password: String,
    // Account kind (admin | user): admin grants management rights. Not an RBAC role.
    kind: String = "user",
    // Marks the assigned password as temporary: login is refused (REST and FlightSQL)
    // until the user swaps it via POST /api/auth/change-password.
    mustChangePassword: Boolean = false,
    // Optional contact address. Omit to leave the row emailless (admin reset stays
    // the only recovery path -- see the forgot-password / lockout gate).
    email: Option[String] = None,
    // RBAC role / group NAMES in the user's tenant. Omitted = the built-in default
    // (qod_all_tables / qod_all_pools); an empty list is refused; both must be omitted for a
    // superuser.
    roles: Option[List[String]] = None,
    groups: Option[List[String]] = None,
    // Platform role NAMES (issue #274), for a `staff` user only (kind staff, no tenant); refused
    // with 400 invalid_kind on any other. Omitted = none.
    platformRoles: Option[List[String]] = None,
    // The maximum lifetime of this user's personal access tokens, in seconds, replacing the
    // tenant's value: at least 3600, at most QOD_PAT_MAX_TTL_SEC when set; absent or 0: none.
    // Refused on a superuser or staff account.
    patMaxTtlSec: Option[Long] = None
)
final case class UserUpdateRequest(
    id: String,
    tenant: Option[String] = None,   // None = leave unchanged
    password: Option[String] = None, // None = no rotation
    kind: Option[String] = None,     // account kind (admin | user); None = unchanged
    // Only meaningful together with `password`: Some(true) flags the new temp password,
    // Some(false)/None clears any pending flag along with the rotation. Without a
    // password this field is a no-op -- kind-only updates never touch the flag, and
    // Some(true) without a password is a 400.
    mustChangePassword: Option[Boolean] = None,
    // Omit (None) = unchanged; empty string = clear to no email; non-empty = set.
    email: Option[String] = None,
    // Omit (None) = unchanged. false locks the account: sign-in refused (as
    // invalid_credentials), FlightSQL handshake refused, PATs dead at use and
    // mint. true unlocks. "Locked" in the UI is exactly this flag inverted.
    // Side effects of any write here: the row rewrite goes through the shared
    // upsert, which resets the account-lockout counters (failed_attempts,
    // locked_at) like every other admin write to the row. And unlike a DELETED
    // seeded admin (re-created at restart), a LOCKED one stays locked across
    // restarts: recovery is another admin, or for a superuser
    // qod admin reset-password --username <name> (only a name given with
    // --username is re-enabled).
    enabled: Option[Boolean] = None,
    // Platform role NAMES (issue #274): omit = unchanged, [] = none, a list replaces them. Refused
    // with 400 invalid_kind unless the row is, or becomes, staff.
    platformRoles: Option[List[String]] = None,
    // The maximum lifetime of this user's personal access tokens, in seconds.
    // Omit = unchanged, 0 = clear, else as on create.
    patMaxTtlSec: Option[Long] = None
)
final case class UserDeleteRequest(id: String)
final case class UserResponse(
    id: String,
    tenant: Option[String],
    username: String,
    kind: String, // account kind: admin | user (management rights), NOT an RBAC role
    enabled: Boolean = true,
    roles: List[String] = Nil,      // role NAMES (not ids), tenant-scoped, direct and via groups
    groups: List[String] = Nil,     // group NAMES (a user's groups are all direct)
    poolGrants: List[String] = Nil, // human label "tenant/pool" or "tenant/*"
    email: Option[String] = None,
    directRoles: List[String] = Nil, // the role NAMES granted to the user itself, not via a group
    // a staff user's platform role NAMES (issue #274); else empty
    platformRoles: List[String] = Nil,
    /** The maximum personal access token lifetime set on this row, in seconds; absent: none. */
    patMaxTtlSec: Option[Long] = None
)
final case class UserListResponse(users: List[UserResponse])

// ----- Platform staff roles and console pages (issue #274) -----

/** A platform permission: one a loaded module declares (`declared`), or one a stored role still
  * names though no loaded module declares it (`module` and `description` then absent).
  */
final case class PlatformPermissionView(
    name: String,
    module: Option[String],
    description: Option[String],
    declared: Boolean
)
final case class PlatformPermissionListResponse(permissions: List[PlatformPermissionView])
final case class PlatformRoleView(
    id: String,
    name: String,
    description: Option[String],
    permissions: List[String]
)
final case class PlatformRoleListResponse(roles: List[PlatformRoleView])
final case class PlatformRoleCreateRequest(
    name: String,
    description: Option[String] = None,
    permissions: List[String] = Nil
)

/** Omit a field to keep it; an empty `description` clears it; `permissions` replaces the set. */
final case class PlatformRoleUpdateRequest(
    id: String,
    name: Option[String] = None,
    description: Option[String] = None,
    permissions: Option[List[String]] = None
)
final case class PlatformRoleDeleteRequest(id: String)
final case class StaffListResponse(users: List[UserResponse])

/** A module's console page the caller may open: `path` is the console route, `bundle` the script.
  */
final case class ConsolePageView(
    module: String,
    id: String,
    label: String,
    path: String,
    bundle: String
)
final case class ConsolePagesResponse(pages: List[ConsolePageView])

/** A module-provided federated source type, as the console's federation form lists it.
  * `editorBundle` is the script of its console editor (source editor contract 1), None (null on the
  * wire) when it has none. `editsHeldSources` is its provider's flag: whether anyone who may write
  * one of its sources may edit it while it holds secrets
  * (`FederatedSourceProvider.editsHeldSources`).
  */
final case class FederatedSourceTypeView(
    module: String,
    sourceType: String,
    label: String,
    editorBundle: Option[String],
    editsHeldSources: Boolean
)
final case class FederatedSourceTypesResponse(types: List[FederatedSourceTypeView])

/** GET /user/{id}/effective response. Permits the UI to show what a given user can actually do
  * without spelunking through roles/groups.
  */
final case class EffectivePermissionsResponse(
    user: UserResponse,
    roles: List[RoleResponse],
    groups: List[GroupResponse],
    pools: List[PoolPermissionResponse],
    tablePerms: List[RolePermissionResponse]
)

// ----- RBAC: roles -------------------------------------------------------

final case class RoleCreateRequest(
    tenant: String,
    name: String,
    description: Option[String] = None
)
final case class RoleDeleteRequest(id: String)
final case class RoleResponse(
    id: String,
    tenantId: String,
    name: String,
    description: Option[String],
    createdAt: String,
    builtin: Boolean = false
)
final case class RoleListResponse(roles: List[RoleResponse])

final case class RolePermissionGrantRequest(
    roleId: String,
    catalog: String = "*",
    schema: String = "*",
    table: String = "*",
    verb: String // RO | RW | DDL | ALL
)
final case class RolePermissionRevokeRequest(id: String)
final case class RolePermissionResponse(
    id: String,
    roleId: String,
    catalogName: String,
    schemaName: String,
    tableName: String,
    verb: String,
    grantedAt: String
)
final case class RolePermissionListResponse(permissions: List[RolePermissionResponse])

// ----- RBAC: groups ------------------------------------------------------

final case class GroupCreateRequest(
    tenant: String,
    name: String,
    description: Option[String] = None
)
final case class GroupDeleteRequest(id: String)
final case class GroupResponse(
    id: String,
    tenantId: String,
    name: String,
    description: Option[String],
    builtin: Boolean = false
)
final case class GroupListResponse(groups: List[GroupResponse])

// ----- RBAC: memberships -------------------------------------------------

final case class UserRoleMembershipRequest(userId: String, roleId: String)
final case class UserGroupMembershipRequest(userId: String, groupId: String)
final case class GroupRoleMembershipRequest(groupId: String, roleId: String)

// ----- RBAC: column policies ---------------------------------------------

final case class ColumnPolicyDto(
    id: String,
    roleId: String,
    catalogName: String,
    schemaName: String,
    tableName: String,
    columnName: String,
    action: String,
    transformSql: Option[String]
)
final case class CreateColumnPolicyRequest(
    roleId: String,
    catalogName: String = "*",
    schemaName: String = "*",
    tableName: String = "*",
    columnName: String,
    action: String,
    transformSql: Option[String] = None
)
final case class UpdateColumnPolicyRequest(
    id: String,
    action: String,
    transformSql: Option[String] = None
)
final case class DeleteColumnPolicyRequest(id: String)
final case class ColumnPolicyListResponse(policies: List[ColumnPolicyDto])

// ----- RBAC: row policies ------------------------------------------------

final case class RowPolicyDto(
    id: String,
    roleId: String,
    catalogName: String,
    schemaName: String,
    tableName: String,
    predicateSql: String,
    command: String,
    name: String
)
final case class CreateRowPolicyRequest(
    roleId: String,
    name: String,
    catalogName: String = "*",
    schemaName: String = "*",
    tableName: String = "*",
    predicateSql: String,
    command: String = "ALL",
    withCheckSql: Option[String] = None
)
final case class UpdateRowPolicyRequest(
    id: String,
    predicateSql: Option[String] = None,
    name: Option[String] = None,
    roleId: Option[String] = None,
    withCheckSql: Option[String] = None
)
final case class DeleteRowPolicyRequest(id: String)
final case class RowPolicyListResponse(policies: List[RowPolicyDto])

// ----- RBAC: pool permissions --------------------------------------------

final case class PoolPermissionGrantRequest(
    tenant: String,
    poolId: Option[String] = None, // None = all pools in tenant
    userId: Option[String] = None,
    groupId: Option[String] = None // exactly one of userId / groupId must be set
)
final case class PoolPermissionRevokeRequest(id: String)
final case class PoolPermissionResponse(
    id: String,
    tenantId: String,
    poolId: Option[String],
    userId: Option[String],
    groupId: Option[String],
    grantedAt: String
)
final case class PoolPermissionListResponse(permissions: List[PoolPermissionResponse])

// ----- Catalog browser DTOs -----
final case class CatalogSchemaEntry(
    name: String,
    tableCount: Int
)

final case class CatalogTableEntry(
    schema: String,
    name: String,
    rowCount: Long,         // best-effort; -1 when DuckLake stats are missing
    dataFileCount: Int,     // count of __ducklake_data_file rows
    folder: Option[String], // parent dir of the table's parquet files, derived from a sample
    // ducklake_data_file.path. None when no committed data file exists yet.
    // COMMENT ON TABLE, at most CatalogComments.MaxChars code points (issue #494). None when the
    // table has none, or when the caller may not read it (a withheld comment reads as none).
    comment: Option[String] = None,
    commentTruncated: Boolean = false
)

final case class CatalogColumnEntry(
    ordinal: Int,
    name: String,
    typeName: String,
    nullable: Boolean,
    isPrimaryKey: Boolean,
    // COMMENT ON COLUMN, cut and withheld as CatalogTableEntry.comment is.
    comment: Option[String] = None,
    commentTruncated: Boolean = false
)

final case class CatalogDataFileEntry(
    path: String, // absolute file path or s3:// URL
    sizeBytes: Long,
    rowCount: Long,
    snapshotId: Long
)

final case class CatalogTableDetailResponse(
    table: CatalogTableEntry,
    columns: List[CatalogColumnEntry],
    dataFiles: List[CatalogDataFileEntry],
    resolvedSnapshot: Option[Long] = None,
    resolvedAt: Option[java.time.Instant] = None
)

final case class CatalogTableRef(
    schema: String,
    name: String
)

final case class CatalogSnapshotEntry(
    snapshotId: Long,
    committedAt: String, // ISO-8601, from ducklake_snapshot.snapshot_time
    schemaVersion: Long,
    changes: String, // raw ducklake_snapshot_changes.changes_made ('' when absent)
    rowsAdded: Long,
    filesAdded: Int,
    filesRemoved: Int,
    affectedTables: List[CatalogTableRef],
    author: Option[String] = None,       // ducklake_snapshot_changes.author, P1 stamping
    commitMessage: Option[String] = None // ducklake_snapshot_changes.commit_message
)

// ----- Per-table history / audit timeline (EPIC Spec 01) -----

final case class CatalogHistoryTableRef(
    schema: String,
    name: String,
    tableId: Long // stable DuckLake table_id; history identity survives renames
)

final case class CatalogHistoryCommit(
    snapshotId: Long,
    committedAt: String,           // ISO-8601, from ducklake_snapshot.snapshot_time
    operation: String,             // one of HistoryOperation.Values
    author: Option[String],        // null on pre-stamping snapshots
    commitMessage: Option[String], // null when the writer set none
    schemaChanged: Boolean,
    schemaVersion: Long,
    rowsAdded: Long,
    rowsRemoved: Long,
    filesAdded: Int,
    filesRemoved: Int
)

final case class CatalogHistoryResponse(
    table: CatalogHistoryTableRef,
    commits: List[CatalogHistoryCommit], // snapshotId DESC
    hasMore: Boolean
)

// ----- Snapshot tags (EPIC P2 / Spec 06) -----

/** Wire representation of a snapshot tag. The `isProtected` Scala field maps to `"protected"` on
  * the wire (hand-rolled codec avoids the Scala keyword collision).
  */
final case class CatalogTagEntry(
    name: String,
    snapshotId: Long,
    isProtected: Boolean,
    createdBy: Option[String],
    createdAt: Option[java.time.Instant],
    exists: Boolean
)

final case class TagCreateRequest(
    tenant: String,
    tenantDb: String,
    name: String,
    snapshotId: Long,
    isProtected: Boolean = false
)

final case class TagDeleteRequest(tenant: String, tenantDb: String, name: String)

final case class TagProtectRequest(
    tenant: String,
    tenantDb: String,
    name: String,
    isProtected: Boolean
)

// ----- Managed maintenance (EPIC Spec 09) -----

final case class MaintenancePolicyUpsertRequest(
    tenant: String,
    tenantDb: String,
    scopeKind: String, // "tenantdb" | "schema" | "table"
    scopeSchema: Option[String] = None,
    scopeTable: Option[String] = None,
    enabled: Option[Boolean] = None,
    retentionDays: Option[Int] = None,
    compactionEnabled: Option[Boolean] = None,
    targetFileSize: Option[String] = None,
    smallFileMinCount: Option[Int] = None,
    rewriteDeleteThreshold: Option[Double] = None,
    cleanupGraceDays: Option[Int] = None,
    orphanMinAgeDays: Option[Int] = None,
    cron: Option[String] = None
)

final case class MaintenancePolicyDeleteRequest(id: String)

final case class MaintenancePolicyEntry(
    id: String,
    tenant: String,
    tenantDb: String,
    scopeKind: String,
    scopeSchema: Option[String],
    scopeTable: Option[String],
    enabled: Option[Boolean],
    retentionDays: Option[Int],
    compactionEnabled: Option[Boolean],
    targetFileSize: Option[String],
    smallFileMinCount: Option[Int],
    rewriteDeleteThreshold: Option[Double],
    cleanupGraceDays: Option[Int],
    orphanMinAgeDays: Option[Int],
    cron: Option[String],
    updatedAt: Option[java.time.Instant]
)

final case class MaintenanceEffectiveEntry(
    enabled: Boolean,
    retentionDays: Int,
    compactionEnabled: Boolean,
    targetFileSize: String,
    smallFileMinCount: Int,
    rewriteDeleteThreshold: Double,
    cleanupGraceDays: Int,
    orphanMinAgeDays: Int,
    cron: String
)

final case class MaintenancePolicyListResponse(
    rows: List[MaintenancePolicyEntry],
    effective: MaintenanceEffectiveEntry
)

final case class MaintenanceRunEntry(
    id: Long,
    tenant: String,
    tenantDb: String,
    scope: String,
    trigger: String,
    operations: Option[String],
    status: String,
    queuedAt: java.time.Instant,
    startedAt: Option[java.time.Instant],
    finishedAt: Option[java.time.Instant],
    heartbeatAt: Option[java.time.Instant],
    nodeId: Option[String],
    snapshotsExpired: Int,
    snapshotsSkippedPinned: Int,
    filesMerged: Int,
    filesRewritten: Int,
    filesCleaned: Int,
    orphansDeleted: Int,
    bytesReclaimed: Long,
    error: Option[String]
)

final case class MaintenanceRunRequest(
    tenant: String,
    tenantDb: String,
    scope: Option[String] = None,
    operations: Option[String] = None
)

final case class MaintenanceRunResponse(id: Long)

// ----- Catalog data preview (Spec 00 time-travel viewer) -----
final case class PreviewColumn(name: String, dataType: String)

final case class PreviewResponse(
    columns: List[PreviewColumn],
    rows: List[List[Json]],
    snapshotId: Option[Long],
    truncated: Boolean
)

/** One Iceberg snapshot in the history view. Ids are strings (random 64-bit values beyond
  * JavaScript's 2^53). No total-records field: it is wrong under position deletes.
  */
final case class IcebergSnapshotEntry(
    snapshotId: String,
    parentId: Option[String],
    sequenceNumber: Long,
    committedAt: java.time.Instant,
    operation: Option[String],
    addedRecords: Option[Long],
    deletedRecords: Option[Long],
    addedDataFiles: Option[Long],
    deletedDataFiles: Option[Long],
    addedPositionDeletes: Option[Long],
    totalDataFiles: Option[Long],
    current: Boolean
)

final case class IcebergHistoryResponse(
    alias: String,
    schema: String,
    table: String,
    snapshots: List[IcebergSnapshotEntry],
    hasMore: Boolean
)

final case class IcebergFileEntry(
    path: String,
    content: String,
    format: String,
    recordCount: Long,
    sequenceNumber: Long
)

final case class IcebergTableDetailResponse(
    alias: String,
    schema: String,
    table: String,
    columns: List[CatalogColumnEntry],
    files: List[IcebergFileEntry],
    currentSnapshot: Option[String]
)

final case class IcebergPreviewResponse(
    columns: List[PreviewColumn],
    rows: List[List[Json]],
    snapshotId: Option[String],
    truncated: Boolean
)

final case class IcebergDiffRow(change: String, values: List[Json])

final case class IcebergDiffResponse(
    alias: String,
    schema: String,
    table: String,
    from: String,
    to: String,
    columns: List[PreviewColumn],
    rows: List[IcebergDiffRow],
    truncated: Boolean
)

// ----- Catalog data diff (Spec 02) -----
final case class DataDiffSummary(inserted: Long, deleted: Long, updated: Long)

/** One rendered diff entry. `changeType` is `insert | delete | update`, or a bare `update_preimage`
  * / `update_postimage` passthrough when a pair could not be matched. `row` is set for
  * insert/delete/bare entries; `before`/`after` for paired updates.
  */
final case class DataDiffEntry(
    changeType: String,
    snapshotId: Long,
    row: Option[List[Json]] = None,
    before: Option[List[Json]] = None,
    after: Option[List[Json]] = None
)

/** Row-level data diff between two DuckLake snapshots of one table (Spec 02). `summary` is computed
  * over the FULL range by a separate aggregate, so its counts stay exact when `rows` paginates;
  * `nextCursor` is the opaque `<snapshotId>:<rowid>` keyset cursor of the last rendered entry,
  * absent on the final page.
  */
final case class DataDiffResponse(
    schema: String,
    table: String,
    from: Long,
    to: Long,
    summary: DataDiffSummary,
    columns: List[PreviewColumn],
    rows: List[DataDiffEntry],
    nextCursor: Option[String],
    truncated: Boolean
)

// ----- Undrop (Spec 03) -----
/** `table` is the table's last live name; `tableId` its DuckLake table id (a name dropped twice is
  * listed once per table).
  */
final case class RecoverableTableEntry(
    schema: String,
    table: String,
    droppedAtSnapshot: Long,
    lastLiveSnapshot: Long,
    droppedAt: Option[String],
    recoverable: Boolean,
    tableId: Long = 0L
)

final case class RecoverableListResponse(tables: List[RecoverableTableEntry])

final case class UndropRequest(
    tenant: String,
    tenantDb: String,
    schema: String,
    table: String,
    asName: Option[String] = None,
    fromSnapshot: Option[Long] = None,
    // Which drop of the name to recover (RecoverableTableEntry.tableId); absent = the newest.
    tableId: Option[Long] = None
)

/** The self-service undrop (`POST /api/profile/undrop`, MCP `undrop_table` for a non-admin): the
  * caller's own tenant, never named here.
  */
final case class ProfileUndropRequest(
    tenantDb: String,
    schema: String,
    table: String,
    asName: Option[String] = None,
    // Which drop of the name to recover (RecoverableTableEntry.tableId); absent = the newest. The
    // recovery still reads that table's own last live snapshot: a regular user picks no snapshot.
    tableId: Option[Long] = None
)

final case class UndropResponse(
    schema: String,
    table: String,
    restoredAs: String,
    fromSnapshot: Long
)

// ----- Restore (Spec 04) -----
/** `to` is a snapshot id (all digits) or a tag name, the same bound grammar as the data diff.
  * `dryRun` defaults to false when absent; `expectedCurrentSnapshot` is the optional concurrency
  * guard: when present and the table's latest snapshot differs, the handler replies 409 before
  * executing.
  */
final case class RestoreRequest(
    tenant: String,
    tenantDb: String,
    schema: String,
    table: String,
    to: String,
    dryRun: Option[Boolean] = None,
    expectedCurrentSnapshot: Option[Long] = None
)

/** `summary` is set on dry-runs only: the Spec 02 aggregate over `(toSnapshot, currentSnapshot]`,
  * i.e. exactly the changes the restore will undo. `newSnapshot` is set on executes only: the
  * replace snapshot (the new table record's begin_snapshot).
  */
final case class RestoreResponse(
    schema: String,
    table: String,
    toSnapshot: Long,
    currentSnapshot: Long,
    summary: Option[DataDiffSummary] = None,
    newSnapshot: Option[Long] = None,
    dryRun: Boolean
)

/** One column whose declared type differs between the `from` and `to` snapshots of a two-snapshot
  * schema diff (Spec 00 Task 6). Only columns present at BOTH ends are considered here; an added or
  * removed column shows up in `SchemaDiffResponse.added` / `.removed` instead.
  */
final case class SchemaDiffColumnType(column: String, fromType: String, toType: String)

/** One column whose nullability differs between the `from` and `to` snapshots. Same "both ends
  * present" caveat as [[SchemaDiffColumnType]].
  */
final case class SchemaDiffNullability(column: String, fromNullable: Boolean, toNullable: Boolean)

/** Column-level schema diff between two DuckLake snapshots of one table (Spec 00 time-travel
  * viewer). `from` / `to` are the resolved snapshot ids (after the request's `from`/`to` selectors
  * -- a snapshot id or a tag name -- are each resolved via [[SnapshotSelector]]).
  */
final case class SchemaDiffResponse(
    from: Long,
    to: Long,
    added: List[CatalogColumnEntry],
    removed: List[CatalogColumnEntry],
    typeChanged: List[SchemaDiffColumnType],
    nullabilityChanged: List[SchemaDiffNullability]
)

// ---------- Branches (Epic 1) ----------

/** `fromSnapshot` is reserved: v1 forks at the parent head and refuses any other value with 409
  * `fork_snapshot_unsupported`. `ttlHours`: absent = the manager default; 0 = never expires, an
  * admin's only; anyone else asks for 1 up to that default, when it has one.
  */
final case class BranchCreateRequest(
    tenant: String,
    tenantDb: String,
    name: String,
    ttlHours: Option[Int] = None,
    fromSnapshot: Option[Long] = None
)

final case class BranchOpRequest(tenant: String, tenantDb: String, branch: String)

/** `onConflict`: `main` or `branch`; absent, any conflict refuses the merge. `keys`: `schema.table`
  * to the columns that catch rows both sides inserted.
  */
final case class BranchProposeRequest(
    tenant: String,
    tenantDb: String,
    branch: String,
    onConflict: Option[String] = None,
    keys: Map[String, List[String]] = Map.empty
)

/** `proposalId`: the open proposal the approver read; another one in its place is 409
  * `proposal_replaced`. `expectedMainSnapshot`: refuse with 409 `concurrent_write` when main moved
  * past it. `holdWriters`: refuse other commits on the merged tables until the merge ends.
  */
final case class BranchMergeRequest(
    tenant: String,
    tenantDb: String,
    branch: String,
    proposalId: String,
    expectedMainSnapshot: Option[Long] = None,
    holdWriters: Boolean = false
)

/** `database` is the PARENT tenant-db; `catalogDb` the branch's own catalog database and `pool` its
  * pool (both internal names, surfaced for operators).
  */
final case class BranchEntry(
    id: String,
    tenant: String,
    database: String,
    name: String,
    status: String,
    forkSnapshot: Long,
    owner: String,
    pool: String,
    catalogDb: String,
    expiresAt: Option[java.time.Instant] = None,
    createdAt: Option[java.time.Instant] = None,
    updatedAt: Option[java.time.Instant] = None
)

final case class BranchListResponse(branches: List[BranchEntry])

/** One merge request of a branch. On an open proposal, an `error` starting `timeout: ` means a send
  * has no answer: a merge is running, or its batch can still land. To a non-admin, `summary`,
  * `conflicts` and `keys` name only the tables they hold a read grant on, and `rowConflicts` is
  * empty.
  */
final case class BranchMergeEntry(
    id: String,
    status: String,
    proposer: String,
    approver: Option[String] = None,
    mainSnapshotAtPropose: Long,
    mainSnapshotAfter: Option[Long] = None,
    tagName: Option[String] = None,
    error: Option[String] = None,
    summary: Json,
    conflicts: Json,
    createdAt: Option[java.time.Instant] = None,
    decidedAt: Option[java.time.Instant] = None,
    onConflict: Option[String] = None,
    keys: Map[String, List[String]] = Map.empty,
    holdWriters: Boolean = false,
    attempts: Int = 0,
    rowConflicts: List[BranchRowConflicts] = Nil
)

final case class BranchDetailResponse(branch: BranchEntry, merges: List[BranchMergeEntry])

/** What a merge would do to one table's rows, as the proposal saw it. Numbers and rowids only. An
  * admin who may not count the table gets `hasConflicts` and `countsUnavailable`, and zeros in the
  * other fields that are no counts. Anyone else who may not count it gets no entry at all.
  */
final case class BranchRowConflicts(
    schema: String,
    table: String,
    hasConflicts: Boolean,
    countsUnavailable: Boolean = false,
    toUpdate: Long = 0L,
    toDelete: Long = 0L,
    toInsert: Long = 0L,
    cellConflicts: Long = 0L,
    updateDeleteConflicts: Long = 0L,
    deleteUpdateConflicts: Long = 0L,
    keyMatches: Long = 0L,
    mainRowsByKey: Long = 0L,
    columnConflicts: Map[String, Long] = Map.empty,
    samples: Map[String, List[Long]] = Map.empty
)

/** `kind`: created | dropped | recreated | modified | altered. Counts are zero unless computed, and
  * count change events since the fork, one per snapshot a row changed in (see
  * `BranchChangesResponse.countsAre`); `countsUnavailable`: they were asked for and refused to the
  * requester or failed, so the zeros are no counts. `rowConflicts` carries numbers only for a
  * superuser and for a viewer whose own count of the table succeeded: for any other admin it says
  * `countsUnavailable`, with zeros that are no counts, and for anyone else it is absent.
  */
final case class BranchTableChange(
    schema: String,
    table: String,
    kind: String,
    inserted: Long = 0L,
    deleted: Long = 0L,
    updated: Long = 0L,
    mergeable: Boolean = true,
    reason: Option[String] = None,
    countsUnavailable: Boolean = false,
    /** Main changed this table's rows too: it merges cell by cell. */
    threeWay: Boolean = false,
    /** From the proposal: the open one, or, on a merge's reply, the one merged. */
    rowConflicts: Option[BranchRowConflicts] = None
)

final case class BranchConflictEntry(schema: String, table: String, reason: String)

/** `tables` and `conflicts` name what the viewer may see: an admin, every table; anyone else, the
  * tables they hold a read grant on, and no `unsupported` (raw verbs can name views and macros).
  * `otherTables` counts what that left out. `mergeable` is the whole branch's, whatever is listed.
  *
  * `rowConflictsStatus` says what the tables' `rowConflicts` are (issue #298). Row conflicts are
  * computed by a proposal, on a merge node, never by a read of the change set: `current`, the
  * proposal's, computed against main and the branch as they are now (always so on a proposal's or a
  * merge's reply); `stale`, main or the branch moved since the open proposal, so its numbers are
  * left out (propose again, as a merge would refuse with `conflicts_changed`); `not_computed`, no
  * proposal is open.
  *
  * `countsAre` says what the tables' `inserted` / `deleted` / `updated` count: `change_events`, one
  * per snapshot a row changed in since the fork, so a row updated twice counts twice and a row set
  * back to its fork value still counts. A proposal's `toInsert` / `toUpdate` / `toDelete` are net.
  */
final case class BranchChangesResponse(
    branch: String,
    forkSnapshot: Long,
    headSnapshot: Long,
    mainSnapshot: Long,
    tables: List[BranchTableChange],
    conflicts: List[BranchConflictEntry],
    unsupported: List[String],
    mergeable: Boolean,
    otherTables: Int = 0,
    rowConflictsStatus: String = BranchChangesResponse.RowConflictsCurrent,
    countsAre: String = BranchChangesResponse.ChangeEvents
)

object BranchChangesResponse:
  val RowConflictsCurrent     = "current"
  val RowConflictsStale       = "stale"
  val RowConflictsNotComputed = "not_computed"
  val ChangeEvents            = "change_events"

final case class BranchProposeResponse(
    branch: BranchEntry,
    merge: BranchMergeEntry,
    changes: BranchChangesResponse
)

final case class BranchMergeResponse(
    branch: BranchEntry,
    merge: BranchMergeEntry,
    changes: BranchChangesResponse
)

object Dtos:
  // Absent optional wire fields fall back to the case-class defaults: plain
  // deriveCodec is strict (it rejects a missing field even when the case class
  // has a default), so every DTO with defaults derives via ConfiguredCodec
  // under this Configuration instead of a hand-rolled codec that can silently
  // drift from its case class. DtosWireContractSpec pins the wire contract.
  private given Configuration = Configuration.default.withDefaults

  given Codec[RoleDistribution]                     = deriveCodec
  given Codec[NodeTolerationDto]                    = ConfiguredCodec.derived
  given Codec[NodePlacementDto]                     = ConfiguredCodec.derived
  given Codec[PoolCohortDto]                        = ConfiguredCodec.derived
  given Codec[CreatePoolRequest]                    = ConfiguredCodec.derived
  given Codec[ScalePoolRequest]                     = ConfiguredCodec.derived
  given Codec[StopPoolRequest]                      = ConfiguredCodec.derived
  given Codec[DeletePoolRequest]                    = ConfiguredCodec.derived
  given Codec[SuspendPoolRequest]                   = deriveCodec
  given Codec[ResumePoolRequest]                    = deriveCodec
  given Codec[CatalogAttachFailureDto]              = deriveCodec
  given Codec[NodeInfo]                             = ConfiguredCodec.derived
  given Codec[PoolResponse]                         = deriveCodec
  given Codec[SetPoolResourcesRequest]              = deriveCodec
  given Codec[SetPoolInitSqlRequest]                = deriveCodec
  given Codec[SetPoolTemplateRequest]               = deriveCodec
  given Codec[SetPoolAutoscaleRequest]              = ConfiguredCodec.derived
  given Codec[SetPoolSplitRequest]                  = ConfiguredCodec.derived
  given Codec[SetPoolExportsRequest]                = ConfiguredCodec.derived
  given Codec[SetPoolStatementTimeoutRequest]       = ConfiguredCodec.derived
  given Codec[PoolListResponse]                     = deriveCodec
  given Codec[ProfilePool]                          = deriveCodec
  given Codec[ProfilePoolsResponse]                 = deriveCodec
  given Codec[ProfileDatabase]                      = deriveCodec
  given Codec[ProfileDatabasesResponse]             = deriveCodec
  given Codec[HealthResponse]                       = deriveCodec
  given Codec[SetMaxConcurrentRequest]              = deriveCodec
  given Codec[NodeOpRequest]                        = deriveCodec
  given Codec[FleetNodeReportDto]                   = deriveCodec
  given Codec[FleetHeartbeatRequest]                = deriveCodec
  given Codec[FleetPoolKeyDto]                      = deriveCodec
  given Codec[FleetNodeExtensionsDto]               = deriveCodec
  given Codec[FleetNodeFilesDto]                    = deriveCodec
  given Codec[FleetNodeAuthzLimitsDto]              = deriveCodec
  given Codec[FleetAssignmentDto]                   = deriveCodec
  given Codec[FleetHeartbeatResponse]               = deriveCodec
  given Codec[FleetServerDto]                       = deriveCodec
  given Codec[FleetServerListResponse]              = deriveCodec
  given Codec[FleetServerOpRequest]                 = deriveCodec
  given Codec[TenantRequest]                        = ConfiguredCodec.derived
  given Codec[TenantResponse]                       = deriveCodec
  given Codec[TenantListResponse]                   = deriveCodec
  given Codec[TenantOpRequest]                      = deriveCodec
  given Codec[SetTenantDisabledRequest]             = deriveCodec
  given Codec[SetTenantAuthRequest]                 = ConfiguredCodec.derived
  given Codec[SetTenantAclRequest]                  = ConfiguredCodec.derived
  given Codec[SetTenantPatMaxTtlRequest]            = ConfiguredCodec.derived
  given Codec[TenantPatMaxTtlResponse]              = deriveCodec
  given Codec[OpaTestRequest]                       = ConfiguredCodec.derived
  given Codec[OpaTestResponse]                      = deriveCodec
  given Codec[TenantLocationDto]                    = deriveCodec
  given Codec[TenantLocationListRequest]            = deriveCodec
  given Codec[TenantLocationListResponse]           = deriveCodec
  given Codec[AddTenantLocationRequest]             = ConfiguredCodec.derived
  given Codec[RemoveTenantLocationRequest]          = deriveCodec
  given Codec[TenantLocationChangeResponse]         = deriveCodec
  given Codec[WorkloadIssuerDto]                    = deriveCodec
  given Codec[WorkloadPresetDto]                    = deriveCodec
  given Codec[WorkloadDefaultsDto]                  = deriveCodec
  given Codec[WorkloadIssuerListRequest]            = deriveCodec
  given Codec[WorkloadIssuerListResponse]           = deriveCodec
  given Codec[WorkloadIssuerCreateRequest]          = ConfiguredCodec.derived
  given Codec[WorkloadIssuerUpdateRequest]          = ConfiguredCodec.derived
  given Codec[WorkloadIssuerDeleteRequest]          = deriveCodec
  given Codec[WorkloadIssuerResponse]               = deriveCodec
  given Codec[WorkloadMappingDto]                   = deriveCodec
  given Codec[WorkloadMappingListRequest]           = ConfiguredCodec.derived
  given Codec[WorkloadMappingListResponse]          = deriveCodec
  given Codec[WorkloadMappingCreateRequest]         = deriveCodec
  given Codec[WorkloadMappingDeleteRequest]         = deriveCodec
  given Codec[WorkloadMappingResponse]              = deriveCodec
  given Codec[WorkloadCheckRequest]                 = deriveCodec
  given Codec[WorkloadCheckResponse]                = deriveCodec
  given Codec[S3CredentialDto]                      = deriveCodec
  given Codec[S3CredentialListResponse]             = deriveCodec
  given Codec[ProfileS3ListRequest]                 = deriveCodec
  given Codec[ProfileS3AddRequest]                  = ConfiguredCodec.derived
  given Codec[ProfileS3RemoveRequest]               = deriveCodec
  given Codec[UserS3ListRequest]                    = deriveCodec
  given Codec[UserS3RemoveRequest]                  = deriveCodec
  given Codec[OAuthGrantEntry]                      = deriveCodec
  given Codec[OAuthGrantListResponse]               = deriveCodec
  given Codec[ProfileAppsListRequest]               = deriveCodec
  given Codec[OAuthGrantRevokeRequest]              = deriveCodec
  given Codec[UserAppsListRequest]                  = deriveCodec
  given Codec[SetAccessDecisionsRequest]            = deriveCodec
  given Codec[SetTenantMcpOAuthRequest]             = deriveCodec
  given Codec[TenantMcpOAuthResponse]               = deriveCodec
  given Codec[SetPoolDisabledRequest]               = deriveCodec
  given Codec[ExportStartRequest]                   = ConfiguredCodec.derived
  given Codec[ExportIdRequest]                      = deriveCodec
  given Codec[ExportListRequest]                    = ConfiguredCodec.derived
  given Codec[ExportDestinationsRequest]            = deriveCodec
  given Codec[ExportJobDto]                         = deriveCodec
  given Codec[ExportJobResponse]                    = deriveCodec
  given Codec[ExportListResponse]                   = deriveCodec
  given Codec[ExportLinkResponse]                   = deriveCodec
  given Codec[ExportOpenResponse]                   = deriveCodec
  given Codec[ExportDestinationDto]                 = deriveCodec
  given Codec[ExportDestinationListResponse]        = deriveCodec
  given Codec[TenantExportDestinationListRequest]   = deriveCodec
  given Codec[TenantExportDestinationAddRequest]    = ConfiguredCodec.derived
  given Codec[TenantExportDestinationUpdateRequest] = ConfiguredCodec.derived
  given Codec[TenantExportDestinationRemoveRequest] = deriveCodec
  given Codec[ConsoleLinkView]                      = deriveCodec
  given Codec[ClientConfigResponse]                 = deriveCodec
  given Codec[ConfigEntryView]                      = deriveCodec
  given Codec[ConfigListResponse]                   = deriveCodec
  given Codec[ManifestImportSummary]                = deriveCodec

  given Codec[TenantDbRequest]           = ConfiguredCodec.derived
  given Codec[TenantDbResponse]          = deriveCodec
  given Codec[TenantDbListResponse]      = deriveCodec
  given Codec[MetastoreDefaultsResponse] = ConfiguredCodec.derived
  // ConfiguredCodec so an old body without `purgeManagedData` still decodes.
  given Codec[TenantDbOpRequest]      = ConfiguredCodec.derived
  given Codec[UpdateTenantDbRequest]  = deriveCodec
  given Codec[FailedRestart]          = deriveCodec
  given Codec[UpdateTenantDbResponse] = deriveCodec

  given Codec[LoginRequest] = deriveCodec
  // ConfiguredCodec so a body that omits the optional `tenant` still decodes.
  given Codec[ChangePasswordRequest] = ConfiguredCodec.derived
  // ConfiguredCodec so a body that omits the optional `tenant` still decodes.
  given Codec[ForgotPasswordRequest] = ConfiguredCodec.derived
  given Codec[ResetPasswordRequest]  = ConfiguredCodec.derived
  given Codec[LoginResponse]         = ConfiguredCodec.derived
  given Codec[WhoamiResponse]        = ConfiguredCodec.derived
  given Codec[AuthModeResponse]      = ConfiguredCodec.derived

  given Codec[SsoTicketResponse] = deriveCodec
  given Codec[RefreshResponse]   = deriveCodec
  given Codec[SsoRedeemRequest]  = deriveCodec
  given Codec[SsoRedeemResponse] = deriveCodec

  // Personal access tokens. ConfiguredCodec throughout so a body omitting an
  // optional field (`expiresAt`) still decodes against the defaults.
  given Codec[PatCreateRequest]  = ConfiguredCodec.derived
  given Codec[PatCreateResponse] = ConfiguredCodec.derived
  given Codec[PatScope]          = ConfiguredCodec.derived
  given Codec[PatEntry]          = ConfiguredCodec.derived
  given Codec[PatNoticeEntry]    = ConfiguredCodec.derived
  given Codec[PatListResponse]   = ConfiguredCodec.derived
  given Codec[PatToolEntry]      = ConfiguredCodec.derived
  given Codec[PatToolsResponse]  = ConfiguredCodec.derived
  given Codec[PatRevokeRequest]  = ConfiguredCodec.derived
  given Codec[PatRevokeResponse] = ConfiguredCodec.derived
  given Codec[PatDeleteRequest]  = ConfiguredCodec.derived

  given Codec[UserPatListRequest]   = ConfiguredCodec.derived
  given Codec[UserPatRevokeRequest] = ConfiguredCodec.derived

  given Codec[StatementHistoryEntry]    = deriveCodec
  given Codec[StatementHistoryResponse] = deriveCodec

  // History: trends and statement search
  given Codec[TrendBucketEntry]         = deriveCodec
  given Codec[TrendsResponse]           = deriveCodec
  given Codec[StatementTaskEntry]       = deriveCodec
  given Codec[StatementHistoryRowEntry] = deriveCodec
  given Codec[StatementSearchResponse]  = deriveCodec
  given Codec[StatementRunResponse]     = deriveCodec

  // Usage and accounting
  // computeMs is the admin usage's (decision 25): absent, never null, where it is not filled.
  given Codec[UsageDayEntry] = Codec.from(
    deriveDecoder[UsageDayEntry],
    deriveEncoder[UsageDayEntry]
      .mapJsonObject(o => if o("computeMs").exists(_.isNull) then o.remove("computeMs") else o)
  )
  given Codec[UsageGroupEntry] = Codec.from(
    deriveDecoder[UsageGroupEntry],
    deriveEncoder[UsageGroupEntry]
      .mapJsonObject(o => if o("computeMs").exists(_.isNull) then o.remove("computeMs") else o)
  )
  given Codec[UsageResponse] = deriveCodec

  // Audit log
  given Codec[AuditEventEntry]      = deriveCodec
  given Codec[AuditListResponse]    = deriveCodec
  given Codec[AuditActionsResponse] = deriveCodec

  // RBAC: users
  // The `role` key was renamed to `kind`. Without the guard an old client's `"role":"admin"` is an
  // unknown key the decoder ignores: create would mint a `kind=user` account and update would
  // silently do nothing. Refused instead, so the caller sees a 400 naming the new field.
  private def refusingLegacyRoleKey[A](derived: Codec[A]): Codec[A] =
    Codec.from(
      Decoder.instance { c =>
        if c.downField("role").succeeded then
          Left(
            DecodingFailure(
              "the field `role` was renamed to `kind` (admin | user); `roles` lists RBAC roles",
              c.history
            )
          )
        else derived(c)
      },
      derived
    )
  given Codec[UserCreateRequest] = refusingLegacyRoleKey(ConfiguredCodec.derived)
  given Codec[UserUpdateRequest] = refusingLegacyRoleKey(deriveCodec)
  given Codec[UserDeleteRequest] = deriveCodec
  given Codec[UserResponse]      = ConfiguredCodec.derived
  given Codec[UserListResponse]  = deriveCodec

  // Platform staff roles and console pages (issue #274)
  given Codec[PlatformPermissionView]         = deriveCodec
  given Codec[PlatformPermissionListResponse] = deriveCodec
  given Codec[PlatformRoleView]               = deriveCodec
  given Codec[PlatformRoleListResponse]       = deriveCodec
  given Codec[PlatformRoleCreateRequest]      = ConfiguredCodec.derived
  given Codec[PlatformRoleUpdateRequest]      = deriveCodec
  given Codec[PlatformRoleDeleteRequest]      = deriveCodec
  given Codec[StaffListResponse]              = deriveCodec
  given Codec[ConsolePageView]                = deriveCodec
  given Codec[ConsolePagesResponse]           = deriveCodec
  given Codec[FederatedSourceTypeView]        = deriveCodec
  given Codec[FederatedSourceTypesResponse]   = deriveCodec

  // RBAC: roles
  given Codec[RoleCreateRequest]           = deriveCodec
  given Codec[RoleDeleteRequest]           = deriveCodec
  given Codec[RoleResponse]                = deriveCodec
  given Codec[RoleListResponse]            = deriveCodec
  given Codec[RolePermissionGrantRequest]  = ConfiguredCodec.derived
  given Codec[RolePermissionRevokeRequest] = deriveCodec
  given Codec[RolePermissionResponse]      = deriveCodec
  given Codec[RolePermissionListResponse]  = deriveCodec

  // RBAC: groups
  given Codec[GroupCreateRequest] = deriveCodec
  given Codec[GroupDeleteRequest] = deriveCodec
  given Codec[GroupResponse]      = deriveCodec
  given Codec[GroupListResponse]  = deriveCodec

  given Codec[UserRoleMembershipRequest]  = deriveCodec
  given Codec[UserGroupMembershipRequest] = deriveCodec
  given Codec[GroupRoleMembershipRequest] = deriveCodec

  // RBAC: column policies
  given Codec[ColumnPolicyDto]           = deriveCodec
  given Codec[CreateColumnPolicyRequest] = ConfiguredCodec.derived
  given Codec[UpdateColumnPolicyRequest] = ConfiguredCodec.derived
  given Codec[DeleteColumnPolicyRequest] = deriveCodec
  given Codec[ColumnPolicyListResponse]  = deriveCodec

  // RBAC: row policies
  given Codec[RowPolicyDto]           = deriveCodec
  given Codec[CreateRowPolicyRequest] = ConfiguredCodec.derived
  given Codec[UpdateRowPolicyRequest] = ConfiguredCodec.derived
  given Codec[DeleteRowPolicyRequest] = deriveCodec
  given Codec[RowPolicyListResponse]  = deriveCodec

  // RBAC: pool permissions
  given Codec[PoolPermissionGrantRequest]  = deriveCodec
  given Codec[PoolPermissionRevokeRequest] = deriveCodec
  given Codec[PoolPermissionResponse]      = deriveCodec
  given Codec[PoolPermissionListResponse]  = deriveCodec

  given Codec[EffectivePermissionsResponse] = deriveCodec

  // Catalog browser
  given Codec[CatalogSchemaEntry]         = deriveCodec
  given Codec[CatalogTableEntry]          = deriveCodec
  given Codec[CatalogColumnEntry]         = deriveCodec
  given Codec[CatalogDataFileEntry]       = deriveCodec
  given Codec[CatalogTableDetailResponse] = deriveCodec
  given Codec[CatalogTableRef]            = deriveCodec
  given Codec[CatalogSnapshotEntry]       = deriveCodec
  given Codec[CatalogHistoryTableRef]     = deriveCodec
  given Codec[CatalogHistoryCommit]       = deriveCodec
  given Codec[CatalogHistoryResponse]     = deriveCodec

  // Federation
  given Codec[FederatedSourceCreateRequest] = ConfiguredCodec.derived
  given Codec[FederatedSourceResponse]      = deriveCodec
  given Codec[FederatedSourceListResponse]  = deriveCodec
  given Codec[FederatedSecretUpsertRequest] = deriveCodec
  given Codec[FederatedSecretResponse]      = deriveCodec
  given Codec[FederatedSecretListResponse]  = deriveCodec

  // Active statement management
  given Codec[ActiveStatementInfo]      = deriveCodec
  given Codec[ActiveStatementsResponse] = deriveCodec
  given Codec[KillStatementRequest]     = deriveCodec
  given Codec[KillStatementResponse]    = deriveCodec

  // Snapshot tags: hand-rolled codecs because the wire field is "protected" (a Scala keyword).
  given Codec[CatalogTagEntry] = Codec.from(
    Decoder.instance { c =>
      for
        name        <- c.get[String]("name")
        snapshotId  <- c.get[Long]("snapshotId")
        isProtected <- c.getOrElse[Boolean]("protected")(false)
        createdBy   <- c.get[Option[String]]("createdBy")
        createdAt   <- c.get[Option[java.time.Instant]]("createdAt")
        exists      <- c.getOrElse[Boolean]("exists")(true)
      yield CatalogTagEntry(name, snapshotId, isProtected, createdBy, createdAt, exists)
    },
    Encoder.instance { t =>
      Json.obj(
        "name"       -> Json.fromString(t.name),
        "snapshotId" -> Json.fromLong(t.snapshotId),
        "protected"  -> Json.fromBoolean(t.isProtected),
        "createdBy"  -> t.createdBy.fold(Json.Null)(Json.fromString),
        "createdAt"  -> t.createdAt.fold(Json.Null)(i => Json.fromString(i.toString)),
        "exists"     -> Json.fromBoolean(t.exists)
      )
    }
  )
  given Codec[TagCreateRequest] = Codec.from(
    Decoder.instance { c =>
      for
        tenant      <- c.get[String]("tenant")
        tenantDb    <- c.get[String]("tenantDb")
        name        <- c.get[String]("name")
        snapshotId  <- c.get[Long]("snapshotId")
        isProtected <- c.getOrElse[Boolean]("protected")(false)
      yield TagCreateRequest(tenant, tenantDb, name, snapshotId, isProtected)
    },
    Encoder.instance { r =>
      Json.obj(
        "tenant"     -> Json.fromString(r.tenant),
        "tenantDb"   -> Json.fromString(r.tenantDb),
        "name"       -> Json.fromString(r.name),
        "snapshotId" -> Json.fromLong(r.snapshotId),
        "protected"  -> Json.fromBoolean(r.isProtected)
      )
    }
  )
  given Codec[TagDeleteRequest]  = deriveCodec
  given Codec[TagProtectRequest] = Codec.from(
    Decoder.instance { c =>
      for
        tenant      <- c.get[String]("tenant")
        tenantDb    <- c.get[String]("tenantDb")
        name        <- c.get[String]("name")
        isProtected <- c.get[Boolean]("protected")
      yield TagProtectRequest(tenant, tenantDb, name, isProtected)
    },
    Encoder.instance { r =>
      Json.obj(
        "tenant"    -> Json.fromString(r.tenant),
        "tenantDb"  -> Json.fromString(r.tenantDb),
        "name"      -> Json.fromString(r.name),
        "protected" -> Json.fromBoolean(r.isProtected)
      )
    }
  )

  // Managed maintenance (EPIC Spec 09).
  given Codec[MaintenancePolicyUpsertRequest] = ConfiguredCodec.derived
  given Codec[MaintenancePolicyDeleteRequest] = deriveCodec
  given Codec[MaintenancePolicyEntry]         = deriveCodec
  given Codec[MaintenanceEffectiveEntry]      = deriveCodec
  given Codec[MaintenancePolicyListResponse]  = deriveCodec
  given Codec[MaintenanceRunEntry]            = deriveCodec
  given Codec[MaintenanceRunRequest]          = ConfiguredCodec.derived
  given Codec[MaintenanceRunResponse]         = deriveCodec

  // Catalog data preview
  given Codec[PreviewColumn]              = deriveCodec
  given Codec[PreviewResponse]            = deriveCodec
  given Codec[IcebergSnapshotEntry]       = deriveCodec
  given Codec[IcebergHistoryResponse]     = deriveCodec
  given Codec[IcebergFileEntry]           = deriveCodec
  given Codec[IcebergTableDetailResponse] = deriveCodec
  given Codec[IcebergPreviewResponse]     = deriveCodec
  given Codec[IcebergDiffRow]             = deriveCodec
  given Codec[IcebergDiffResponse]        = deriveCodec
  given Codec[DataDiffSummary]            = deriveCodec
  given Codec[DataDiffEntry]              = deriveCodec
  given Codec[DataDiffResponse]           = deriveCodec
  given Codec[RecoverableTableEntry]      = deriveCodec
  given Codec[RecoverableListResponse]    = deriveCodec
  given Codec[UndropRequest]              = deriveCodec
  given Codec[ProfileUndropRequest]       = ConfiguredCodec.derived
  given Codec[UndropResponse]             = deriveCodec
  given Codec[RestoreRequest]             = deriveCodec
  given Codec[RestoreResponse]            = deriveCodec

  // Schema diff (Task 6)
  given Codec[SchemaDiffColumnType]  = deriveCodec
  given Codec[SchemaDiffNullability] = deriveCodec
  given Codec[SchemaDiffResponse]    = deriveCodec

  // Branches (Epic 1)
  given Codec[BranchCreateRequest]   = ConfiguredCodec.derived
  given Codec[BranchOpRequest]       = ConfiguredCodec.derived
  given Codec[BranchProposeRequest]  = ConfiguredCodec.derived
  given Codec[BranchMergeRequest]    = ConfiguredCodec.derived
  given Codec[BranchEntry]           = ConfiguredCodec.derived
  given Codec[BranchListResponse]    = ConfiguredCodec.derived
  given Codec[BranchRowConflicts]    = ConfiguredCodec.derived
  given Codec[BranchMergeEntry]      = ConfiguredCodec.derived
  given Codec[BranchDetailResponse]  = ConfiguredCodec.derived
  given Codec[BranchTableChange]     = ConfiguredCodec.derived
  given Codec[BranchConflictEntry]   = ConfiguredCodec.derived
  given Codec[BranchChangesResponse] = ConfiguredCodec.derived
  given Codec[BranchProposeResponse] = ConfiguredCodec.derived
  given Codec[BranchMergeResponse]   = ConfiguredCodec.derived

  // Optional fields are dropped, not written as null: every non-fleet error body stays two-field.
  given Codec[ErrorAction] =
    Codec.from(deriveDecoder[ErrorAction], deriveEncoder[ErrorAction].mapJson(_.dropNullValues))
  given Codec[ErrorResponse] =
    Codec.from(deriveDecoder[ErrorResponse], deriveEncoder[ErrorResponse].mapJson(_.dropNullValues))
