package ai.starlake.quack.ondemand.api

import ai.starlake.quack.model.TenantDbKind
import ai.starlake.quack.ondemand.PoolSupervisor
import ai.starlake.quack.ondemand.auth.SessionScope
import ai.starlake.quack.ondemand.catalog.{DuckLakeCatalogReader, NodeCatalog, NodeCatalogFailure}
import ai.starlake.quack.ondemand.state.ControlPlaneStore
import ai.starlake.quack.ondemand.telemetry.{AuditActions, AuditRecorder}
import sttp.model.StatusCode

/** Catalog browser handlers. Catalog reads are scoped to a specific `(tenant, tenantDb)` pair
  * because each tenant-db owns its own DuckLake catalog. Tests stub `resolveReader`; production
  * wires it to a `(tenant, tenantDb) -> reader` cache backed by
  * `PoolSupervisor.effectiveMetastoreFor`.
  *
  * Every read is session-gated (Spec 00 closed the former ungated drift): tenant resolve ->
  * [[TenantScopeCheck]] -> tenant-db lookup, mirroring [[TagHandlers]]' gate. Unlike tags, a
  * non-DuckLake tenant-db is NOT rejected with `invalid_kind`: a `duckdb-file` / `memory` catalog
  * lives inside the node (no `ducklake_*` tables to query in Postgres), so `kindOf` routes its
  * schema, table and column reads to `nodeCatalog`, which asks a node of the database's pool
  * (waking a suspended one). Snapshots stay empty for those kinds and a time-travel selector is a
  * 400: they have no snapshot history. Without a `nodeCatalog` the reads keep the empty-result UX.
  *
  * When `auditReads` is on, each gated read emits one
  * [[ai.starlake.quack.ondemand.telemetry.AuditActions.CatalogRead AuditActions.CatalogRead]] event
  * (endpoint + tenant + db); off by default because reads are chatty.
  */
final class CatalogHandlers(
    resolveReader: (String, String) => DuckLakeCatalogReader,
    sup: PoolSupervisor,
    store: ControlPlaneStore,
    kindOf: (String, String) => Option[TenantDbKind] = (_, _) => Some(TenantDbKind.DuckLake),
    nodeCatalog: Option[NodeCatalog] = None,
    audit: AuditRecorder = AuditRecorder.noop,
    auditReads: Boolean = false
):

  private type Res[T] = Either[(StatusCode, ErrorResponse), T]

  private def err(code: StatusCode, error: String, msg: String) =
    Left((code, ErrorResponse(error, msg)))

  private def isDuckLake(tenant: String, tenantDb: String): Boolean =
    kindOf(tenant, tenantDb).contains(TenantDbKind.DuckLake)

  /** A node-held catalog read (`duckdb-file` / `memory`), or `empty` without a [[NodeCatalog]]. */
  private def fromNode[T](empty: => T)(
      read: NodeCatalog => Either[NodeCatalogFailure, T]
  ): Res[T] =
    nodeCatalog.fold[Res[T]](Right(empty))(nc => read(nc).left.map(CatalogHandlers.nodeFailure))

  /** [[TenantDbGate]] shared by the four reads. Left = ready-made rejection; Right = (tenantId,
    * tenantDbName).
    */
  private def gate(rawTenant: String, tenantDb: String, apiKey: Option[String])(
      scopeOf: SessionScope.Resolver
  ): Either[(StatusCode, ErrorResponse), (String, String)] =
    TenantDbGate(sup, rawTenant, tenantDb, apiKey)(scopeOf)

  /** Gate + selective read audit around `read`. The audit outcome tracks the gate, not the read: a
    * table-level 404 after an admitted gate is still an "ok" (authorized) read attempt.
    */
  private def gated[T](
      endpoint: String,
      rawTenant: String,
      tenantDb: String,
      apiKey: Option[String]
  )(scopeOf: SessionScope.Resolver)(read: (String, String) => Res[T]): Res[T] =
    gate(rawTenant, tenantDb, apiKey)(scopeOf) match
      case Left(e) =>
        if auditReads then
          audit.rest(
            apiKey,
            "control-plane",
            AuditActions.CatalogRead,
            "denied",
            detail = Map("endpoint" -> endpoint)
          )
        Left(e)
      case Right((tid, db)) =>
        if auditReads then
          audit.rest(
            apiKey,
            "control-plane",
            AuditActions.CatalogRead,
            "ok",
            tenant = Some(tid),
            target = Some(db),
            detail = Map("endpoint" -> endpoint)
          )
        read(tid, db)

  def listSchemas(tenant: String, tenantDb: String, apiKey: Option[String])(
      scopeOf: SessionScope.Resolver
  ): Res[List[CatalogSchemaEntry]] =
    gated("schemas", tenant, tenantDb, apiKey)(scopeOf) { (tid, db) =>
      if isDuckLake(tid, db) then Right(resolveReader(tid, db).listSchemas())
      else fromNode(List.empty[CatalogSchemaEntry])(_.listSchemas(tid, db))
    }

  def listTables(tenant: String, tenantDb: String, schema: String, apiKey: Option[String])(
      scopeOf: SessionScope.Resolver
  ): Res[List[CatalogTableEntry]] =
    gated("tables", tenant, tenantDb, apiKey)(scopeOf) { (tid, db) =>
      if isDuckLake(tid, db) then Right(resolveReader(tid, db).listTables(schema))
      else fromNode(List.empty[CatalogTableEntry])(_.listTables(tid, db, schema))
    }.map(ts => if scopeOf(apiKey).superuser then ts else ts.map(shownToTenant))

  /** A table's folder as a caller who is not a superuser reads it: never the managed bucket. */
  private def shownToTenant(t: CatalogTableEntry): CatalogTableEntry =
    t.copy(folder = t.folder.map(sup.managedBucketMask.mask(_)))

  /** A table's detail as a caller who is not a superuser reads it: its folder and its data files
    * name the display bucket in place of the managed one.
    */
  private def shownToTenant(d: CatalogTableDetailResponse): CatalogTableDetailResponse =
    d.copy(
      table = shownToTenant(d.table),
      dataFiles = d.dataFiles.map(f => f.copy(path = sup.managedBucketMask.mask(f.path)))
    )

  def listSnapshots(
      tenant: String,
      tenantDb: String,
      limit: Option[Int],
      before: Option[Long],
      table: Option[String],
      apiKey: Option[String]
  )(scopeOf: SessionScope.Resolver): Res[List[CatalogSnapshotEntry]] =
    gated("snapshots", tenant, tenantDb, apiKey)(scopeOf) { (tid, db) =>
      Right(
        if !isDuckLake(tid, db) then Nil
        else
          val effectiveLimit = limit.getOrElse(200).max(1).min(1000)
          val parsedTable    = table.flatMap { raw =>
            val dotIdx = raw.indexOf('.')
            if dotIdx > 0 && dotIdx < raw.length - 1 then
              Some((raw.substring(0, dotIdx), raw.substring(dotIdx + 1)))
            else None
          }
          resolveReader(tid, db).listSnapshots(effectiveLimit, before, parsedTable)
      )
    }

  /** The MCP `list_snapshots` read of a plain member
    * (`DuckLakeCatalogReader.listSnapshotsForMember`): the newest `limit` snapshots, and the
    * snapshots `taggedIds` name wherever they sit in the history (for the member's tags), both read
    * under the one gate, so the call audits once. `underPolicy`: the member holds a column or a row
    * policy, so a table whose name history is not stable is left out as well. Same gate and `limit`
    * bounds as [[listSnapshots]], no REST route.
    */
  def listSnapshotsForMember(
      tenant: String,
      tenantDb: String,
      limit: Option[Int],
      taggedIds: Set[Long],
      underPolicy: Boolean,
      apiKey: Option[String]
  )(
      scopeOf: SessionScope.Resolver
  ): Res[(List[DuckLakeCatalogReader.MemberSnapshot], List[DuckLakeCatalogReader.MemberSnapshot])] =
    gated("snapshots", tenant, tenantDb, apiKey)(scopeOf) { (tid, db) =>
      Right(
        if !isDuckLake(tid, db) then (Nil, Nil)
        else
          val reader = resolveReader(tid, db)
          (
            reader.listSnapshotsForMember(limit.getOrElse(200).max(1).min(1000), underPolicy),
            reader.listSnapshotsByIdsForMember(taggedIds, underPolicy)
          )
      )
    }

  /** Spec 00: at most one of asOf / asOfTag / asOfTs; a tag resolves to its snapshot id, asOfTs
    * resolves via timestamp lookup. A dangling tag/id (snapshot vacuumed) returns 410 expired; a
    * timestamp before first snapshot returns 422 invalid_snapshot.
    *
    * `resolvedAt` is timestamp-selector-only: it echoes the requested asOfTs instant. The asOf /
    * asOfTag arms leave it None because the reader has no by-id snapshot lookup, so fetching the
    * snapshot's committedAt would cost an extra JDBC roundtrip per table read.
    */
  def getTable(
      tenant: String,
      tenantDb: String,
      schema: String,
      table: String,
      asOf: Option[Long],
      asOfTag: Option[String],
      asOfTs: Option[java.time.Instant],
      apiKey: Option[String]
  )(scopeOf: SessionScope.Resolver): Res[CatalogTableDetailResponse] =
    getTableAsIs(tenant, tenantDb, schema, table, asOf, asOfTag, asOfTs, apiKey)(scopeOf)
      .map(d => if scopeOf(apiKey).superuser then d else shownToTenant(d))

  /** [[getTable]] before what a caller who is not a superuser is not shown is taken out. */
  private def getTableAsIs(
      tenant: String,
      tenantDb: String,
      schema: String,
      table: String,
      asOf: Option[Long],
      asOfTag: Option[String],
      asOfTs: Option[java.time.Instant],
      apiKey: Option[String]
  )(scopeOf: SessionScope.Resolver): Res[CatalogTableDetailResponse] =
    gated("table", tenant, tenantDb, apiKey)(scopeOf) { (tid, db) =>
      if !isDuckLake(tid, db) then
        if asOf.isDefined || asOfTag.isDefined || asOfTs.isDefined then
          err(
            StatusCode.BadRequest,
            "invalid_selector",
            "time travel (asOf / asOfTag / asOfTs) requires a ducklake tenant-db"
          )
        else
          fromNode(Option.empty[CatalogTableDetailResponse])(_.getTable(tid, db, schema, table))
            .flatMap {
              case Some(d) => Right(d)
              case None => err(StatusCode.NotFound, "not_found", s"table $schema.$table not found")
            }
      else
        val reader      = resolveReader(tid, db)
        val selectorRes = SnapshotSelector.resolve(
          asOf,
          asOfTag,
          asOfTs,
          maxId = () => reader.maxSnapshotId(),
          atOrBefore = (ts: java.time.Instant) => reader.snapshotAtOrBefore(ts),
          tagSnapshot = (tag: String) =>
            sup
              .findTenantDb(tid, tenantDb)
              .flatMap(td => store.findSnapshotTag(tid, td.name, tag).map(_.snapshotId)),
          exists = (id: Long) => reader.snapshotExists(id)
        )
        selectorRes match
          case Left(e) =>
            val (sc, errCode, msg) = SnapshotSelector.httpError(e)
            err(sc, errCode, msg)
          case Right(res) =>
            res match
              case SnapshotSelector.Resolution.Current =>
                val detail = reader.getTable(schema, table, None)
                detail match
                  case Some(d) => Right(d)
                  case None    =>
                    err(
                      StatusCode.NotFound,
                      "not_found",
                      s"table $schema.$table not found"
                    )
              case SnapshotSelector.Resolution.At(snapshotId, committedAt) =>
                val detail = reader.getTable(schema, table, Some(snapshotId))
                detail match
                  case Some(d) =>
                    Right(d.copy(resolvedSnapshot = Some(snapshotId), resolvedAt = committedAt))
                  case None =>
                    err(
                      StatusCode.NotFound,
                      "not_found",
                      s"table $schema.$table not found at snapshot $snapshotId"
                    )
    }

  /** Ungated schema listing for in-process composition ([[TenantDbHandlers]]' table counts). The
    * caller must already have scope-checked the tenant; never wire this to a route.
    */
  private[api] def listSchemasUnscoped(tenant: String, tenantDb: String): List[CatalogSchemaEntry] =
    if !isDuckLake(tenant, tenantDb) then Nil else resolveReader(tenant, tenantDb).listSchemas()

object CatalogHandlers:

  /** REST shape of a node-held catalog read failure: no pool is a 404 like the preview's `no_pool`;
    * a node error or timeout is a 502, the catalog being unreachable rather than the request being
    * wrong.
    */
  def nodeFailure(f: NodeCatalogFailure): (StatusCode, ErrorResponse) = f match
    case NodeCatalogFailure.NoPool =>
      (
        StatusCode.NotFound,
        ErrorResponse(
          "no_pool",
          "this database has no pool; its catalog is read from a node of one of its pools"
        )
      )
    case NodeCatalogFailure.TimedOut =>
      (
        StatusCode.BadGateway,
        ErrorResponse("catalog_unavailable", "reading the catalog from the node timed out")
      )
    case NodeCatalogFailure.Failed(message) =>
      (StatusCode.BadGateway, ErrorResponse("catalog_unavailable", message))
