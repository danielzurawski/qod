package ai.starlake.quack.mcp

import ai.starlake.quack.model.TenantDb
import ai.starlake.quack.ondemand.PoolSupervisor
import ai.starlake.quack.ondemand.api.{
  BranchHandlers,
  CatalogHistoryCommit,
  CatalogHistoryResponse,
  CatalogSnapshotEntry,
  CatalogTableDetailResponse,
  CatalogTableEntry,
  CatalogTagEntry,
  ExecCaller,
  TenantDbGate
}
import ai.starlake.quack.ondemand.auth.SessionScope
import ai.starlake.quack.ondemand.branch.BranchMergeSql
import ai.starlake.quack.ondemand.catalog.DuckLakeCatalogReader.MemberSnapshot
import ai.starlake.quack.ondemand.rbac.{Attenuation, EffectiveSet, HandshakeDenial}
import io.circe.Json

import java.util.Locale

/** How an MCP principal reaches one database's catalog reads (issue #297). The catalog handlers
  * gate on an admin grant (`TenantDbGate`), so the data tier's discovery tools refused every plain
  * member, who could still query through `run_sql`. An admin of the tenant, or a superuser, keeps
  * the handlers' own gate. Anyone else is admitted the way a member branches
  * (`BranchHandlers.admittedAsMember`): their own tenant only (`McpToolArgs.tenantOf` already pins
  * it), a pool of the database the token's axes allow and the handshake admits, and then only the
  * tables their grants cover for reading, the rule of `SHOW TABLES` under filtered metadata. The
  * catalog readers query the DuckLake catalog directly, so the filter is applied here, on every
  * name a reply carries, along with storage paths a member has no use for. So are row and file
  * counts for a member holding a row policy: the catalog's counts are the table's, not the rows the
  * policy lets them read, so they would tell how many rows it hides, and a table's file count grows
  * with it (the branch endpoints give such a viewer no counts either). And a member holding a
  * column or a row policy reads the author and the commit message of their own commits only (#314):
  * another writer's are free text and an identity that may tell what the policy keeps from them.
  * For the same reason they get no tag another user's name is on (a branch merge's).
  */
private[mcp] final class McpCatalogReach(sup: PoolSupervisor, scopeOf: SessionScope.Resolver):

  import McpCatalogReach.*

  private def tenantId(tenant: String): String =
    TenantDbGate.resolveTenantId(sup, tenant).getOrElse(tenant)

  /** Whether the caller reads `tenant` through the handlers' own admin gate. */
  def asAdmin(apiKey: Option[String], tenant: String): Boolean =
    BranchHandlers.adminOf(scopeOf(apiKey), tenantId(tenant))

  /** How `caller` reaches `database` of `tenant`, or why they cannot. Blocks: a handshake decision
    * can be a round trip to the tenant's OPA.
    */
  def reach(
      apiKey: Option[String],
      caller: ExecCaller,
      tenant: String,
      database: String
  ): Either[String, Reach] =
    if asAdmin(apiKey, tenant) then
      Right(Reach(scopeOf, None, countsRows = true, underPolicy = false, ownAuthor = None))
    else
      val tid = tenantId(tenant)
      // The one spelling pool keys and `findTenantDb` hold.
      val db = database.toLowerCase(Locale.ROOT)
      connectable(caller, tid, db).map { eff =>
        val alias = TenantDb.catalogAlias(sup.effectiveMetastoreFor(tid, db), db)
        Reach(
          decided(tid),
          Some(BranchHandlers.seenBy(eff, alias)),
          // Fail closed: any row policy withholds counts on every table, rather than matching
          // each policy's table (wildcards, name folding) here a second time.
          countsRows = eff.rowPolicies.isEmpty,
          // The node's own condition for judging a time-travel read by the stability of the
          // table's name (ProtectedWriteGuard.check): any column or row policy of the principal.
          underPolicy = eff.columnPolicies.nonEmpty || eff.rowPolicies.nonEmpty,
          // What a commit of theirs is stamped with: the tenant's id and their user name.
          ownAuthor = Some(BranchMergeSql.author(tid, caller.identity)),
          ownName = Some(caller.identity)
        )
      }

  /** A member's `list_databases`: the databases of their tenant with a pool they may connect to,
    * each with those pools, in the token's axes. Decided lazily and in order, so the first decision
    * that cannot be made answers for the whole listing: an outage never reads as a shorter list.
    */
  def memberDatabases(caller: ExecCaller, tenant: String): Either[String, Json] =
    val tid     = tenantId(tenant)
    val decided = sup
      .list()
      .map(_.key)
      .filter(k =>
        k.tenant == tid && caller.restriction.allowsDatabase(k.tenantDb) &&
          caller.restriction.allowsPool(k.pool)
      )
      .sortBy(k => (k.tenantDb, k.pool))
      .to(LazyList)
      .map(k => k -> sup.authorizeHandshakeDetailed(caller.authzRequest(k)))
    decided.collectFirst { case (_, Left(HandshakeDenial.Unavailable(msg))) => msg } match
      case Some(msg) => Left(unavailable(msg))
      case None      =>
        val pools = decided.toList.collect { case (k, Right(_)) => k }.groupBy(_.tenantDb)
        val dbs   = pools.toList.sortBy(_._1).map { (db, keys) =>
          Json.obj(
            "name"  -> Json.fromString(db),
            "kind"  -> Json.fromString(sup.findTenantDb(tid, db).fold("")(_.kind.wireValue)),
            "pools" -> Json.arr(keys.map(_.pool).sorted.map(Json.fromString)*)
          )
        }
        Right(Json.obj("tenantDbs" -> Json.arr(dbs*)))

  /** The effective set the handshake admits `caller` with on a pool of `db`, narrowed by the token.
    * A database with no such pool, or none at all, reads the same.
    */
  private def connectable(
      caller: ExecCaller,
      tid: String,
      db: String
  ): Either[String, EffectiveSet] =
    sup
      .list()
      .map(_.key)
      .filter(k => k.tenant == tid && k.tenantDb == db && caller.restriction.allowsPool(k.pool))
      .sortBy(_.pool)
      .to(LazyList)
      .map(k => sup.authorizeHandshakeDetailed(caller.authzRequest(k)))
      .collectFirst {
        case Right(a) => Right(Attenuation.attenuatedBy(a.effectiveSet, caller.restriction))
        case Left(HandshakeDenial.Unavailable(msg)) => Left(unavailable(msg))
      }
      .getOrElse(Left(s"no_pool_access: you may connect to no pool of database '$db'"))

object McpCatalogReach:

  /** The row count a reply carries in place of one withheld: the catalog readers' own "unknown". */
  val Withheld: Long = -1L

  /** The file count a reply carries in place of one withheld. */
  val WithheldFiles: Int = -1

  /** What the catalog handlers are handed and what a reply may name. `sees` None: an admin, who
    * sees every table. `countsRows` false: the reply carries [[Withheld]] for every row count and
    * [[WithheldFiles]] for every file count. `ownAuthor`: the author stamp of a member's own
    * commits, the only ones whose author and message they read while `underPolicy`. `ownName`: the
    * member's user name, the only `createdBy` a tag they get may carry while `underPolicy`.
    */
  final case class Reach(
      scopeOf: SessionScope.Resolver,
      sees: Option[(String, String) => Boolean],
      countsRows: Boolean,
      underPolicy: Boolean,
      ownAuthor: Option[String],
      ownName: Option[String] = None
  ):
    def visible(schema: String, table: String): Boolean = sees.forall(_(schema, table))

    def isMember: Boolean = sees.isDefined

    private def entry(t: CatalogTableEntry): CatalogTableEntry =
      if countsRows then t.copy(folder = None)
      else t.copy(folder = None, rowCount = Withheld, dataFileCount = WithheldFiles)

    def tables(ts: List[CatalogTableEntry]): List[CatalogTableEntry] =
      if !isMember then ts
      else ts.filter(t => visible(t.schema, t.name)).map(entry)

    def detail(d: CatalogTableDetailResponse): CatalogTableDetailResponse =
      if !isMember then d else d.copy(table = entry(d.table), dataFiles = Nil)

    /** Whether the reply may carry the author and the message of a commit stamped `author`. Under a
      * policy only an exact match with the member's own stamp does: no author, or any other
      * spelling, reads as another's (fail closed).
      */
    private def attributed(author: Option[String]): Boolean =
      !underPolicy || author.exists(ownAuthor.contains)

    private def commit(c: CatalogHistoryCommit): CatalogHistoryCommit =
      val named =
        if attributed(c.author) then c else c.copy(author = None, commitMessage = None)
      if countsRows then named
      else
        named.copy(
          rowsAdded = Withheld,
          rowsRemoved = Withheld,
          filesAdded = WithheldFiles,
          filesRemoved = WithheldFiles
        )

    def history(h: CatalogHistoryResponse): CatalogHistoryResponse =
      h.copy(commits = h.commits.map(commit))

    /** A member's snapshots (the reader names each table as it is today, and leaves out a dropped
      * one, or under a column or row policy one whose name history is not stable): those that
      * touched a table they can see, naming only those tables and no raw change text (it lists the
      * whole database's activity). The counts and the commit message are the whole snapshot's, so
      * they are withheld when it also touched a table the member cannot see or when some entry of
      * its changes named no table the reader resolved (fail closed: that entry may be a hidden
      * table's); the counts also for a member who does not count rows. Under a column or a row
      * policy, the author and the message of a commit that is not the member's own are withheld
      * too; their own keeps its author, and its message unless withheld as above.
      */
    def snapshots(ss: List[MemberSnapshot]): List[CatalogSnapshotEntry] =
      if !isMember then ss.map(_.entry)
      else
        ss.flatMap { case MemberSnapshot(s, accounted) =>
          val seen = s.affectedTables.filter(t => visible(t.schema, t.name))
          if seen.isEmpty then None
          else
            val clean = accounted && seen.size == s.affectedTables.size
            val mine  = attributed(s.author)
            val named = s.copy(
              changes = "",
              affectedTables = seen,
              author = if mine then s.author else None,
              commitMessage = if clean && mine then s.commitMessage else None
            )
            Some(
              if clean && countsRows then named
              else
                named.copy(
                  rowsAdded = Withheld,
                  filesAdded = WithheldFiles,
                  filesRemoved = WithheldFiles
                )
            )
        }

    /** The tags a member sees: those on a snapshot visible to them (`visibleSnapshots`: the ids
      * [[snapshots]] kept out of the snapshots the tags name, wherever those sit in the history).
      * Under a column or a row policy, a tag whose `createdBy` is set and is not exactly the
      * member's user name is left out too: only a branch merge sets it, and the tag's name
      * (`merge-<branch>-<id>`) and creator would give back the message and author withheld.
      */
    def tags(ts: List[CatalogTagEntry], visibleSnapshots: Set[Long]): List[CatalogTagEntry] =
      if !isMember then ts
      else
        ts.filter(t =>
          visibleSnapshots.contains(t.snapshotId) &&
            (!underPolicy || t.createdBy.forall(ownName.contains))
        )

    /** The handlers' own answer for a table that does not exist, so a hidden one reads the same. */
    def notFound(schema: String, table: String): String =
      s"not_found: table $schema.$table not found"

  /** The scope the catalog handlers are handed for a member: this tenant, admitted. [[reach]] has
    * decided who may come this far, and it filters what the reply names.
    */
  private def decided(tid: String): SessionScope.Resolver =
    _ => SessionScope(superuser = false, manageableTenants = Set(tid))

  private def unavailable(msg: String): String =
    McpToolArgs.serverFailure(s"authz_unavailable: authorization service unavailable: $msg")
