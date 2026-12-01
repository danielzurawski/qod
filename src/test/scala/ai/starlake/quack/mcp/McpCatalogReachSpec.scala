package ai.starlake.quack.mcp

import ai.starlake.quack.edge.adapter.NodeLoadTracker
import ai.starlake.quack.model.Tenant
import ai.starlake.quack.ondemand.PoolSupervisor
import ai.starlake.quack.ondemand.api.{
  CatalogHistoryCommit,
  CatalogHistoryResponse,
  CatalogHistoryTableRef,
  CatalogSnapshotEntry,
  CatalogTableRef,
  ExecCaller
}
import ai.starlake.quack.ondemand.auth.{SessionScope, TokenRestriction}
import ai.starlake.quack.ondemand.catalog.DuckLakeCatalogReader.MemberSnapshot
import ai.starlake.quack.ondemand.catalog.HistoryOperation
import ai.starlake.quack.ondemand.runtime.testkit.StubQuackBackend
import ai.starlake.quack.ondemand.state.{PoolPermission, RbacRole, RoleRowPolicy}
import ai.starlake.quack.security.SecurityFixtures
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

/** #314: which author stamp a member under a policy counts as their own, for a tenant whose id
  * differs from its display name. In memory, no Postgres.
  */
class McpCatalogReachSpec extends AnyFlatSpec with Matchers:

  private val displayName = "Acme Corp"

  private def commit(id: Long, author: String) =
    CatalogHistoryCommit(
      snapshotId = id,
      committedAt = "2026-11-23T00:00:00Z",
      operation = HistoryOperation.Insert,
      author = Some(author),
      commitMessage = Some(s"commit $id"),
      schemaChanged = false,
      schemaVersion = 1L,
      rowsAdded = 1L,
      rowsRemoved = 0L,
      filesAdded = 1,
      filesRemoved = 0
    )

  "a member's own commit" should "be the one stamped with the tenant's id, not its display name" in {
    val fix = SecurityFixtures.freshStore()
    fix.store.upsertTenant(
      Tenant(id = SecurityFixtures.TenantId, displayName = displayName, authProvider = "db")
    )
    fix.store.upsertRole(RbacRole("r-filtered", SecurityFixtures.TenantId, "filtered", None))
    fix.store.insertRowPolicy(
      RoleRowPolicy("rrp-orders", "r-filtered", "*", "sales", "orders", "id > 5")
    )
    fix.store.addUserRole(fix.bobUserId, "r-filtered")
    fix.store.insertPoolPermission(
      PoolPermission(
        id = "pp-bob-sales",
        tenantId = SecurityFixtures.TenantId,
        poolId = Some(SecurityFixtures.PoolId),
        userId = Some(fix.bobUserId)
      )
    )
    val sup = new PoolSupervisor(StubQuackBackend.noop(), new NodeLoadTracker, fix.store)
    sup.restore()
    // The case under test: the two differ.
    sup.getTenantById(SecurityFixtures.TenantId).map(_.displayName) shouldBe Some(displayName)

    val member: SessionScope.Resolver =
      _ => SessionScope(superuser = false, manageableTenants = Set.empty)
    val caller = ExecCaller(
      "mcp-test",
      SecurityFixtures.BobUsername,
      TokenRestriction.Unrestricted,
      superuserAdmissible = false
    )
    val reach = new McpCatalogReach(sup, member)
      .reach(Some("key"), caller, SecurityFixtures.TenantId, SecurityFixtures.TenantDbName)
      .fold(fail(_), identity)

    val shown = reach.history(
      CatalogHistoryResponse(
        CatalogHistoryTableRef("sales", "orders", 1L),
        List(
          commit(2L, s"tenant:${SecurityFixtures.TenantId}/user:bob"),
          commit(1L, s"tenant:$displayName/user:bob")
        ),
        hasMore = false
      )
    )
    shown.commits.map(c => c.author -> c.commitMessage) shouldBe List(
      Some(s"tenant:${SecurityFixtures.TenantId}/user:bob") -> Some("commit 2"),
      (None, None)
    )
  }

  // ------------------------------------------------------------------
  // Reach.history and Reach.snapshots, built directly
  // ------------------------------------------------------------------

  private val own   = "tenant:acme/user:bob"
  private val other = "tenant:acme/user:carol"

  private val anyScope: SessionScope.Resolver =
    _ => SessionScope(superuser = false, manageableTenants = Set.empty)

  /** A member who sees `sales.orders` only. */
  private def memberReach(underPolicy: Boolean, countsRows: Boolean) =
    McpCatalogReach.Reach(
      anyScope,
      Some((schema, table) => schema == "sales" && table == "orders"),
      countsRows = countsRows,
      underPolicy = underPolicy,
      ownAuthor = Some(own)
    )

  private val rowPolicy    = memberReach(underPolicy = true, countsRows = false)
  private val columnPolicy = memberReach(underPolicy = true, countsRows = true)
  private val noPolicy     = memberReach(underPolicy = false, countsRows = true)

  private def authored(id: Long, author: Option[String]) =
    commit(id, "unused").copy(author = author, commitMessage = Some(s"message $id"))

  private def historyOf(reach: McpCatalogReach.Reach, cs: CatalogHistoryCommit*) =
    reach
      .history(
        CatalogHistoryResponse(CatalogHistoryTableRef("sales", "orders", 1L), cs.toList, false)
      )
      .commits

  private def snapshot(
      id: Long,
      author: Option[String],
      tables: List[(String, String)] = List("sales" -> "orders")
  ) =
    CatalogSnapshotEntry(
      snapshotId = id,
      committedAt = "2026-11-23T00:00:00Z",
      schemaVersion = 1L,
      changes = "inserted_into_table:1",
      rowsAdded = 15L,
      filesAdded = 2,
      filesRemoved = 1,
      affectedTables = tables.map(CatalogTableRef(_, _)),
      author = author,
      commitMessage = Some(s"message $id")
    )

  private def snapshotsOf(reach: McpCatalogReach.Reach, ss: MemberSnapshot*) =
    reach.snapshots(ss.toList).map(s => s.snapshotId -> s).toMap

  private def named(author: Option[String], message: Option[String]) = (author, message)

  "Reach.history under a row policy" should "keep the author and the message of the member's own commit" in {
    val c = historyOf(rowPolicy, authored(1L, Some(own))).head
    named(c.author, c.commitMessage) shouldBe named(Some(own), Some("message 1"))
  }

  it should "null the author and the message of another user's commit, keeping its id, date and operation" in {
    val c = historyOf(rowPolicy, authored(2L, Some(other))).head
    named(c.author, c.commitMessage) shouldBe named(None, None)
    c.snapshotId shouldBe 2L
    c.committedAt shouldBe "2026-11-23T00:00:00Z"
    c.operation shouldBe HistoryOperation.Insert
  }

  it should "null the author and the message of a commit with no author" in {
    val c = historyOf(rowPolicy, authored(3L, None)).head
    named(c.author, c.commitMessage) shouldBe named(None, None)
  }

  it should "withhold the counts of the member's own commit too" in {
    val c = historyOf(rowPolicy, authored(1L, Some(own))).head
    List(c.rowsAdded, c.rowsRemoved) shouldBe List(
      McpCatalogReach.Withheld,
      McpCatalogReach.Withheld
    )
    List(c.filesAdded, c.filesRemoved) shouldBe
      List(McpCatalogReach.WithheldFiles, McpCatalogReach.WithheldFiles)
  }

  "Reach.history under a column policy" should "null another user's author and message, keep the member's own, and keep the counts" in {
    val shown  = historyOf(columnPolicy, authored(1L, Some(own)), authored(2L, Some(other)))
    val mine   = shown.head
    val theirs = shown(1)
    named(mine.author, mine.commitMessage) shouldBe named(Some(own), Some("message 1"))
    named(theirs.author, theirs.commitMessage) shouldBe named(None, None)
    theirs.rowsAdded shouldBe 1L
    theirs.filesAdded shouldBe 1
  }

  "Reach.history for a member holding no policy" should "keep every author and message" in {
    historyOf(noPolicy, authored(2L, Some(other)), authored(3L, None))
      .map(c => named(c.author, c.commitMessage)) shouldBe
      List(named(Some(other), Some("message 2")), named(None, Some("message 3")))
  }

  "Reach.snapshots under a row policy" should "keep the author and the message of the member's own clean commit" in {
    val s = snapshotsOf(rowPolicy, MemberSnapshot(snapshot(1L, Some(own)), accounted = true))(1L)
    named(s.author, s.commitMessage) shouldBe named(Some(own), Some("message 1"))
  }

  it should "null the author and the message of another user's commit, keeping the snapshot" in {
    val s =
      snapshotsOf(rowPolicy, MemberSnapshot(snapshot(2L, Some(other)), accounted = true))(2L)
    named(s.author, s.commitMessage) shouldBe named(None, None)
    s.committedAt shouldBe "2026-11-23T00:00:00Z"
    s.affectedTables shouldBe List(CatalogTableRef("sales", "orders"))
  }

  it should "null the author and the message of a commit with no author" in {
    val s = snapshotsOf(rowPolicy, MemberSnapshot(snapshot(3L, None), accounted = true))(3L)
    named(s.author, s.commitMessage) shouldBe named(None, None)
  }

  it should "keep the author but null the message of the member's own commit with an unattributed change" in {
    val s =
      snapshotsOf(rowPolicy, MemberSnapshot(snapshot(4L, Some(own)), accounted = false))(4L)
    named(s.author, s.commitMessage) shouldBe named(Some(own), None)
  }

  it should "keep the author but null the message of the member's own commit that also touched a hidden table" in {
    val shared = snapshot(5L, Some(own), List("sales" -> "orders", "sales" -> "secret"))
    val s      = snapshotsOf(rowPolicy, MemberSnapshot(shared, accounted = true))(5L)
    named(s.author, s.commitMessage) shouldBe named(Some(own), None)
    s.affectedTables shouldBe List(CatalogTableRef("sales", "orders"))
  }

  "Reach.snapshots under a column policy" should "null another user's author and message, keep the member's own, and keep the counts" in {
    val shown = snapshotsOf(
      columnPolicy,
      MemberSnapshot(snapshot(1L, Some(own)), accounted = true),
      MemberSnapshot(snapshot(2L, Some(other)), accounted = true)
    )
    named(shown(1L).author, shown(1L).commitMessage) shouldBe named(Some(own), Some("message 1"))
    named(shown(2L).author, shown(2L).commitMessage) shouldBe named(None, None)
    List(shown(2L).rowsAdded, shown(2L).filesAdded.toLong, shown(2L).filesRemoved.toLong) shouldBe
      List(15L, 2L, 1L)
  }

  "Reach.snapshots for a member holding no policy" should "keep another user's author and message, and an authorless commit's message" in {
    val shown = snapshotsOf(
      noPolicy,
      MemberSnapshot(snapshot(2L, Some(other)), accounted = true),
      MemberSnapshot(snapshot(3L, None), accounted = true)
    )
    named(shown(2L).author, shown(2L).commitMessage) shouldBe named(Some(other), Some("message 2"))
    named(shown(3L).author, shown(3L).commitMessage) shouldBe named(None, Some("message 3"))
  }
