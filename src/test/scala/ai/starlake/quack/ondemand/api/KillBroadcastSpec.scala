package ai.starlake.quack.ondemand.api

import ai.starlake.quack.edge.{ActiveStatementRegistry, ConnectionContext, StatementHistoryStore}
import ai.starlake.quack.ondemand.state.InMemoryControlPlaneStore
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

class KillBroadcastSpec extends AnyFlatSpec with Matchers:

  private def freshHandlers(registry: ActiveStatementRegistry, history: StatementHistoryStore) =
    new ActiveStatementHandlers(
      registry,
      history,
      new InMemoryControlPlaneStore(),
      haEnabled = false
    )

  "onKillBroadcast" should "kill an owned statement within the tenant scope and record killed" in:
    val registry = new ActiveStatementRegistry()
    val history  = new StatementHistoryStore()
    val h        = freshHandlers(registry, history)
    val id       = registry.register("alice", "acme", "bi", "n1", "SELECT 1")
    h.onKillBroadcast(KillBroadcast.encode(id, Some(List("acme"))))
    registry.list() shouldBe Nil
    history.snapshot(10).map(_.status) shouldBe List("killed")

  it should "ignore a broadcast whose tenant scope does not cover the statement" in:
    val registry = new ActiveStatementRegistry()
    val h        = freshHandlers(registry, new StatementHistoryStore())
    val id       = registry.register("bob", "globex", "bi", "n1", "SELECT 1")
    h.onKillBroadcast(KillBroadcast.encode(id, Some(List("acme"))))
    registry.list().map(_.id) shouldBe List(id)

  it should "ignore malformed payloads and unknown ids" in:
    val registry = new ActiveStatementRegistry()
    val h        = freshHandlers(registry, new StatementHistoryStore())
    h.onKillBroadcast("not json")
    h.onKillBroadcast(KillBroadcast.encode("unknown-id", None))
    registry.list() shouldBe Nil

  "killByPats" should "kill matching statements, record killed, and count them" in:
    val registry = new ActiveStatementRegistry()
    val history  = new StatementHistoryStore()
    val h        = freshHandlers(registry, history)
    registry.register("agent", "acme", "bi", "n1", "SELECT 1", patId = Some("pat-a"))
    registry.register("agent", "acme", "bi", "n1", "SELECT 2", patId = Some("pat-b"))
    val idSession = registry.register("alice", "acme", "bi", "n1", "SELECT 3")
    h.killByPats(Set("pat-a", "pat-b")) shouldBe 2
    registry.list().map(_.id) shouldBe List(idSession)
    history.snapshot(10).map(_.status) shouldBe List("killed", "killed")

  it should "kill both statements sharing one patId and record both" in:
    val registry = new ActiveStatementRegistry()
    val history  = new StatementHistoryStore()
    val h        = freshHandlers(registry, history)
    registry.register("agent", "acme", "bi", "n1", "SELECT 1", patId = Some("pat-shared"))
    registry.register("agent", "acme", "bi", "n1", "SELECT 2", patId = Some("pat-shared"))
    val idSession = registry.register("alice", "acme", "bi", "n1", "SELECT 3")
    h.killByPats(Set("pat-shared")) shouldBe 2
    registry.list().map(_.id) shouldBe List(idSession)
    history.snapshot(10).map(_.status) shouldBe List("killed", "killed")

  "onPatKillBroadcast" should "kill by pat set from the wire payload" in:
    val registry = new ActiveStatementRegistry()
    val history  = new StatementHistoryStore()
    val h        = freshHandlers(registry, history)
    registry.register("agent", "acme", "bi", "n1", "SELECT 1", patId = Some("pat-a"))
    h.onPatKillBroadcast(PatKillBroadcast.encode(Set("pat-a")))
    registry.list() shouldBe Nil
    history.snapshot(10).map(_.status) shouldBe List("killed")

  // Revocation ends the token's FlightSQL sessions too, on the replica that revoked (killByPats)
  // and on every other (the qod_pat_kill payload): each is bound with the token id it opened with.
  "killByPats and onPatKillBroadcast" should "drop the FlightSQL sessions of the named tokens only" in:
    val poolKey = ai.starlake.quack.model.PoolKey("acme", "acme_db", "bi")
    val peers   = List("kb-direct", "kb-wire", "kb-other", "kb-password")
    try
      ConnectionContext.bind("kb-direct", poolKey, "c1", "agent", None, patId = Some("pat-direct"))
      ConnectionContext.bind("kb-wire", poolKey, "c2", "agent", None, patId = Some("pat-wire"))
      ConnectionContext.bind("kb-other", poolKey, "c3", "agent", None, patId = Some("pat-other"))
      ConnectionContext.bind("kb-password", poolKey, "c4", "alice", None)
      val h = freshHandlers(new ActiveStatementRegistry(), new StatementHistoryStore())
      h.killByPats(Set("pat-direct"))
      ConnectionContext.entry("kb-direct") shouldBe None
      ConnectionContext.entry("kb-wire").isDefined shouldBe true
      h.onPatKillBroadcast(PatKillBroadcast.encode(Set("pat-wire")))
      ConnectionContext.entry("kb-wire") shouldBe None
      ConnectionContext.entry("kb-other").map(_.patId) shouldBe Some(Some("pat-other"))
      ConnectionContext.entry("kb-password").map(_.user) shouldBe Some("alice")
    finally peers.foreach(ConnectionContext.unbind)

  "PatKillBroadcast.encodeBatches" should "split large pat sets into decodable NOTIFY-sized payloads" in:
    val ids      = (1 to 101).map(i => f"pat-$i%032d").toSet
    val payloads = PatKillBroadcast.encodeBatches(ids)
    payloads should have size 2
    payloads.foreach(p => p.getBytes("UTF-8").length should be < 8000)
    val decoded = payloads.flatMap { p =>
      io.circe.parser.decode[PatKillBroadcast](p).toOption.map(_.patIds).getOrElse(Nil)
    }
    decoded.toSet shouldBe ids

  it should "keep exactly 100 ids in a single payload and send nothing for an empty set" in:
    val ids = (1 to 100).map(i => f"pat-$i%032d").toSet
    PatKillBroadcast.encodeBatches(ids) should have size 1
    PatKillBroadcast.encodeBatches(Set.empty) shouldBe Nil

  it should "ignore malformed payloads and unknown pat ids" in:
    val registry = new ActiveStatementRegistry()
    val h        = freshHandlers(registry, new StatementHistoryStore())
    val id       = registry.register("agent", "acme", "bi", "n1", "SELECT 1", patId = Some("pat-a"))
    h.onPatKillBroadcast("not json")
    h.onPatKillBroadcast(PatKillBroadcast.encode(Set("pat-unknown")))
    registry.list().map(_.id) shouldBe List(id)
