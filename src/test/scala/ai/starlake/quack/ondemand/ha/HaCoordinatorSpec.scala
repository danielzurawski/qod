package ai.starlake.quack.ondemand.ha

import ai.starlake.quack.boot.{LeaderDuties, LeaderDutiesRunner, LeaderDuty, LeaderWake}
import ai.starlake.quack.edge.auth.AuthenticatedProfile
import ai.starlake.quack.edge.{ActiveStatementRegistry, StatementHistoryStore}
import ai.starlake.quack.ondemand.api.{
  ActiveStatementHandlers,
  KillBroadcast,
  PatKillBroadcast,
  RevocationBroadcast,
  SessionTokenStore
}
import ai.starlake.quack.ondemand.auth.SessionScope
import ai.starlake.quack.ondemand.state.InMemoryControlPlaneStore
import ai.starlake.quack.ondemand.state.testkit.{StallProxy, TestPostgres}
import cats.effect.IO
import cats.effect.unsafe.implicits.global
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.util.concurrent.atomic.AtomicInteger
import scala.concurrent.duration.*

class HaCoordinatorSpec extends AnyFlatSpec with Matchers:

  import HaCoordinator.Handler
  import TestPostgres.{pgHost, pgPass, pgPort, pgUser}
  private val url = s"jdbc:postgresql://$pgHost:$pgPort/postgres"

  private def coordinator(
      handlers: Map[String, HaCoordinator.Handler] = Map.empty,
      onAcquired: () => Unit = () => ()
  ) =
    new HaCoordinator(url, pgUser, pgPass, LockSession(1), handlers, onAcquired)

  private def requirePg(): Unit =
    if !TestPostgres.reachable then
      cancel(s"local Postgres not reachable at $pgHost:$pgPort (SL_TEST_PG_* envs); skipping")

  "HaCoordinator" should "elect exactly one leader among two contenders" in {
    requirePg()
    val a = coordinator(); val b = coordinator()
    try
      a.tickNow(); b.tickNow()
      List(a.isLeader, b.isLeader).count(identity) shouldBe 1
    finally { a.close(); b.close() }
  }

  private def release(protocol: Int, onAcquired: () => Unit = () => ()) =
    new HaCoordinator(url, pgUser, pgPass, LockSession(1), Map.empty, onAcquired, protocol)

  it should "give each node protocol a node leader while one replica holds the manager lock" in {
    requirePg()
    val old1 = release(9001); val old2 = release(9001)
    val new1 = release(9002); val new2 = release(9002)
    val all  = List(old1, old2, new1, new2)
    try
      all.foreach(_.tickNow())
      all.map(_.isLeader) shouldBe List(true, false, false, false)
      all.map(_.leadsNodes) shouldBe List(true, false, true, false)
      new1.nodeLeaderTerm shouldBe Some(1L)
      new1.leaderTerm shouldBe None
    finally all.foreach(_.close())
  }

  it should "call its listener once on a tick that wins both locks, and again on a later win" in {
    requirePg()
    val won     = new AtomicInteger
    val holder  = release(9003)
    val replica = release(9004, () => won.incrementAndGet(): Unit)
    try
      holder.tickNow()
      replica.tickNow() // the node lock of its protocol only
      replica.isLeader shouldBe false
      replica.leadsNodes shouldBe true
      won.get shouldBe 1
      holder.close()
      eventuallyLeader(replica)
      won.get shouldBe 2
      replica.nodeLeaderTerm shouldBe Some(1L)
      replica.tickNow()
      won.get shouldBe 2
    finally { holder.close(); replica.close() }
    val both  = new AtomicInteger
    val alone = release(9005, () => both.incrementAndGet(): Unit)
    try
      alone.tickNow()
      (alone.isLeader, alone.leadsNodes, both.get) shouldBe (true, true, 1)
    finally alone.close()
  }

  it should "lose both leaderships when it demotes or closes" in {
    requirePg()
    val proxy = new StallProxy(pgHost, pgPort)
    val c     = new HaCoordinator(
      proxy.url("postgres"),
      pgUser,
      pgPass,
      LockSession(1),
      Map.empty,
      () => (),
      9006
    )
    try
      c.tickNow()
      (c.isLeader, c.leadsNodes) shouldBe (true, true)
      proxy.stall()
      within(10.seconds, "the tick on a control plane that stopped answering")(c.tickNow())
      (c.isLeader, c.leadsNodes, c.nodeLeaderTerm) shouldBe (false, false, None)
    finally
      c.close()
      proxy.close()
    val closing = release(9007)
    closing.tickNow()
    closing.leadsNodes shouldBe true
    closing.close()
    closing.leadsNodes shouldBe false
  }

  it should "fail over when the leader closes its connection" in {
    requirePg()
    val a = coordinator(); val b = coordinator()
    try
      a.tickNow(); b.tickNow()
      val (leader, follower) = if a.isLeader then (a, b) else (b, a)
      leader.close()
      // pg frees a session advisory lock as soon as the holding session ends
      eventuallyLeader(follower)
    finally { a.close(); b.close() }
  }

  private def eventuallyLeader(c: HaCoordinator): Unit =
    LeaderTakeover.leads(c) shouldBe true

  /** Sends each (channel, payload) in order, each in its own transaction. */
  private def send(notes: (String, String)*): Unit =
    val sender = java.sql.DriverManager.getConnection(url, pgUser, pgPass)
    try
      val st = sender.prepareStatement("SELECT pg_notify(?, ?)")
      notes.foreach { (channel, payload) =>
        st.setString(1, channel)
        st.setString(2, payload)
        st.execute()
      }
    finally sender.close()

  it should "give a Latest handler only the last payload of a tick" in {
    requirePg()
    val seen = scala.collection.mutable.ListBuffer.empty[String]
    val c    = coordinator(Map("qod_test_chan" -> Handler.Latest(p => seen += p)))
    try
      c.tickNow() // connects + LISTENs
      send("qod_test_chan" -> "p1", "qod_test_chan" -> "p2")
      c.tickNow()
      seen.toList shouldBe List("p2")
    finally c.close()
  }

  it should "give an Every handler all the payloads of a tick in order (#493)" in {
    requirePg()
    val every  = scala.collection.mutable.ListBuffer.empty[String]
    val latest = scala.collection.mutable.ListBuffer.empty[String]
    val c      = coordinator(
      Map(
        "qod_test_every"  -> Handler.Every(p => every += p),
        "qod_test_latest" -> Handler.Latest(p => latest += p)
      )
    )
    try
      c.tickNow()
      send(
        "qod_test_every"  -> "p1",
        "qod_test_latest" -> "l1",
        "qod_test_every"  -> "p2",
        "qod_test_latest" -> "l2",
        "qod_test_every"  -> "p3"
      )
      c.tickNow()
      every.toList shouldBe List("p1", "p2", "p3")
      latest.toList shouldBe List("l2")
      c.tickNow()
      every should have size 3
    finally c.close()
  }

  it should "still dispatch the payloads after one its handler fails on (#493)" in {
    requirePg()
    val seen = scala.collection.mutable.ListBuffer.empty[String]
    val c    = coordinator(Map("qod_test_fail" -> Handler.Every { p =>
      if p == "bad" then sys.error("a payload this handler cannot read")
      seen += p
    }))
    try
      c.tickNow()
      send("qod_test_fail" -> "p1", "qod_test_fail" -> "bad", "qod_test_fail" -> "p2")
      c.tickNow()
      seen.toList shouldBe List("p1", "p2")
      c.connection should not be empty
    finally c.close()
  }

  it should "kill on this replica all that another one revoked or killed in one tick (#493)" in {
    requirePg()
    val registry = new ActiveStatementRegistry()
    val kills    = new ActiveStatementHandlers(
      registry,
      new StatementHistoryStore(),
      ai.starlake.quack.ondemand.telemetry.EventJournal.noop,
      new InMemoryControlPlaneStore(),
      haEnabled = true
    )
    val c = coordinator(
      Map(
        KillBroadcast.Channel    -> Handler.Every(kills.onKillBroadcast),
        PatKillBroadcast.Channel -> Handler.Every(kills.onPatKillBroadcast)
      )
    )
    def run(patId: Option[String]): String =
      registry.register("alice", "acme", "bi", "n1", "SELECT 1", patId = patId)
    try
      c.tickNow()
      // One more than a payload holds, so the revocation goes out as two.
      val tokens  = (1 to 101).map(i => f"pat-$i%032x").toSet
      val batches = PatKillBroadcast.encodeBatches(tokens)
      batches should have size 2
      tokens.foreach(t => run(Some(t)))
      val killed = List(run(None), run(None))
      val kept   = run(None)
      send(
        batches.map(PatKillBroadcast.Channel -> _) ++
          killed.map(id => KillBroadcast.Channel -> KillBroadcast.encode(id, None))*
      )
      c.tickNow()
      registry.list().map(_.id) shouldBe List(kept)
    finally c.close()
  }

  it should "end on this replica every session another one logged out in one tick (#493)" in {
    requirePg()
    // Two replicas sharing the session secret, wired as Main wires them.
    val secret = SessionTokenStore.randomSecret()
    val peer   = new SessionTokenStore(
      secret,
      onRevoke =
        (jti, exp) => send(RevocationBroadcast.Channel -> RevocationBroadcast.encode(jti, exp))
    )
    val here = new SessionTokenStore(secret)
    // A flag, as the coordinator only logs what a handler throws.
    var unreadable = false
    val c          = coordinator(
      Map(
        RevocationBroadcast.Channel -> Handler.Every(
          here.onRevocationBroadcast(_, () => unreadable = true)
        )
      )
    )
    def login(user: String): String =
      peer.mintWithScope(
        AuthenticatedProfile(user, "admin", Set.empty, Map.empty, "db", Some("acme")),
        SessionScope(superuser = false, Set("acme")),
        SessionTokenStore.SessionBinding(user, "0123456789abcdef")
      )
    def live(tokens: List[String]): List[Boolean] = tokens.map(here.get(_).isDefined)
    try
      c.tickNow()
      val loggedOut = List(login("alice"), login("bob"))
      val kept      = login("carol")
      live(loggedOut :+ kept) shouldBe List(true, true, true)
      loggedOut.foreach(peer.revoke)
      c.tickNow()
      live(loggedOut :+ kept) shouldBe List(false, false, true)
      unreadable shouldBe false
    finally c.close()
  }

  it should "not wait on its tick for the statements it stops (#493)" in {
    requirePg()
    val registry = new ActiveStatementRegistry()
    val kills    = new ActiveStatementHandlers(
      registry,
      new StatementHistoryStore(),
      ai.starlake.quack.ondemand.telemetry.EventJournal.noop,
      new InMemoryControlPlaneStore(),
      haEnabled = true
    )
    val c = coordinator(
      Map(
        KillBroadcast.Channel    -> Handler.Every(kills.onKillBroadcast),
        PatKillBroadcast.Channel -> Handler.Every(kills.onPatKillBroadcast)
      )
    )
    val started = new java.util.concurrent.CountDownLatch(4)
    val release = new java.util.concurrent.CountDownLatch(1)
    // A stop whose node does not answer.
    def run(patId: Option[String]): String =
      val id = registry.register("alice", "acme", "bi", "n1", "SELECT 1", patId = patId)
      registry.attachCancel(
        id,
        () =>
          started.countDown()
          release.await(5, java.util.concurrent.TimeUnit.SECONDS)
          ()
      )
      id
    try
      c.tickNow()
      val killed = List(run(None), run(None))
      val token  = s"pat-${"0" * 32}"
      List(1, 2).foreach(_ => run(Some(token)))
      send(
        killed.map(id => KillBroadcast.Channel -> KillBroadcast.encode(id, None)) :+
          (PatKillBroadcast.Channel -> PatKillBroadcast.encode(Set(token)))*
      )
      val before = System.nanoTime()
      c.tickNow()
      (System.nanoTime() - before).nanos should be < 4.seconds
      registry.list() shouldBe empty
      started.await(5, java.util.concurrent.TimeUnit.SECONDS) shouldBe true
    finally
      release.countDown()
      c.close()
  }

  it should "demote and recover after its connection is killed server-side" in {
    requirePg()
    val c = coordinator()
    try
      c.tickNow()
      c.isLeader shouldBe true
      // kill the coordinator's backend from a second connection; the
      // coordinator tags its connection with ApplicationName=qod-ha-coordinator
      val admin = java.sql.DriverManager.getConnection(url, pgUser, pgPass)
      try
        val st = admin.prepareStatement(
          "SELECT pg_terminate_backend(pid) FROM pg_stat_activity " +
            "WHERE pid <> pg_backend_pid() AND application_name = 'qod-ha-coordinator'"
        )
        st.executeQuery()
      finally admin.close()
      // next tick hits the dead socket: must demote, then re-acquire on the one after
      eventuallyLeader(c)
    finally c.close()
  }

  it should "hold no term while it follows and a new term each time it wins the lock" in {
    requirePg()
    val a = coordinator(); val b = coordinator()
    try
      a.tickNow(); b.tickNow()
      val (leader, follower) = if a.isLeader then (a, b) else (b, a)
      follower.leaderTerm shouldBe None
      val first = leader.leaderTerm
      first should not be empty
      follower.close()
      // Only the session holding the leader lock: other suites may run coordinators on this server.
      val admin = java.sql.DriverManager.getConnection(url, pgUser, pgPass)
      try
        val st = admin.prepareStatement(
          "SELECT pg_terminate_backend(l.pid) FROM pg_locks l " +
            "WHERE l.locktype = 'advisory' AND l.granted AND l.objsubid = 1 AND l.database = " +
            "(SELECT oid FROM pg_database WHERE datname = current_database()) " +
            "AND l.objid = (hashtext('qod-manager-leader')::bigint & 4294967295)::oid"
        )
        st.executeQuery()
      finally admin.close()
      // the next tick hits the dead socket and demotes; a later one wins the lock again
      val deadline = System.nanoTime() + 10_000_000_000L
      while leader.leaderTerm.forall(first.contains) && System.nanoTime() < deadline do
        leader.tickNow(); Thread.sleep(100)
      withClue("a new leadership term within 10 s: ")(
        leader.leaderTerm.exists(t => first.exists(t > _)) shouldBe true
      )
    finally { a.close(); b.close() }
  }

  it should "call its leadership listener on the tick that wins the lock, and only then" in {
    requirePg()
    val wonA = new AtomicInteger
    val wonB = new AtomicInteger
    val a    = coordinator(onAcquired = () => wonA.incrementAndGet(): Unit)
    val b    = coordinator(onAcquired = () => wonB.incrementAndGet(): Unit)
    try
      a.tickNow(); b.tickNow()
      val (leader, wonL, wonF) = if a.isLeader then (a, wonA, wonB) else (b, wonB, wonA)
      (wonL.get, wonF.get) shouldBe (1, 0)
      leader.tickNow() // still the leader: no new term, no call
      (wonL.get, wonF.get) shouldBe (1, 0)
    finally { a.close(); b.close() }
  }

  it should "start a promoted replica's leader duties without waiting for the refresh period" in {
    requirePg()
    val holder = coordinator()
    val wake   = new LeaderWake
    val b      = coordinator(onAcquired = () => wake.signal())
    try
      holder.tickNow()
      holder.isLeader shouldBe true
      b.tickNow()
      b.isLeader shouldBe false
      val runner = LeaderDutiesRunner.highlyAvailable(() => b.leaderTerm, wake)
      val ran    = new AtomicInteger
      val ticks  = new AtomicInteger
      val duties = LeaderDuties(
        prerequisites = List(LeaderDuty.of("prerequisites", IO(ran.incrementAndGet()).void)),
        afterPrerequisites = Nil
      )
      runner
        // An hour between ticks: the duties can only run this test's way, through the wake.
        .refreshLoop(duties = duties, refresh = IO(ticks.incrementAndGet()).void, period = 1.hour)
        .background
        .use(_ =>
          IO.blocking {
            awaitUntil("the follower's first tick")(ticks.get >= 1)
            ran.get shouldBe 0
            holder.close() // the leader goes; Postgres frees its lock just after
            eventuallyLeader(b)
            awaitUntil("the promoted replica's duties")(ran.get == 1)
            // The gate opens just after the prerequisite that `ran` counts has returned.
            awaitUntil("the reconcile gate")(runner.reconcileMayRun)
          }
        )
        .unsafeRunSync()
    finally { holder.close(); b.close() }
  }

  private def awaitUntil(what: String)(cond: => Boolean): Unit =
    val deadline = System.nanoTime() + 10_000_000_000L
    while !cond && System.nanoTime() < deadline do Thread.sleep(5)
    withClue(s"waited 10 s for $what: ")(cond shouldBe true)

  it should "never resurrect after close()" in {
    requirePg()
    val a = coordinator()
    val b = coordinator()
    try
      a.tickNow()
      a.isLeader shouldBe true
      a.close()
      // close() must be terminal: a subsequent tick is a no-op
      a.tickNow()
      a.isLeader shouldBe false
      // the lock was released: a second coordinator must be able to acquire it
      eventuallyLeader(b)
      // another tick on a must not steal the lock back
      a.tickNow()
      b.isLeader shouldBe true
      a.isLeader shouldBe false
    finally b.close()
  }

  /** Runs `body` on a thread of its own and waits for it at most `bound`, so a regression that
    * hangs fails the case instead of the suite.
    */
  private def within[A](bound: FiniteDuration, what: String)(body: => A): A =
    val task   = new java.util.concurrent.FutureTask[A](() => body)
    val runner = new Thread(task, s"ha-coordinator-spec: $what")
    runner.setDaemon(true)
    runner.start()
    try task.get(bound.toMillis, java.util.concurrent.TimeUnit.MILLISECONDS)
    catch
      case _: java.util.concurrent.TimeoutException =>
        fail(s"$what was still running after $bound")

  it should "demote within its socket timeout when the control plane stops answering (#407)" in {
    requirePg()
    val proxy = new StallProxy(pgHost, pgPort)
    val c     =
      new HaCoordinator(proxy.url("postgres"), pgUser, pgPass, LockSession(1), Map.empty, () => ())
    try
      c.tickNow()
      c.isLeader shouldBe true
      // The tick's answer never comes back; with a 1 s tick the socket timeout is 3 s.
      proxy.stall()
      val started = System.nanoTime()
      within(10.seconds, "the tick on a control plane that stopped answering")(c.tickNow())
      c.isLeader shouldBe false
      c.leaderTerm shouldBe None
      (System.nanoTime() - started).nanos should be < 6.seconds
    finally
      c.close()
      proxy.close()
  }

  it should "have the server end its session a few ticks after it loses this replica (#407)" in {
    requirePg()
    val c = coordinator()
    try
      c.tickNow()
      c.isLeader shouldBe true
      val conn = c.connection.getOrElse(fail("no session after a tick"))
      LockSessionSpec.serverEnds(conn) shouldBe
        LockSessionSpec.expected(LockSession(1), LockSession.Holder.Coordinator)
      conn.getNetworkTimeout shouldBe 3000
    finally c.close()
  }

  it should "stop claiming the lead once its lease lapses, whatever its tick waits for (#407)" in {
    requirePg()
    val inHandler = new java.util.concurrent.CountDownLatch(1)
    val release   = new java.util.concurrent.CountDownLatch(1)
    val c         = coordinator(handlers = Map("qod_test_lease" -> Handler.Latest { _ =>
      inHandler.countDown()
      release.await(30, java.util.concurrent.TimeUnit.SECONDS)
      ()
    }))
    try
      c.tickNow()
      val term = c.leaderTerm
      term should not be empty
      val sender = java.sql.DriverManager.getConnection(url, pgUser, pgPass)
      try sender.createStatement().execute("NOTIFY qod_test_lease, 'x'")
      finally sender.close()
      // The tick blocks in the handler: nothing confirms the lock any more.
      val stuck = new Thread(() => c.tickNow(), "ha-coordinator-spec: a tick stuck in a handler")
      stuck.setDaemon(true)
      stuck.start()
      inHandler.await(10, java.util.concurrent.TimeUnit.SECONDS) shouldBe true
      // With a 1 s tick the lease is 6 s from the send of the last round trip that confirmed it,
      // two seconds before the server ends a session that sent nothing.
      awaitUntil("the lease to lapse")(!c.isLeader)
      c.leaderTerm shouldBe None
      release.countDown()
      stuck.join(10_000)
      stuck.isAlive shouldBe false
      // Within those two seconds the session still holds the lock: the next round trip confirms
      // it, in the same term.
      c.tickNow()
      c.leaderTerm shouldBe term
    finally
      release.countDown()
      c.close()
  }

  /** Ticks `standby` until it leads, at most `bound`, checking at every tick that the two never
    * claim the lead at once.
    */
  private def standbyTakesOver(
      leader: HaCoordinator,
      standby: HaCoordinator,
      bound: FiniteDuration
  ): Unit =
    val deadline = System.nanoTime() + bound.toNanos
    while !standby.isLeader && System.nanoTime() < deadline do
      standby.tickNow()
      withClue("both replicas claimed the lead: ")(
        (leader.isLeader && standby.isLeader) shouldBe false
      )
      Thread.sleep(100)
    withClue(s"the standby did not lead within $bound: ")(standby.isLeader shouldBe true)

  it should "hand the lead to a standby while the leader's connection stays stalled (#407)" in {
    requirePg()
    val proxy  = new StallProxy(pgHost, pgPort)
    val leader =
      new HaCoordinator(proxy.url("postgres"), pgUser, pgPass, LockSession(1), Map.empty, () => ())
    val standby = coordinator()
    val stop    = new java.util.concurrent.atomic.AtomicBoolean(false)
    val ticks   = new Thread(
      () =>
        while !stop.get() do
          leader.tickNow()
          Thread.sleep(1000)
      ,
      "ha-coordinator-spec: the stalled leader's ticks"
    )
    ticks.setDaemon(true)
    try
      leader.tickNow()
      leader.isLeader shouldBe true
      standby.tickNow()
      standby.isLeader shouldBe false
      // The proxy keeps both sockets open and answers the server's keepalives: only a deadline the
      // server enforces on the session itself frees the lock while it stalls.
      proxy.stall()
      ticks.start()
      standbyTakesOver(leader, standby, 20.seconds)
      leader.isLeader shouldBe false
    finally
      stop.set(true)
      ticks.join(10_000)
      leader.close()
      standby.close()
      proxy.close()
  }

  it should "hand the lead to a standby while the leader's tick is held by a handler (#407)" in {
    requirePg()
    val inHandler = new java.util.concurrent.CountDownLatch(1)
    val release   = new java.util.concurrent.CountDownLatch(1)
    val leader    = coordinator(handlers = Map("qod_test_held" -> Handler.Latest { _ =>
      inHandler.countDown()
      release.await(60, java.util.concurrent.TimeUnit.SECONDS)
      ()
    }))
    val standby = coordinator()
    try
      leader.tickNow()
      leader.isLeader shouldBe true
      standby.tickNow()
      standby.isLeader shouldBe false
      val sender = java.sql.DriverManager.getConnection(url, pgUser, pgPass)
      try sender.createStatement().execute("NOTIFY qod_test_held, 'x'")
      finally sender.close()
      val stuck =
        new Thread(() => leader.tickNow(), "ha-coordinator-spec: a tick held by a handler")
      stuck.setDaemon(true)
      stuck.start()
      inHandler.await(10, java.util.concurrent.TimeUnit.SECONDS) shouldBe true
      standbyTakesOver(leader, standby, 20.seconds)
      leader.leaderTerm shouldBe None
      release.countDown()
      stuck.join(10_000)
      stuck.isAlive shouldBe false
      // Its session is gone: its next tick demotes it, and it stays a follower.
      leader.tickNow()
      leader.isLeader shouldBe false
      leader.tickNow()
      leader.isLeader shouldBe false
      standby.isLeader shouldBe true
    finally
      release.countDown()
      leader.close()
      standby.close()
  }
