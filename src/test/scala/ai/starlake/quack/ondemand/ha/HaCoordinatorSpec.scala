package ai.starlake.quack.ondemand.ha

import ai.starlake.quack.boot.{LeaderDuties, LeaderDutiesRunner, LeaderDuty, LeaderWake}
import ai.starlake.quack.ondemand.state.testkit.TestPostgres
import cats.effect.IO
import cats.effect.unsafe.implicits.global
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.util.concurrent.atomic.AtomicInteger
import scala.concurrent.duration.*

class HaCoordinatorSpec extends AnyFlatSpec with Matchers:

  import TestPostgres.{pgHost, pgPass, pgPort, pgUser}
  private val url = s"jdbc:postgresql://$pgHost:$pgPort/postgres"

  private def coordinator(
      handlers: Map[String, String => Unit] = Map.empty,
      onAcquired: () => Unit = () => ()
  ) =
    new HaCoordinator(url, pgUser, pgPass, 1.second, handlers, onAcquired)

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
    val deadline = System.nanoTime() + 10_000_000_000L
    while !c.isLeader && System.nanoTime() < deadline do
      c.tickNow(); Thread.sleep(100)
    c.isLeader shouldBe true

  it should "dispatch notifications to the registered handler once per channel per tick" in {
    requirePg()
    val seen = scala.collection.mutable.ListBuffer.empty[String]
    val c    = coordinator(Map("qod_test_chan" -> (p => seen += p)))
    try
      c.tickNow() // connects + LISTENs
      val sender = java.sql.DriverManager.getConnection(url, pgUser, pgPass)
      try
        sender.createStatement().execute("NOTIFY qod_test_chan, 'p1'")
        sender.createStatement().execute("NOTIFY qod_test_chan, 'p2'")
      finally sender.close()
      c.tickNow()
      // coalesced: one dispatch per channel per tick, latest payload wins
      seen.toList shouldBe List("p2")
    finally c.close()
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
            holder.close() // the leader goes; Postgres frees its lock at once
            eventuallyLeader(b)
            awaitUntil("the promoted replica's duties")(ran.get == 1)
            runner.reconcileMayRun shouldBe true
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
      b.tickNow()
      b.isLeader shouldBe true
      // another tick on a must not steal the lock back
      a.tickNow()
      b.isLeader shouldBe true
      a.isLeader shouldBe false
    finally b.close()
  }
