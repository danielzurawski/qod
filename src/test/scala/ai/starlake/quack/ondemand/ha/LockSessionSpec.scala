package ai.starlake.quack.ondemand.ha

import ai.starlake.quack.ondemand.state.testkit.TestPostgres
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.sql.{Connection, DriverManager}

class LockSessionSpec extends AnyFlatSpec with Matchers:

  import LockSession.Holder
  import TestPostgres.{pgHost, pgPass, pgPort, pgUser}
  private val url = s"jdbc:postgresql://$pgHost:$pgPort/postgres"

  "LockSession" should "derive every bound from the HA tick" in {
    val s = LockSession(3)
    s.socketTimeoutSec shouldBe 9
    (s.keepaliveIdleSec, s.keepaliveIntervalSec, s.keepaliveCount) shouldBe (12, 3, 4)
    s.releaseAfterSec shouldBe 24
    s.tcpUserTimeoutMs shouldBe 24000
    s.heartbeatDeadlineSec shouldBe 24
    s.leaseSec shouldBe 18
    s.lockWaitSliceMs shouldBe 3000
    s.sessionSettings(Holder.Coordinator).toMap.get("idle_session_timeout") shouldBe Some(24000)
    s.sessionSettings(Holder.PoolLock).toMap.get("idle_session_timeout") shouldBe Some(0)
  }

  it should "stop a leader's claim before the server can free its lock, at every tick it takes" in
    (1 to LockSession.MaxTickSec).foreach { tick =>
      val s = LockSession(tick)
      withClue(s"tick $tick: ") {
        // A tick that no handler holds confirms the lock within the lease: the sleep between two
        // round trips, then the wait for the second one's answer.
        s.leaseSec should be >= tick + s.socketTimeoutSec
        // The claim ends before the server ends a session that sent nothing, and before it ends a
        // lost client's, both paths alike.
        s.leaseSec should be < s.heartbeatDeadlineSec
        s.leaseSec should be < s.releaseAfterSec
        s.tcpUserTimeoutMs shouldBe s.releaseAfterSec * 1000
        // A pool lock's wait answers well inside the socket timeout.
        s.lockWaitSliceMs should be < s.socketTimeoutSec * 1000
      }
    }

  it should "refuse a tick outside 1 to 60 seconds, naming the setting" in {
    List(-1, 0, 61).foreach { tick =>
      LockSession.tickSecRefusal(tick).getOrElse(fail(s"tick $tick accepted")) should include(
        "QOD_LEADER_RETRY_SEC"
      )
      an[IllegalArgumentException] should be thrownBy LockSession(tick)
    }
    List(1, 3, 60).foreach(tick => LockSession.tickSecRefusal(tick) shouldBe None)
  }

  it should "give pgjdbc a bound on every wait and TCP keepalive" in {
    val p = LockSession(3).properties("u", "p", "qod-test")
    p.getProperty("socketTimeout") shouldBe "9"
    p.getProperty("connectTimeout") shouldBe "9"
    p.getProperty("loginTimeout") shouldBe "9"
    p.getProperty("tcpKeepAlive") shouldBe "true"
    p.getProperty("ApplicationName") shouldBe "qod-test"
    (p.getProperty("user"), p.getProperty("password")) shouldBe ("u", "p")
  }

  it should "open sessions the server ends a few ticks after it loses the client" in {
    TestPostgres.ensureReachable()
    val s = LockSession(3)
    List(Holder.Coordinator, Holder.PoolLock).foreach { holder =>
      val c = s.open(url, pgUser, pgPass, "qod-lock-session-spec", holder)
      try
        withClue(s"$holder: ") {
          LockSessionSpec.serverEnds(c) shouldBe LockSessionSpec.expected(s, holder)
          c.getNetworkTimeout shouldBe 9000
        }
      finally c.close()
    }
  }

object LockSessionSpec:

  /** A setting of `c`'s session as `pg_settings` reads it (no unit), and where its value came from:
    * `session` for a `SET` on it, on any platform, even where the server cannot apply
    * `tcp_user_timeout` and reads it as 0.
    */
  private def setting(c: Connection, name: String): (String, String) =
    val st = c.prepareStatement("SELECT setting, source FROM pg_settings WHERE name = ?")
    try
      st.setString(1, name)
      val rs = st.executeQuery()
      rs.next()
      (rs.getString(1), rs.getString(2))
    finally st.close()

  /** The settings by which the server ends `c`'s session: its socket's keepalive and its heartbeat
    * deadline.
    */
  def serverEnds(c: Connection): Map[String, (String, String)] =
    List(
      "tcp_keepalives_idle",
      "tcp_keepalives_interval",
      "tcp_keepalives_count",
      "tcp_user_timeout",
      "idle_session_timeout"
    )
      .map(n => n -> setting(c, n))
      .toMap

  /** Whether the test server can set `tcp_user_timeout` (Linux): elsewhere it reads 0. */
  private lazy val serverSetsUserTimeout: Boolean =
    import TestPostgres.{pgHost, pgPass, pgPort, pgUser}
    val c =
      DriverManager.getConnection(s"jdbc:postgresql://$pgHost:$pgPort/postgres", pgUser, pgPass)
    try
      c.createStatement().execute("SET tcp_user_timeout = 1000")
      setting(c, "tcp_user_timeout")._1 == "1000"
    finally c.close()

  /** What [[serverEnds]] reads on a session `s` opened for `holder`. */
  def expected(s: LockSession, holder: LockSession.Holder): Map[String, (String, String)] =
    Map(
      "tcp_keepalives_idle"     -> s.keepaliveIdleSec.toString,
      "tcp_keepalives_interval" -> s.keepaliveIntervalSec.toString,
      "tcp_keepalives_count"    -> s.keepaliveCount.toString,
      "tcp_user_timeout"     -> (if serverSetsUserTimeout then s.tcpUserTimeoutMs else 0).toString,
      "idle_session_timeout" -> (holder match
        case LockSession.Holder.Coordinator => s.heartbeatDeadlineSec * 1000
        case LockSession.Holder.PoolLock    => 0
      ).toString
    ).view.mapValues(_ -> "session").toMap
