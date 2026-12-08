package ai.starlake.quack.ondemand.ha

import java.sql.{Connection, DriverManager, SQLException}
import java.util.Properties

/** How the manager opens its advisory-lock sessions on the control plane, and every bound they
  * carry, all derived from the HA tick, `QOD_LEADER_RETRY_SEC` (#407). Two kinds of sessions hold
  * such locks ([[LockSession.Holder]]): the [[HaCoordinator]]'s one connection (the leader lock and
  * the LISTENs) and [[PgPoolLocker]]'s, one per pool mutation. A session advisory lock lasts as
  * long as its session, so each end of the connection bounds how long it trusts the other:
  *
  *   - The server ends the coordinator's session when no statement has reached it for
  *     [[heartbeatDeadlineSec]] (`idle_session_timeout`), which frees the leader lock. The
  *     coordinator sends one every tick, so the deadline holds whatever keeps it from sending: a
  *     host or network lost, a proxy or pooler that stalls while it keeps the connection open and
  *     answers the server's keepalives, a tick held by its handlers. A pool lock's session sends
  *     nothing while its mutation runs, so its deadline is off (0, whatever the server's default).
  *   - The server ends the session of a client it lost [[releaseAfterSec]] after it last heard from
  *     it, which also frees a pool lock. Postgres learns that a client vanished (its host lost, the
  *     network cut) only from TCP: from keepalives while it has nothing to send, which Linux starts
  *     after two idle hours and gives up on 11 minutes later, and from retransmissions while it
  *     has, such as a NOTIFY to a LISTENing session, which Linux gives up on after about 15
  *     minutes. [[open]] sets the session's own `tcp_keepalives_idle`, `tcp_keepalives_interval`,
  *     `tcp_keepalives_count` and `tcp_user_timeout`, which bound both. A client that is up and
  *     reachable answers the keepalives, so a long pool mutation keeps its lock; one behind a proxy
  *     that stalls keeps it until the stall ends.
  *   - The client waits at most [[socketTimeoutSec]] for an answer (pgjdbc's `socketTimeout`,
  *     unbounded by default), then the statement fails and the caller drops the connection, so a
  *     tick whose answer was lost demotes instead of waiting for ever. A pool lock's wait, which
  *     lasts as long as another replica's mutation, is a series of waits of [[lockWaitSliceMs]].
  *   - A leader claims its lock for [[leaseSec]] after it sent the last round trip that found the
  *     lock held, whatever its tick is blocked on ([[HaCoordinator.leaderTerm]]).
  *
  * The lease ends two ticks before the heartbeat deadline, and the server counts that deadline from
  * the end of the leader's last statement, which is after its send: a replica stops claiming the
  * lead before the server can free the lock for another, and a replica that stopped claiming it
  * loses the lock within those two ticks unless a round trip confirms it again. The settings are
  * the session's own (`SET`, not the `options` startup parameter, which some connection poolers
  * refuse); behind a pooler the TCP ones apply to the pooler's connection, the deadline to the
  * session. A server that cannot set `tcp_user_timeout` (it needs Linux) reads it as 0 and still
  * ends the session through the keepalives, after the same time, while it has nothing to send.
  */
final case class LockSession(tickSec: Int):
  LockSession.tickSecRefusal(tickSec).foreach(r => throw new IllegalArgumentException(r))

  /** pgjdbc's `socketTimeout`, `connectTimeout` and `loginTimeout`: three ticks. */
  val socketTimeoutSec: Int = 3 * tickSec

  val keepaliveIdleSec: Int     = 4 * tickSec
  val keepaliveIntervalSec: Int = tickSec
  val keepaliveCount: Int       = 4

  /** How long after it last heard from a client the server ends its session: eight ticks. */
  val releaseAfterSec: Int = keepaliveIdleSec + keepaliveIntervalSec * keepaliveCount

  /** `tcp_user_timeout`: the same bound while the server has unacknowledged data in flight. On
    * Linux it also replaces the keepalive count, and agrees with it.
    */
  val tcpUserTimeoutMs: Int = releaseAfterSec * 1000

  /** The coordinator's `idle_session_timeout`: the server ends its session when no statement has
    * reached it for this long, eight ticks, the bound a lost client already has.
    */
  val heartbeatDeadlineSec: Int = releaseAfterSec

  /** How long after the send of its last confirmed round trip a leader still claims its lock: two
    * ticks short of the heartbeat deadline, so a tick may spend about five ticks in its handlers
    * before the claim lapses.
    */
  val leaseSec: Int = heartbeatDeadlineSec - 2 * tickSec

  /** `lock_timeout` of one wait for a pool lock: one tick, well inside the socket timeout. */
  val lockWaitSliceMs: Int = tickSec * 1000

  /** The session settings [[open]] applies for `holder`, in order. */
  def sessionSettings(holder: LockSession.Holder): List[(String, Int)] = List(
    "tcp_keepalives_idle"          -> keepaliveIdleSec,
    "tcp_keepalives_interval"      -> keepaliveIntervalSec,
    "tcp_keepalives_count"         -> keepaliveCount,
    "tcp_user_timeout"             -> tcpUserTimeoutMs,
    LockSession.IdleSessionTimeout -> (holder match
      case LockSession.Holder.Coordinator => heartbeatDeadlineSec * 1000
      case LockSession.Holder.PoolLock    => 0)
  )

  /** pgjdbc's properties: the login, a bound on the connect, the login and every wait for an
    * answer, TCP keepalive on the client's socket (at the OS's timers: pgjdbc sets none), and the
    * name `pg_stat_activity` shows.
    */
  def properties(user: String, password: String, applicationName: String): Properties =
    val props = new Properties()
    props.setProperty("user", user)
    props.setProperty("password", password)
    props.setProperty("ApplicationName", applicationName)
    props.setProperty("connectTimeout", socketTimeoutSec.toString)
    props.setProperty("loginTimeout", socketTimeoutSec.toString)
    props.setProperty("socketTimeout", socketTimeoutSec.toString)
    props.setProperty("tcpKeepAlive", "true")
    props

  /** A connection with [[properties]] whose session has `holder`'s [[sessionSettings]]; closed when
    * a setting fails. A server that does not know `idle_session_timeout` (before PostgreSQL 14)
    * fails with [[LockSession.UnsupportedServer]].
    */
  def open(
      jdbcUrl: String,
      user: String,
      password: String,
      applicationName: String,
      holder: LockSession.Holder
  ): Connection =
    val c = DriverManager.getConnection(jdbcUrl, properties(user, password, applicationName))
    try
      val st = c.createStatement()
      try
        sessionSettings(holder).foreach { (name, value) =>
          try st.execute(s"SET $name = $value")
          catch
            case e: SQLException
                if name == LockSession.IdleSessionTimeout &&
                  e.getSQLState == LockSession.UndefinedObject =>
              throw new LockSession.UnsupportedServer(e)
        }
      finally st.close()
      c
    catch
      case t: Throwable =>
        try c.close()
        catch case _: Throwable => ()
        throw t

object LockSession:

  /** Who holds a lock session, which decides whether the server enforces a heartbeat deadline. */
  enum Holder:
    /** The [[HaCoordinator]]'s session, which sends a statement every tick. */
    case Coordinator

    /** A [[PgPoolLocker]] session, idle while its mutation runs. */
    case PoolLock

  /** The control plane cannot enforce the coordinator's heartbeat deadline. */
  final class UnsupportedServer(cause: SQLException)
      extends RuntimeException(
        "ha: the control plane's PostgreSQL does not know idle_session_timeout, which the HA " +
          "coordinator needs to free a stalled leader's lock: HA needs PostgreSQL 14 or later",
        cause
      )

  /** The longest HA tick: the server then frees a lost replica's locks after eight minutes. */
  val MaxTickSec: Int = 60

  private val IdleSessionTimeout = "idle_session_timeout"
  // SQLSTATE of "unrecognized configuration parameter".
  private val UndefinedObject = "42704"

  Class.forName("org.postgresql.Driver")

  /** Why `tickSec` cannot be the HA tick, None when it can. */
  def tickSecRefusal(tickSec: Int): Option[String] =
    Option.when(tickSec < 1 || tickSec > MaxTickSec)(
      s"QOD_LEADER_RETRY_SEC (quack-on-demand.ha.leaderRetrySec) is $tickSec: it must be 1 to " +
        s"$MaxTickSec seconds, as the HA lock sessions' timeouts are multiples of it"
    )
