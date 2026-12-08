package ai.starlake.quack.ondemand.ha

import cats.effect.IO
import com.typesafe.scalalogging.LazyLogging
import org.postgresql.PGConnection

import java.sql.Connection
import java.util.concurrent.atomic.{AtomicBoolean, AtomicLong}
import scala.concurrent.duration.DurationInt

/** One dedicated Postgres connection per replica carrying both the manager leader-election session
  * advisory lock and the LISTEN subscriptions.
  *
  * Leadership is a session advisory lock (`pg_try_advisory_lock` on a fixed key), which Postgres
  * frees when the holding session ends. A leader that closes its connection, or whose process dies
  * on a host that stays up, is replaced within one tick (`session.tickSec`). Every tick sends a
  * statement, and the server ends the session once none has reached it for
  * [[LockSession.heartbeatDeadlineSec]] (eight ticks): a leader whose host or network is lost,
  * whose connection a proxy holds open without forwarding, or whose tick its handlers hold, is
  * replaced within a tick of that deadline. The bounds of both ends of the connection are
  * [[LockSession]]'s. Handlers receive at most one dispatch per channel per tick (notifications
  * coalesce; payload = latest), on the tick, so a tick its handlers hold past the deadline hands
  * the lead over. Every failure path demotes first, then drops the connection; the next tick
  * reconnects, so a tick whose answer does not come within the socket timeout demotes. Never pool
  * this connection: HikariCP would recycle it and silently drop both the lock and the
  * subscriptions. `onAcquired` runs on the tick that wins the lock, once per term: it wakes the
  * refresh loop so the new term's leader duties start at once (`LeaderWake`); it must not block.
  */
final class HaCoordinator(
    jdbcUrl: String,
    user: String,
    password: String,
    session: LockSession,
    handlers: Map[String, String => Unit],
    onAcquired: () => Unit
) extends LazyLogging:

  private val LockKey = "qod-manager-leader"

  private val leaseNanos = session.leaseSec.toLong * 1_000_000_000L

  private val heldTerm        = new AtomicLong(0L)
  private val acquisitions    = new AtomicLong(0L)
  private val closed          = new AtomicBoolean(false)
  private val unsupportedSaid = new AtomicBoolean(false)
  // System.nanoTime() at the send of the last round trip that found the lock held: the lease runs
  // from it.
  @volatile private var confirmedAt: Long        = 0L
  @volatile private var conn: Option[Connection] = None

  def isLeader: Boolean = leaderTerm.isDefined

  /** The leadership term this replica holds, None while it follows. Each acquisition of the lock
    * starts a new term (1, 2, ...), so a replica that is demoted and wins the lock again between
    * two reads is seen in a new term. A term is claimed only for [[LockSession.leaseSec]] after the
    * send of the last round trip that found the lock held: a leader whose tick is stuck (a handler
    * that does not return, a statement that waits) stops claiming it two ticks before the server
    * ends its session for want of a statement, which frees the lock for another replica. A round
    * trip on the same session before then finds the lock still held and resumes the same term.
    */
  def leaderTerm: Option[Long] =
    val t = heldTerm.get()
    Option.when(t != 0L && withinLease(System.nanoTime()))(t)

  private def withinLease(now: Long): Boolean = now - confirmedAt < leaseNanos

  /** One synchronous pass: ensure connection + LISTENs, try the lock, drain and dispatch
    * notifications. Demotes and disconnects on any error.
    */
  def tickNow(): Unit =
    if !closed.get() then
      try
        val c = conn.getOrElse(connect())
        // The lock held, not the lease: a session that holds it must not take it twice.
        if heldTerm.get() == 0L then tryAcquire(c)
        drainNotifications(c)
      catch
        case t: Throwable =>
          if heldTerm.getAndSet(0L) != 0L then logger.warn(s"ha: demoted (${t.getMessage})")
          else
            t match
              // Every tick fails alike, so it is said once, at the level the default log shows.
              case u: LockSession.UnsupportedServer =>
                if !unsupportedSaid.getAndSet(true) then logger.error(u.getMessage)
              case _ => logger.debug(s"ha: tick failed (${t.getMessage})")
          closeQuietly()

  def loop: IO[Unit] =
    (IO.blocking(tickNow()) *> IO.sleep(session.tickSec.seconds)).foreverM.void

  def close(): Unit =
    closed.set(true)
    heldTerm.set(0L)
    closeQuietly()

  /** Visible for tests: the session this coordinator holds now. */
  private[ha] def connection: Option[Connection] = conn

  private def connect(): Connection =
    val c =
      session.open(jdbcUrl, user, password, "qod-ha-coordinator", LockSession.Holder.Coordinator)
    conn = Some(c)
    handlers.keys.foreach { ch =>
      val st = c.createStatement()
      try st.execute(s"LISTEN $ch")
      finally st.close()
    }
    logger.info(s"ha: coordinator connected (channels: ${handlers.keys.mkString(", ")})")
    c

  private def tryAcquire(c: Connection): Unit =
    val st = c.prepareStatement("SELECT pg_try_advisory_lock(hashtext(?))")
    try
      st.setString(1, LockKey)
      val sentAt = System.nanoTime()
      val rs     = st.executeQuery()
      if rs.next() && rs.getBoolean(1) then
        // The lease first, so the new term is never read as lapsed.
        confirmedAt = sentAt
        heldTerm.set(acquisitions.incrementAndGet())
        logger.info("ha: acquired leadership")
        // The lock is held whatever the listener does: a failure here must not demote.
        try onAcquired()
        catch
          case scala.util.control.NonFatal(t) =>
            logger.error(s"ha: the leadership listener failed: ${t.getMessage}", t)
    finally st.close()

  /** Renews the lease from `sentAt`, the send of a round trip that found the lock held. */
  private def confirm(sentAt: Long): Unit =
    val now = System.nanoTime()
    if !withinLease(now) then
      logger.warn(
        s"ha: the leader lock went ${(now - confirmedAt) / 1_000_000_000L} s without a confirmed " +
          s"round trip, past its ${session.leaseSec} s lease: this replica did not lead meanwhile"
      )
    confirmedAt = sentAt

  private def drainNotifications(c: Connection): Unit =
    // a round-trip makes pgjdbc surface pending async notifications, and confirms the lock
    val sentAt = System.nanoTime()
    val ping   = c.createStatement()
    try ping.execute("SELECT 1")
    finally ping.close()
    if heldTerm.get() != 0L then confirm(sentAt)
    val notes = Option(c.unwrap(classOf[PGConnection]).getNotifications())
      .getOrElse(Array.empty[org.postgresql.PGNotification])
    if notes.nonEmpty then
      val latestPerChannel = notes.groupBy(_.getName).view.mapValues(_.last.getParameter)
      latestPerChannel.foreach { case (channel, payload) =>
        handlers.get(channel).foreach { h =>
          try h(payload)
          catch
            case t: Throwable =>
              logger.warn(s"ha: handler for $channel failed: ${t.getMessage}")
        }
      }

  private def closeQuietly(): Unit =
    conn.foreach(c =>
      try c.close()
      catch case _: Throwable => ()
    )
    conn = None
