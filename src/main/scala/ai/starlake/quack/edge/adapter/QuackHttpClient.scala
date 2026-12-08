package ai.starlake.quack.edge.adapter

import ai.starlake.quack.edge.authz.NodeHandles
import cats.effect.{IO, Poll}
import cats.effect.kernel.DeferredSource
import cats.effect.unsafe.IORuntime
import com.typesafe.scalalogging.LazyLogging
import org.apache.arrow.memory.BufferAllocator

import scala.concurrent.duration.FiniteDuration

/** Forwards SQL to a Quack node through the JNI-backed [[QuackProtocol]] wire driver
  * (libquackwire): Quack protocol v3, a heartbeat lease per connection, and cancel-safe release.
  *
  * It is the manager's only client to its nodes. The embedded fallback (an in-process DuckDB
  * running the `quack` extension over JDBC, behind a JVM-wide mutex) was dropped with the DuckDB
  * 2.0 bump: its JDBC driver no longer exports a result set as Arrow. A platform whose native
  * cannot load refuses to boot instead ([[QuackNativeSupport.bootCheck]]).
  *
  * The class is named `QuackHttpClient` for historical compatibility with the surrounding code; the
  * wire is plain HTTP + `application/vnd.duckdb`.
  *
  * @param allocator
  *   Arrow allocator handed to the returned reader.
  * @param nodeLeaseSec
  *   Quack v3 connection lease (seconds) asked of the node on every connection.
  * @param protocolFactory
  *   Optional test-injection seam: when supplied, the client constructs its [[QuackProtocol]] via
  *   this factory instead of the production [[QuackProtocol.JdkHttpTransport]]. Production code
  *   passes `None`; specs supply a factory backed by a fake [[QuackTransport]].
  */
open class QuackHttpClient(
    allocator: BufferAllocator,
    val nodeLeaseSec: Int = QuackProtocol.DefaultNodeLeaseSec,
    protocolFactory: Option[BufferAllocator => QuackProtocol] = None
) extends LazyLogging:

  /** Execute `sql` on the Quack instance reachable at `endpoint` (a `quack:host:port` URI) using
    * `token` for auth, for the principal `authorize` vouches for: its prelude (`CALL
    * system.main.qod_session(...)`, a fresh session handle per call) runs as its own PREPARE first,
    * on the same connection. Returns a streaming [[QuackResponse.Ok]] whose `close` callback the
    * caller must invoke.
    *
    * A failed prelude means `sql` is never sent and the connection is dropped. A prelude the node
    * refuses ([[QuackHttpClient.HandleRefused]]) is Transient (another node may take the
    * statement); one that fails in transport keeps its own error and class. `authorize` throwing
    * (no principal to vouch for) is Permanent.
    *
    * `session` is accepted for the callers' sake and unused: every call opens its own node
    * connection, so no server-side session is shared between calls.
    */
  def query(
      endpoint: String,
      token: String,
      sql: String,
      session: Option[String],
      authorize: () => String
  ): IO[QuackResponse] =
    queryNative(endpoint, token, sql, Some(authorize), within = None)

  /** [[query]] for an engine run's final stage: `interrupt` completed before `sql` left keeps it
    * unsent (Transient, `notSent`), and completed while it runs has the node interrupt it, the call
    * still ending with the node's answer ([[NodeInterrupt]]).
    */
  def queryInterruptible(
      endpoint: String,
      token: String,
      sql: String,
      authorize: () => String,
      interrupt: DeferredSource[IO, Unit]
  ): IO[QuackResponse] =
    queryNative(endpoint, token, sql, Some(authorize), within = None, interrupt = Some(interrupt))

  /** The node lease as a duration: how long a node may go without answering before it is not
    * serving ([[QuackHttpAdapter.probe]] bounds the health probe by it).
    */
  def nodeLease: scala.concurrent.duration.FiniteDuration =
    scala.concurrent.duration.DurationInt(nodeLeaseSec).seconds

  /** [[query]] with every request it sends the node bounded by `within`
    * ([[QuackTransport.bounded]]): one the node has not begun to answer by then fails Transient
    * (`notSent` unless `sql` had gone out), and the connection it opened is closed, its heartbeat
    * stopped and its DISCONNECT bounded too. So the call ends by itself, holding nothing, on a node
    * that accepts and never answers. For the wake's readiness check ([[QuackHttpAdapter.answers]]),
    * the health probe ([[QuackHttpAdapter.probe]]) and the reads the health loop sends after a
    * healthy probe ([[QuackHttpAdapter.systemRead]]), none of which is a statement: a statement's
    * requests are never bounded, as [[query]]'s are not.
    */
  def queryWithin(
      endpoint: String,
      token: String,
      sql: String,
      authorize: () => String,
      within: FiniteDuration
  ): IO[QuackResponse] =
    queryNative(endpoint, token, sql, Some(authorize), Some(within))

  /** `sql` with no session handle at all: the health probe's canary, which a node that enforces its
    * checks refuses. Never used for a statement anyone asked for.
    */
  def queryWithoutHandle(endpoint: String, token: String, sql: String): IO[QuackResponse] =
    queryNative(endpoint, token, sql, None, within = None)

  /** The engine's facts call and the manager's own statements: each `setup` statement (the pool's
    * USE) as its own PREPARE after a fresh handle from its minter, its result dropped, then `sql`
    * after a handle from `authorize` (a `facts` task's, or the system principal's), every request
    * bounded by `within`, as [[queryWithin]]. A setup statement that fails ends the call before
    * `sql` is sent, with its own error.
    */
  def queryPlan(
      endpoint: String,
      token: String,
      setup: List[(String, () => String)],
      sql: String,
      authorize: () => String,
      within: FiniteDuration
  ): IO[QuackResponse] =
    queryNative(endpoint, token, sql, Some(authorize), Some(within), setup)

  /** [[queryWithoutHandle]] with every request bounded by `within`, as [[queryWithin]]'s. */
  def queryWithoutHandleWithin(
      endpoint: String,
      token: String,
      sql: String,
      within: FiniteDuration
  ): IO[QuackResponse] =
    queryNative(endpoint, token, sql, None, Some(within))

  /** The JNI-backed native path. Opens a fresh [[QuackProtocol]] [[Connection]], runs `sql`, and
    * returns a [[QuackResponse.Ok]] whose `close` callback closes the chained Arrow reader.
    *
    * DISCONNECT-owner rule (plan §7.2 amendment). The reader returned by `Connection.execute` is a
    * [[ChainedQuackArrowReader]] whose `close()` already cascades to `Connection.close()` which
    * fires the `DISCONNECT_MESSAGE`. The `QuackResponse.Ok` close callback therefore MUST call only
    * `reader.close()` -- wrapping a separate `conn.close()` here would double-send DISCONNECT. The
    * reader is the sole owner of the teardown chain.
    *
    * Release on every outcome. A [[Connection]] holds a node session and a heartbeat fiber until
    * closed, so it is acquired under a mask: an error after `open` closes it, and a cancel is only
    * observed at [[checkpoint]] / [[handOver]], where whatever is held gets closed. Callers wrap
    * this in `.timeout`, and the JDK send is uninterruptible, so a cancel typically lands right
    * after PREPARE returns: the reader built from that response is closed, not dropped.
    *
    * `within` bounds every request of the connection ([[queryWithin]]); None bounds none.
    */
  private def queryNative(
      endpoint: String,
      token: String,
      sql: String,
      authorize: Option[() => String],
      within: Option[FiniteDuration],
      setup: List[(String, () => String)] = Nil,
      interrupt: Option[DeferredSource[IO, Unit]] = None
  ): IO[QuackResponse] =
    IO.uncancelable { poll =>
      IO.monotonic.flatMap { startNanos =>
        // We need IORuntime in scope so `Connection.execute(sql)` can
        // capture it for the synchronous closures the chained reader
        // calls on `loadNextBatch` / `close`. The global runtime is the
        // same one cats-effect IOApp installs for `Main.run`.
        given IORuntime = IORuntime.global
        // Set right before `sql` goes out: a failure before it (no connection, a refused handle)
        // is `notSent`, one after it may come once `sql` ran.
        val sent = new java.util.concurrent.atomic.AtomicBoolean(false)
        nativeProtocol
          .open(endpoint, token, within)
          .flatMap { conn =>
            (checkpoint(poll, conn.close()) *> runSetup(poll, conn, setup) *>
              install(poll, conn, authorize) *> executed(conn, sql, interrupt, sent))
              .handleErrorWith(t => conn.close() *> IO.raiseError(t))
          }
          .attempt
          .flatMap {
            case Right(reader) =>
              IO.monotonic.flatMap { endNanos =>
                val elapsedMs = (endNanos - startNanos).toMillis
                // DISCONNECT-owner rule: see scaladoc above. `reader.close()`
                // already cascades to `Connection.close()`; do NOT also call
                // `conn.close()` here.
                handOver(
                  poll,
                  QuackResponse.Ok(reader, elapsedMs, () => reader.close()),
                  IO.blocking(reader.close())
                )
              }
            case Left(t) => mapNativeFailure(t, startNanos, sent = sent.get())
          }
      }
    }

  /** `sql` on `conn`, `sent` set right before it goes out. With an `interrupt`: one already
    * completed sends nothing ([[NodeInterrupt.Unsent]], Transient, so `notSent`), and one that
    * completes while `sql` runs has the node interrupt it ([[NodeInterrupt.around]]).
    */
  private def executed(
      conn: Connection,
      sql: String,
      interrupt: Option[DeferredSource[IO, Unit]],
      sent: java.util.concurrent.atomic.AtomicBoolean
  )(using IORuntime): IO[org.apache.arrow.vector.ipc.ArrowReader] =
    interrupt match
      case None    => IO(sent.set(true)) *> conn.execute(sql)
      case Some(i) =>
        i.tryGet.flatMap {
          case Some(_) => IO.raiseError(QuackWireError.Transient(NodeInterrupt.Unsent))
          case None    =>
            IO(sent.set(true)) *>
              NodeInterrupt.around(i, conn.interrupt(NodeInterrupt.Within))(conn.execute(sql))
        }

  /** A cancel point between two masked node calls: a cancel requested meanwhile is observed here,
    * and `release` frees what the step before acquired. Without it a timed-out caller would still
    * send the next PREPARE (and, for a write, run it).
    */
  private def checkpoint(poll: Poll[IO], release: IO[Unit]): IO[Unit] =
    poll(IO.unit).onCancel(release)

  /** Run `authorize`'s prelude on `conn` ([[runPrelude]]), then a cancel point; nothing for the
    * canary.
    */
  private def install(poll: Poll[IO], conn: Connection, authorize: Option[() => String])(using
      IORuntime
  ): IO[Unit] =
    authorize match
      case None       => IO.unit
      case Some(mint) => runPrelude(conn, mint) *> checkpoint(poll, conn.close())

  /** Each `setup` statement on `conn` as its own PREPARE after a fresh handle from its minter, its
    * result read and dropped, a cancel point after each ([[queryPlan]]).
    */
  private def runSetup(
      poll: Poll[IO],
      conn: Connection,
      setup: List[(String, () => String)]
  )(using IORuntime): IO[Unit] =
    setup.foldLeft(IO.unit) { case (done, (statement, mint)) =>
      done *> install(poll, conn, Some(mint)) *> conn.executeDiscard(statement) *>
        checkpoint(poll, conn.close())
    }

  /** A fresh session handle's prelude from `mint`, as its own PREPARE on `conn`. The node's error
    * on it (its ERROR_RESPONSE) becomes [[QuackHttpClient.HandleRefused]]; a transport failure
    * keeps its own error, Transient for a 5xx, so a 503 is never reported as a refusal.
    */
  private def runPrelude(conn: Connection, mint: () => String)(using IORuntime): IO[Unit] =
    IO(mint()).flatMap { prelude =>
      conn.executeDiscard(prelude).adaptError { case e: QuackWireError.Permanent =>
        QuackHttpClient.HandleRefused(e.msg)
      }
    }

  /** Hands `ok` to the caller, or runs `release` when a cancel is already pending: the last step of
    * a masked acquisition, so the response is closed rather than dropped with its connection.
    */
  private def handOver(
      poll: Poll[IO],
      ok: QuackResponse.Ok,
      release: IO[Unit]
  ): IO[QuackResponse] =
    poll(IO.pure[QuackResponse](ok)).onCancel(release)

  /** Map a native-path failure to a [[QuackResponse.Failed]] with elapsed time. */
  private def mapNativeFailure(
      t: Throwable,
      startNanos: FiniteDuration,
      sent: Boolean
  ): IO[QuackResponse] =
    IO.monotonic.map { endNanos =>
      QuackResponse.Failed(errorOf(t, sent), (endNanos - startNanos).toMillis)
    }

  /** A native-path failure as a [[QuackError]]. `sent`: a statement went out before `t` (required:
    * a default would either repeat a write that may have run or never retry one that never left),
    * so a Transient is `notSent` only when it is false.
    */
  private def errorOf(t: Throwable, sent: Boolean): QuackError =
    // Without DuckDB's statement excerpt: a failed statement can carry credentials (a node's
    // own CREATE SECRET), and the excerpt would put them in the log.
    logger.debug(
      s"native query failed: ${ai.starlake.quack.edge.authz.NodeHandles.refusalText(String.valueOf(t.getMessage))}"
    )
    t match
      case e: QuackWireError.Transient      => QuackError.Transient(e.msg, notSent = !sent)
      case e: QuackWireError.Permanent      => QuackError.Permanent(e.msg)
      case e: QuackHttpClient.HandleRefused => QuackError.Transient(e.getMessage, notSent = !sent)
      case other                            =>
        QuackError.Permanent(Option(other.getMessage).getOrElse(other.toString))

  /** `statements` in order as separate PREPAREs on ONE wire connection (= one server-side DuckDB
    * session), each after a fresh session handle from `authorize`, each result read and dropped. A
    * node refuses a statement that binds once its connection's handle has expired, so one PREPARE
    * holding several statements gets one handle's life for all of them; here each binds right after
    * its own. A transaction can span the list: an entry may be `BEGIN`.
    *
    * The first failure ends the list, a refused handle included, and answers which entry it was at:
    * a caller can tell a statement the node answered from one whose answer was lost, which may have
    * run. A cancel ends the list too, seen once the statement in flight has answered, since the JDK
    * send is uninterruptible: the statement after it is never sent. `abandoned` ends it as well,
    * read before each handle and each statement: once it answers true, nothing more goes out, and
    * the list fails [[QuackHttpClient.ListAbandoned]] at the entry it reached. A caller that stops
    * waiting sets it before answering its own caller, which a cancel does not ensure:
    * `timeoutAndForget` answers before the fiber it starts to deliver the cancel has run, and the
    * statement in flight can answer in between. So a caller's timeout is followed by a COMMIT only
    * when the client had already begun to send it. Whatever ends the list closes the connection,
    * and DISCONNECT rolls back a transaction still open. A client that dies mid-list sends no
    * DISCONNECT: the statement in flight runs to its end, nothing follows it, and its transaction
    * stays open on the node, uncommitted, until the node goes.
    */
  def queryAll(
      endpoint: String,
      token: String,
      authorize: () => String,
      statements: List[String],
      abandoned: () => Boolean
  ): IO[Either[ListFailure, Unit]] =
    IO.uncancelable { poll =>
      given IORuntime = IORuntime.global
      // What a failure names: the entry the list is at, and whether its statement has gone out, set
      // right before it does, as in queryNative.
      val at   = new java.util.concurrent.atomic.AtomicReference(Option.empty[Int])
      val sent = new java.util.concurrent.atomic.AtomicBoolean(false)
      val goOn = IO.defer(
        if abandoned() then IO.raiseError(QuackHttpClient.ListAbandoned()) else IO.unit
      )
      nativeProtocol
        .open(endpoint, token)
        .flatMap { conn =>
          val all = statements.zipWithIndex.foldLeft(checkpoint(poll, conn.close())) {
            case (done, (sql, entry)) =>
              done *> IO { at.set(Some(entry)); sent.set(false) } *> goOn *>
                install(poll, conn, Some(authorize)) *> goOn *> IO(sent.set(true)) *>
                conn.executeDiscard(sql) *> checkpoint(poll, conn.close())
          }
          // A failed DISCONNECT must not take the place of what ended the list.
          all.attempt.flatTap(_ => conn.close().attempt).rethrow
        }
        .attempt
        .map(_.left.map(t => ListFailure(at.get(), listError(t, sent.get()))))
    }

  /** [[errorOf]], but the JDK client's own failure (a lost connection, no response) is Transient:
    * no answer came, whatever the node did with the statement. It is the case a list's caller must
    * not read as the node's refusal. A 200 whose body cannot be read lands here too, since Arrow's
    * reader throws an `IOException` on a malformed stream: for a COMMIT that is the safe side,
    * since such an answer does not say what became of it. An abandoned list is Transient and not
    * sent: the entry it names never went out.
    */
  private def listError(t: Throwable, sent: Boolean): QuackError = t match
    case e: java.io.IOException =>
      QuackError.Transient(Option(e.getMessage).getOrElse(e.toString), notSent = !sent)
    case e: QuackHttpClient.ListAbandoned => QuackError.Transient(e.getMessage, notSent = true)
    case other                            => errorOf(other, sent)

  /** Stamped-write bracket (EPIC P1). Runs `prelude` (BEGIN + ducklake_set_commit_message), then
    * `sql`, as separate PREPAREs on ONE wire connection (= one server-side DuckDB session), so
    * `sql`'s result reaches the caller byte-identical to the plain path; COMMIT fires through
    * [[StampedCommitArrowReader]] once that result is consumed. Every PREPARE of the bracket (the
    * stamp, `sql`, the COMMIT) follows a fresh session handle from `authorize`; a refused one is
    * never fail-open.
    *
    * Same release discipline as [[queryNative]]. A cancel that lands once `sql` has run closes the
    * inner reader, not the stamped one: the caller was told the write failed, so DISCONNECT rolls
    * the BEGIN back instead of committing it.
    *
    * Fail-open: a failure of the stamp prelude itself never blocks the write. The bracket
    * connection is dropped (server-side session teardown rolls the BEGIN back) and the statement is
    * re-sent unstamped on a fresh plain connection, after a session handle of its own, with a
    * warning. A write that cannot do without its stamp uses [[queryStampedRequired]].
    */
  def queryStamped(
      endpoint: String,
      token: String,
      authorize: () => String,
      prelude: String,
      sql: String
  ): IO[QuackResponse] =
    stamped(endpoint, token, authorize, prelude, sql, failOpen = true)

  /** [[queryStamped]] for a write whose commit message must land on its commit: a table restore,
    * whose commit fence matches that message and whose lost answers are settled by it, and an
    * undrop, settled the same way. The stamp is never best-effort here: when the prelude fails, the
    * connection is dropped (the open BEGIN rolls back with it) and `sql` is never sent, so the
    * write cannot land unfenced and unfindable. The failure says `notSent`, so a caller may try
    * another node: the JDK client's own failure (no answer came) is Transient, as in a list.
    */
  def queryStampedRequired(
      endpoint: String,
      token: String,
      authorize: () => String,
      prelude: String,
      sql: String
  ): IO[QuackResponse] =
    stamped(endpoint, token, authorize, prelude, sql, failOpen = false)

  /** The failure of a stamp that is required ([[queryStampedRequired]]): `sql` never went out. */
  private def stampFailed(t: Throwable, startNanos: FiniteDuration): IO[QuackResponse] =
    IO.monotonic.map { endNanos =>
      QuackResponse.Failed(listError(t, sent = false), (endNanos - startNanos).toMillis)
    }

  private def stamped(
      endpoint: String,
      token: String,
      authorize: () => String,
      prelude: String,
      sql: String,
      failOpen: Boolean
  ): IO[QuackResponse] =
    IO.uncancelable { poll =>
      IO.monotonic.flatMap { startNanos =>
        given IORuntime = IORuntime.global
        nativeProtocol.open(endpoint, token).attempt.flatMap {
          case Left(t)     => mapNativeFailure(t, startNanos, sent = false)
          case Right(conn) =>
            (checkpoint(poll, conn.close()) *> install(poll, conn, Some(authorize))).attempt
              .flatMap {
                // A refused handle is never fail-open: the write is not sent at all.
                case Left(t)   => conn.close() *> mapNativeFailure(t, startNanos, sent = false)
                case Right(()) =>
                  conn.executeDiscard(prelude).attempt.flatMap {
                    case Left(t) if failOpen =>
                      logger.warn(
                        s"stamping prelude failed on $endpoint; write proceeds unstamped: ${t.getMessage}"
                      )
                      // Nothing is held once conn is closed, so the fallback may be cancelled whole.
                      conn.close() *>
                        poll(queryNative(endpoint, token, sql, Some(authorize), within = None))
                    case Left(t) =>
                      logger.warn(
                        s"stamping prelude failed on $endpoint; the write is not sent: ${t.getMessage}"
                      )
                      conn.close() *> stampFailed(t, startNanos)
                    case Right(()) =>
                      val sent = new java.util.concurrent.atomic.AtomicBoolean(false)
                      (checkpoint(poll, conn.close()) *> install(poll, conn, Some(authorize)) *>
                        IO(sent.set(true)) *> conn.execute(sql)).attempt.flatMap {
                        case Left(t) =>
                          // DISCONNECT tears the server session down, rolling the open BEGIN back;
                          // no explicit ROLLBACK round-trip needed. Counted as sent all the same:
                          // nothing here confirms the rollback, and sent is the side that never
                          // repeats a write.
                          conn.close() *> mapNativeFailure(t, startNanos, sent = sent.get())
                        case Right(reader) =>
                          IO.monotonic.flatMap { endNanos =>
                            val committed = new java.util.concurrent.atomic.AtomicBoolean(false)
                            // The COMMIT may come long after the statement: it gets its own handle.
                            val commitSync: () => Unit = () =>
                              if committed.compareAndSet(false, true) then
                                (runPrelude(conn, authorize) *> conn.executeDiscard("COMMIT"))
                                  .unsafeRunSync()
                            val stamped =
                              new StampedCommitArrowReader(allocator, reader, commitSync)
                            // DISCONNECT-owner rule: stamped.close() delegates to reader.close(),
                            // which cascades Connection.close(); no separate conn.close() here.
                            handOver(
                              poll,
                              QuackResponse.Ok(
                                stamped,
                                (endNanos - startNanos).toMillis,
                                () => stamped.close()
                              ),
                              // reader, not stamped: no COMMIT for a caller that was told it failed.
                              IO.blocking(reader.close())
                            )
                          }
                      }
                  }
              }
        }
      }
    }

  /** Lazily-constructed [[QuackProtocol]]. The transport defaults to
    * [[QuackProtocol.JdkHttpTransport]] over a fresh JDK [[java.net.http.HttpClient]]; tests pass a
    * `protocolFactory` override that wires a stub transport with canned response bytes. Lazy so a
    * client whose `query` a spec overrides never allocates the HttpClient.
    */
  private lazy val nativeProtocol: QuackProtocol =
    protocolFactory match
      case Some(factory) => factory(allocator)
      case None          =>
        new QuackProtocol(
          // HTTP/1.1 only, as the front door's client: the JDK offers `Upgrade: h2c` on every
          // http:// request, and its HTTP/2 reader queues inbound frames with no bound.
          new QuackProtocol.JdkHttpTransport(
            java.net.http.HttpClient
              .newBuilder()
              .version(java.net.http.HttpClient.Version.HTTP_1_1)
              .connectTimeout(java.time.Duration.ofNanos(QuackProtocol.NodeConnectTimeout.toNanos))
              .build()
          ),
          allocator,
          nodeLeaseSec
        )

object QuackHttpClient:

  /** A list's caller stopped waiting for it ([[QuackHttpClient.queryAll]]'s `abandoned`): the entry
    * it names was never sent, and nothing after it was either.
    */
  final class ListAbandoned
      extends RuntimeException("the caller stopped waiting for the list")
      with scala.util.control.NoStackTrace

  /** The node refused a statement's session handle (its ERROR_RESPONSE to the prelude); the
    * statement itself was never sent.
    */
  final class HandleRefused(nodeError: String)
      extends RuntimeException(HandleRefused.Prefix + HandleRefused.shown(nodeError)):

    /** The node's answer, without DuckDB's excerpt of the statement, which would carry the handle,
      * nor the retry marker qod-node appends to an outage (`NodeHandles.unavailableMarker`): this
      * is what is answered, logged or recorded, never `nodeError` itself.
      */
    val nodeText: String = HandleRefused.shown(nodeError)

  object HandleRefused:

    /** How the message of a refused handle starts, in the [[QuackError.Transient]] it fails as. */
    val Prefix: String = "the node refused the statement's session handle: "

    private def shown(nodeError: String): String =
      NodeHandles.withoutUnavailableMarkers(NodeHandles.refusalText(nodeError))

    /** The node's answer when `err` is a refused session handle, which [[QuackHttpClient.query]]
      * fails as Transient (another node may take the statement): the health probe tells it apart
      * from any other failure to name the cause.
      */
    def unapply(err: QuackError): Option[String] = err match
      case QuackError.Transient(m, _) if m.startsWith(Prefix) => Some(m.substring(Prefix.length))
      case _                                                  => None
