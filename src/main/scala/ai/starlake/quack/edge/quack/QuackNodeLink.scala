package ai.starlake.quack.edge.quack

import ai.starlake.quack.edge.adapter.{
  NodeHold,
  NodeInterrupt,
  QuackNativeBridge,
  QuackNativeSupport,
  QuackProtocol,
  QuackTransport,
  QuackWireError
}
import ai.starlake.quack.edge.authz.NodeHandles
import ai.starlake.quack.model.RunningNode
import cats.effect.{IO, Outcome}
import cats.effect.kernel.DeferredSource
import com.typesafe.scalalogging.LazyLogging

import java.net.URI
import scala.concurrent.duration.FiniteDuration

/** Why a node round trip failed, in the two classes the router already distinguishes: a transport
  * problem (5xx, refused, timeout) is retried once on another node, an `ERROR_RESPONSE` from the
  * node is final and its message goes to the client. [[HandleFailed]] is a third class, for the
  * front door: on a fresh link the router retries it like a transport problem, and the stamping
  * fallback never mistakes it for the failure of the stamp SQL. On the link of a client
  * transaction, any of the three ends that transaction.
  */
enum LinkFailure(val message: String):
  case Transient(msg: String) extends LinkFailure(msg)
  case Permanent(msg: String) extends LinkFailure(msg)

  /** The session handle prelude before a PREPARE failed, so the statement was not sent: the node
    * refused it (`refused`, and `detail` is the node's own error text), or it got no answer
    * (`detail` is the transport's).
    */
  case HandleFailed(refused: Boolean, detail: String)
      extends LinkFailure(s"${LinkFailure.handleCause(refused)}: $detail")

object LinkFailure:

  /** A failed session handle's cause, worded so that a 503 is not reported as a refusal. */
  def handleCause(refused: Boolean): String =
    if refused then "the node refused the statement's session handle"
    else "the statement's session handle did not reach the node"

/** One raw Quack connection from the manager to a node, opened for one client statement.
  *
  * Unlike [[ai.starlake.quack.edge.adapter.QuackProtocol]] (which decodes results into Arrow), a
  * link moves bytes: the front door rewrites the client's header onto the node connection id and
  * forwards the body verbatim, and hands the node's response bytes back to the client as they are.
  * The only node bytes the manager reads are headers and, best effort through the native bridge,
  * the `needs_more_fetch` flag and result uuid it needs to drain its own prelude and epilogue
  * statements.
  *
  * Every PREPARE it sends follows a fresh session handle from `authorize` (`CALL
  * system.main.qod_session(...)`, its own PREPARE): [[prepare]] for a relayed client statement,
  * [[runDiscard]] for the manager's own. A link a client transaction keeps across statements is
  * handed each statement's own `authorize` ([[mintWith]]).
  *
  * The link holds its node (`hold`, [[NodeHold]]) from its admission until [[close]]: a non-force
  * drain of the node waits for it, so a statement whose result the client still reads, and a client
  * transaction kept across statements, are not stopped under the client.
  */
final class QuackNodeLink(
    transport: QuackTransport,
    val url: URI,
    val nodeConnectionId: String,
    authorize: () => String,
    hold: NodeHold,
    /** The node process the link was opened on ([[RunningNode.sameProcessAs]]). */
    val node: RunningNode,
    stillServes: () => Boolean,
    /** Every request through `QuackTransport.send`, which a caller's cancel ends (plan E). Only
      * `QuackEngineNodes` opens such links.
      */
    cancelable: Boolean = false
) extends LazyLogging:

  private val minter = new java.util.concurrent.atomic.AtomicReference(authorize)

  /** Mints every later session handle with `next`: a client transaction's link carries statements
    * of one session whose grants can change between them (they follow the tenant's policy version,
    * [[ai.starlake.quack.edge.SessionGrants]]), and each is judged under the grants of its own.
    */
  def mintWith(next: () => String): Unit = minter.set(next)

  /** POST already-framed bytes and return the node's response bytes. Private on purpose: it is the
    * one way to put a PREPARE on the link with no session handle in front of it, so the only ways
    * out are [[forward]] (which refuses a PREPARE), [[prepare]] and [[runDiscard]]. `relay` checks
    * `stillServes`; `sent` does not, like [[close]] and [[cancel]].
    */
  private def relay(bytes: Array[Byte]): IO[Either[LinkFailure, Array[Byte]]] =
    // Never a byte to a process that replaced the link's under the same node id (`stillServes`):
    // the connection id is the old process's, and the new one may have handed it to another
    // client.
    if !stillServes() then IO.pure(Left(LinkFailure.Permanent(QuackNodeLink.ProcessReplaced)))
    else sent(bytes)

  /** One request: through `send` on a cancelable link, `post` on any other. A failure of the
    * transport that is no [[QuackWireError]] is `Transient`, whatever it is.
    */
  private def sent(bytes: Array[Byte]): IO[Either[LinkFailure, Array[Byte]]] =
    IO.defer(if cancelable then transport.send(url, bytes) else transport.post(url, bytes))
      .attempt
      .map {
        case Right(resp)                       => Right(resp)
        case Left(e: QuackWireError.Transient) => Left(LinkFailure.Transient(e.msg))
        case Left(e: QuackWireError.Permanent) => Left(LinkFailure.Permanent(e.msg))
        case Left(e)                           =>
          Left(LinkFailure.Transient(Option(e.getMessage).getOrElse(e.toString)))
      }

  /** Forward a client request: same body, the node's connection id in the header. Never a PREPARE,
    * which goes through [[prepare]] after its session handle.
    */
  def forward(frame: QuackWire.Frame): IO[Either[LinkFailure, Array[Byte]]] =
    if frame.header.msgType == QuackWire.Type.PrepareRequest then
      IO.pure(Left(LinkFailure.Permanent("a PREPARE is never relayed without its session handle")))
    else relay(QuackWire.rewriteHeader(frame, nodeConnectionId))

  /** Relay `req` as this connection's next PREPARE, after a fresh session handle; the node's
    * response bytes as they are. A failed handle ([[LinkFailure.HandleFailed]]) means `req` was not
    * sent. With an `interrupt` (an engine run's final stage): one already completed once the handle
    * is in keeps `req` unsent (`Transient`, [[NodeInterrupt.Unsent]]), and one that completes while
    * `req` runs has the node interrupt it ([[interrupt]], [[NodeInterrupt.around]]); either way the
    * call still ends with the node's own answer.
    */
  def prepare(
      req: QuackWire.PrepareRequest,
      clientQueryId: Long,
      interrupt: Option[DeferredSource[IO, Unit]] = None
  ): IO[Either[LinkFailure, Array[Byte]]] =
    authorized(clientQueryId).flatMap {
      case Left(f)   => IO.pure(Left(f))
      case Right(()) =>
        val sent = relay(QuackWire.encodePrepareRequest(nodeConnectionId, clientQueryId, req))
        interrupt match
          case None    => sent
          case Some(i) =>
            i.tryGet.flatMap {
              case Some(_) => IO.pure(Left(LinkFailure.Transient(NodeInterrupt.Unsent)))
              case None    => NodeInterrupt.around(i, this.interrupt(NodeInterrupt.Within))(sent)
            }
    }

  /** Run `sql` on this connection after a fresh session handle, and discard its result: the
    * author-stamping prelude, a reopened BEGIN, the COMMIT epilogue. A node `ERROR_RESPONSE` to
    * `sql` is `Permanent(message)`; a failed handle is [[LinkFailure.HandleFailed]], and `sql` was
    * not sent.
    */
  def runDiscard(sql: String, clientQueryId: Long): IO[Either[LinkFailure, Unit]] =
    authorized(clientQueryId).flatMap {
      case Left(f)   => IO.pure(Left(f))
      case Right(()) => run(sql, clientQueryId)
    }

  /** Run `sql` on this connection after a fresh session handle and keep its result: the
    * PREPARE_RESPONSE, then every FETCH_RESPONSE that carries chunks, as the node sent them, for
    * the manager to decode itself (a SUMMARIZE's columns, Task 19). The node's ERROR_RESPONSE is
    * `Right(Left(text))`, worded as DuckDB does (`errorText`): the node answered, the link is
    * sound. A failed handle is [[LinkFailure.HandleFailed]] and `sql` was not sent; a result past
    * `maxBytes` is `Permanent`.
    */
  def collect(
      sql: String,
      clientQueryId: Long,
      maxBytes: Long = QuackNodeLink.MaxCollectBytes
  ): IO[Either[LinkFailure, Either[String, List[Array[Byte]]]]] =
    authorized(clientQueryId).flatMap {
      case Left(f)   => IO.pure(Left(f))
      case Right(()) =>
        val prep = QuackWire.encodePrepareRequest(
          nodeConnectionId,
          clientQueryId,
          QuackWire.PrepareRequest(sql, Some(QuackNodeLink.randomUuid()), None)
        )
        relay(prep).flatMap {
          case Left(f)     => IO.pure(Left(f))
          case Right(resp) =>
            QuackWire.messageType(resp) match
              case QuackWire.Type.ErrorResponse   => IO.pure(Right(Left(errorText(resp))))
              case QuackWire.Type.PrepareResponse =>
                val more = QuackNodeLink.nativeNeedsMore(resp).getOrElse(false)
                QuackNodeLink.nativeResultUuid(resp) match
                  case Some(uuid) if more =>
                    collectFetches(
                      uuid,
                      clientQueryId,
                      1L,
                      List(resp),
                      resp.length.toLong,
                      maxBytes
                    )
                  case _ => IO.pure(Right(Right(List(resp))))
              case other =>
                IO.pure(
                  Left(LinkFailure.Permanent(s"unexpected response type $other after PREPARE"))
                )
        }
    }

  /** [[drain]], keeping each FETCH_RESPONSE that carries chunks. */
  private def collectFetches(
      uuid: QuackWire.Hugeint,
      clientQueryId: Long,
      batch: Long,
      kept: List[Array[Byte]],
      bytes: Long,
      maxBytes: Long
  ): IO[Either[LinkFailure, Either[String, List[Array[Byte]]]]] =
    if batch > QuackNodeLink.MaxDrainRounds || bytes > maxBytes then
      IO.pure(Left(LinkFailure.Permanent("the result is too large for the manager to read")))
    else
      relay(QuackWire.encodeFetchRequest(nodeConnectionId, clientQueryId, uuid, batch)).flatMap {
        case Left(f)     => IO.pure(Left(f))
        case Right(resp) =>
          if QuackWire.messageType(resp) == QuackWire.Type.ErrorResponse then
            IO.pure(Right(Left(errorText(resp))))
          else if QuackWire.isTerminalFetch(resp) then IO.pure(Right(Right(kept.reverse)))
          else
            collectFetches(
              uuid,
              clientQueryId,
              batch + 1,
              resp :: kept,
              bytes + resp.length,
              maxBytes
            )
      }

  // ---- the calls of a cancelable link (QuackEngineNodes: heartbeat and cancel) -----------------

  /** Renew the connection's lease while a statement runs: the node checks the lease when the next
    * message arrives, so a FETCH that waits past it would fail without one (decision 19).
    */
  def heartbeat(): IO[Either[LinkFailure, Unit]] =
    needsCancelable(acknowledged(QuackWire.encodeHeartbeat(nodeConnectionId)))

  /** Cancel every query of this connection (CANCEL_REQUEST, the wildcard uuid): the node aborts a
    * statement in flight at once, where a DISCONNECT waits for the FETCH that holds the connection
    * (decision 10). Best effort and bounded by `within` (on a cancelable link, which a timeout can
    * cancel); it never fails its caller. Sent even when the process was replaced, like [[close]]'s
    * DISCONNECT, as it carries no statement. On a link that is not cancelable it sends nothing and
    * logs the caller's mistake at ERROR (only plan E's links cancel).
    */
  def cancel(within: FiniteDuration): IO[Unit] =
    if !cancelable then IO(logger.error(s"cancel: ${QuackNodeLink.NeedsCancelable}"))
    else
      sent(QuackWire.encodeCancel(nodeConnectionId))
        .flatMap {
          case Left(f)  => IO(logger.debug(s"CANCEL for $nodeConnectionId failed (ignored): $f"))
          case Right(_) => IO.unit
        }
        .timeoutTo(within, IO.unit)
        .handleError(_ => ())

  /** Ask the node to interrupt the statement this link runs: a CANCEL_REQUEST (the wildcard uuid)
    * on a request of its own, through `send` on any link, which `within` bounds; the statement's
    * request then ends with DuckDB's interrupt (decision 10). For an engine run's final stage,
    * whose link is not [[cancelable]] as the front door relays it ([[prepare]]'s `interrupt`). Best
    * effort, never fails; sent even when the process was replaced, as it carries no statement.
    */
  def interrupt(within: FiniteDuration): IO[Unit] =
    IO.defer(transport.send(url, QuackWire.encodeCancel(nodeConnectionId)))
      .void
      .timeoutTo(within, IO.unit)
      .handleError { e =>
        logger.debug(s"CANCEL for $nodeConnectionId failed (ignored): ${e.getMessage}")
      }

  /** A heartbeat needs a link whose requests a caller's cancel can end: on any other it is refused,
    * and sends nothing.
    */
  private def needsCancelable[A](call: => IO[Either[LinkFailure, A]]): IO[Either[LinkFailure, A]] =
    if cancelable then call
    else IO.pure(Left(LinkFailure.Permanent(QuackNodeLink.NeedsCancelable)))

  private def acknowledged(bytes: Array[Byte]): IO[Either[LinkFailure, Unit]] =
    relay(bytes).map(_.flatMap { resp =>
      if QuackWire.messageType(resp) == QuackWire.Type.ErrorResponse then
        Left(LinkFailure.Permanent(errorMessage(resp)))
      else Right(())
    })

  /** The session handle prelude, drained. Any failure of the prelude itself is `HandleFailed`, and
    * the statement is not sent: a node error on it (the node refused the handle, and its text is
    * kept as is but for DuckDB's excerpt of the statement, which would carry the handle) and a
    * transport failure on it (the handle never reached the node), each worded for what happened so
    * that a 503 is not reported as a refusal. No principal to vouch for (`authorize` throws) is
    * `Permanent`: nothing could be minted, and no other node would do better.
    */
  private def authorized(clientQueryId: Long): IO[Either[LinkFailure, Unit]] =
    IO(minter.get()()).attempt.flatMap {
      case Left(e) =>
        IO.pure(Left(LinkFailure.Permanent(Option(e.getMessage).getOrElse(e.toString))))
      case Right(prelude) =>
        run(prelude, clientQueryId).map(_.left.map(handleFailure))
    }

  /** [[run]] answers a node error with `Permanent` and a transport failure with `Transient`. Either
    * text loses any statement excerpt ([[NodeHandles.refusalText]]) here, before it is answered,
    * fenced, logged or recorded.
    */
  private def handleFailure(f: LinkFailure): LinkFailure.HandleFailed = f match
    case LinkFailure.Permanent(m) =>
      LinkFailure.HandleFailed(refused = true, NodeHandles.refusalText(m))
    case LinkFailure.Transient(m) =>
      LinkFailure.HandleFailed(refused = false, NodeHandles.refusalText(m))
    case h: LinkFailure.HandleFailed => h // never produced by run; keeps the match exhaustive

  /** One PREPARE of `sql`, drained through its FETCH loop so the node releases the result. The
    * query gets its own random uuid, as a Quack v3 client names every query it prepares.
    */
  private def run(sql: String, clientQueryId: Long): IO[Either[LinkFailure, Unit]] =
    val prep = QuackWire.encodePrepareRequest(
      nodeConnectionId,
      clientQueryId,
      QuackWire.PrepareRequest(sql, Some(QuackNodeLink.randomUuid()), None)
    )
    relay(prep).flatMap {
      case Left(f)     => IO.pure(Left(f))
      case Right(resp) =>
        QuackWire.messageType(resp) match
          case QuackWire.Type.ErrorResponse =>
            IO.pure(Left(LinkFailure.Permanent(errorMessage(resp))))
          case QuackWire.Type.PrepareResponse =>
            val more = QuackNodeLink.nativeNeedsMore(resp).getOrElse(false)
            if !more then IO.pure(Right(()))
            else
              QuackNodeLink.nativeResultUuid(resp) match
                case None       => IO.pure(Right(()))
                case Some(uuid) => drain(uuid, clientQueryId, 1L)
          case other =>
            IO.pure(Left(LinkFailure.Permanent(s"unexpected response type $other after PREPARE")))
    }

  /** Fetch batch after batch (Quack v3 names each one, 1-based, and acks the ones before it) until
    * the terminal response.
    */
  private def drain(
      uuid: QuackWire.Hugeint,
      clientQueryId: Long,
      batch: Long
  ): IO[Either[LinkFailure, Unit]] =
    if batch > QuackNodeLink.MaxDrainRounds then
      IO.pure(Left(LinkFailure.Permanent("result did not terminate while draining")))
    else
      relay(QuackWire.encodeFetchRequest(nodeConnectionId, clientQueryId, uuid, batch)).flatMap {
        case Left(f)     => IO.pure(Left(f))
        case Right(resp) =>
          if QuackWire.messageType(resp) == QuackWire.Type.ErrorResponse then
            IO.pure(Left(LinkFailure.Permanent(errorMessage(resp))))
          else if QuackWire.isTerminalFetch(resp) then IO.pure(Right(()))
          else drain(uuid, clientQueryId, batch + 1)
      }

  private def errorMessage(resp: Array[Byte]): String =
    QuackWire.decodeErrorMessage(resp).getOrElse("node error")

  /** A statement's node error as the router reads it: DuckDB's wording, its exception type first
    * ([[QuackWire.decodeErrorText]]), so a node's refusal reads as on the Arrow transport.
    */
  private def errorText(resp: Array[Byte]): String =
    QuackWire.decodeErrorText(resp).getOrElse("node error")

  /** Release the link's hold on its node, then a best-effort DISCONNECT, sent even when the process
    * was replaced (`stillServes`): it carries no statement, and the random 128-bit connection id
    * matches nothing on a replacement or a stranger on the port, while a process that survived its
    * stop would otherwise keep the client's transaction open. A failing or hanging DISCONNECT never
    * fails the caller and never holds the release back.
    */
  def close(): IO[Unit] =
    (IO(hold.release()) *>
      sent(QuackWire.encodeDisconnect(nodeConnectionId))
        .flatMap {
          case Left(f) =>
            IO(logger.debug(s"DISCONNECT for $nodeConnectionId failed (ignored): ${f.message}"))
          case Right(_) => IO.unit
        }
        .handleError { e =>
          logger.debug(s"DISCONNECT for $nodeConnectionId failed (ignored): ${e.getMessage}")
        }).guarantee(IO(hold.release()))

object QuackNodeLink:

  private val MaxDrainRounds = 1_000_000L

  /** Why a heartbeat or a cancel sent nothing: the link was not opened `cancelable`. */
  val NeedsCancelable: String = "heartbeat and cancel need a cancelable link"

  /** The most response bytes [[QuackNodeLink.collect]] keeps. */
  val MaxCollectBytes: Long = 16L << 20

  /** A fresh query uuid for a statement the manager runs itself. */
  private[quack] def randomUuid(): QuackWire.Hugeint =
    val u = java.util.UUID.randomUUID()
    QuackWire.Hugeint(u.getMostSignificantBits, u.getLeastSignificantBits)

  /** Why a link sent nothing: the node process it was opened on was replaced under its node id. */
  val ProcessReplaced: String =
    "the node was restarted since this connection was opened: the connection is gone"

  /** The `stillServes` of a link that cannot outlive its call (the handshake's version probe). */
  val AlwaysServes: () => Boolean = () => true

  /** The `authorize` of a link that sends no statement (the handshake's version probe). */
  val NoStatements: () => String =
    () => throw new IllegalStateException("this node link sends no statement")

  /** Open a connection to `node` on the client's behalf: the client's own hello (versions,
    * platform, client id, heartbeat) with the node token as `auth_string`, so protocol negotiation
    * runs end to end between the real client and the real node. The link's statements follow a
    * session handle each, from `authorize`.
    *
    * `hold` is the caller's admission to the node ([[NodeHold]]); the link takes it over: released
    * when the link closes, or here when no link comes of the call. [[NodeHold.none]] only for a
    * link that runs no client statement.
    *
    * `stillServes` tells whether `node`'s process still serves its node id; once it does not, the
    * link sends no statement, FETCH or heartbeat ([[ProcessReplaced]]), only its closing
    * DISCONNECT. [[AlwaysServes]] only for a link that cannot outlive its call (the handshake's
    * version probe).
    */
  def open(
      transport: QuackTransport,
      node: RunningNode,
      hello: QuackWire.ConnectionRequest,
      clientQueryId: Long,
      authorize: () => String,
      hold: NodeHold,
      stillServes: () => Boolean,
      cancelable: Boolean = false
  ): IO[Either[LinkFailure, (QuackNodeLink, QuackWire.ConnectionResponse)]] =
    val url  = QuackProtocol.endpointToHttp(s"quack:${node.host}:${node.port}")
    val body = QuackWire.encodeConnectionRequest(hello.copy(authString = node.token), clientQueryId)
    val probe =
      new QuackNodeLink(
        transport,
        url,
        "",
        NoStatements,
        NodeHold.none,
        node,
        AlwaysServes,
        cancelable
      )
    val opened = probe.relay(body).map {
      case Left(f)     => Left(f)
      case Right(resp) =>
        QuackWire.messageType(resp) match
          case QuackWire.Type.ConnectionResponse =>
            QuackWire.decodeConnectionResponse(resp) match
              case Right((connId, r)) if connId.nonEmpty =>
                Right(
                  (
                    new QuackNodeLink(
                      transport,
                      url,
                      connId,
                      authorize,
                      hold,
                      node,
                      stillServes,
                      cancelable
                    ),
                    r
                  )
                )
              case Right(_) => Left(LinkFailure.Permanent("node answered without a connection id"))
              case Left(e)  =>
                Left(LinkFailure.Permanent(s"unreadable CONNECTION_RESPONSE: ${e.message}"))
          case QuackWire.Type.ErrorResponse =>
            Left(LinkFailure.Permanent(QuackWire.decodeErrorMessage(resp).getOrElse("node error")))
          case other =>
            Left(LinkFailure.Permanent(s"unexpected response type $other after CONNECTION_REQUEST"))
    }
    opened.guaranteeCase {
      case Outcome.Succeeded(fa) => fa.flatMap(r => IO.whenA(r.isLeft)(IO(hold.release())))
      case _                     => IO(hold.release())
    }

  /** Two's-complement 128-bit BigInteger (as the native bridge returns it) to the wire pair. */
  private[quack] def hugeintOf(big: java.math.BigInteger): QuackWire.Hugeint =
    val lower = big.longValue()
    val upper = big.shiftRight(64).longValue()
    QuackWire.Hugeint(upper, lower)

  /** `needs_more_fetch` of a node PREPARE_RESPONSE through the libquackwire bridge, or None when
    * the native cannot read it (pin drift, or no native on this platform). Catches Throwable on
    * purpose: an UnsatisfiedLinkError is a LinkageError, which `Try` treats as fatal.
    */
  def nativeNeedsMore(resp: Array[Byte]): Option[Boolean] =
    try
      QuackNativeSupport.requireLoaded()
      Some(QuackNativeBridge.needsMoreFetch(resp))
    catch case _: Throwable => None

  /** The result uuid of a node PREPARE_RESPONSE through the bridge, or None (same rule). */
  def nativeResultUuid(resp: Array[Byte]): Option[QuackWire.Hugeint] =
    try
      QuackNativeSupport.requireLoaded()
      Some(hugeintOf(QuackNativeBridge.extractResultUuid(resp)))
    catch case _: Throwable => None
