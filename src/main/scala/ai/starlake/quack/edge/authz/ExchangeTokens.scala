package ai.starlake.quack.edge.authz

import io.circe.Json

import java.nio.charset.StandardCharsets
import java.util.Base64

/** One exchange a receiving node opens for a run: the partitions it owns and the nodes that send to
  * it.
  */
final case class ExchangeOpening(exchange: Int, partitions: List[Int], senders: List[String])

/** The exchange's two signed texts (qod-node exchange_tokens.hpp, node protocol 12), both
  * `<base64url(payload)>.<hex HMAC-SHA256(receiving node's key, domain + payload)>` over a
  * canonical JSON payload: the open directive a receiving node takes in `qod_exchange_open`, naming
  * the run and every exchange it receives there, and the credential a sender presents to that node
  * for one exchange, carried in its stage directive's `to`. The key is the receiving node's
  * ([[NodeHandles.nodeKey]]), so no other key is distributed; the domain keeps either text from
  * verifying as the other or as a session handle. `native/qod-node/tests/golden/exchange-tokens-
  * v1.txt` pins both byte for byte. Every member is checked here as the node checks it, so the
  * manager never mints a text the node refuses.
  */
object ExchangeTokens:

  val Version = 1

  val OpenDomain       = "qod-exchange-open/v1\n"
  val CredentialDomain = "qod-exchange-credential/v1\n"

  /** The furthest ahead an expiry may lie (qod-node `kMaxExchangeLifetimeMs`). */
  val MaxLifetimeMs: Long = 24L * 60 * 60 * 1000

  /** The most exchanges, partitions or senders one text names (`kMaxExchangeTokenEntries`). */
  val MaxEntries = 256

  /** The highest exchange id and partition. */
  val MaxExchangeId = 4095
  val MaxPartition  = 255

  private val Run    = "[0-9a-f]{32}".r
  private val NodeId = "[A-Za-z0-9._:-]{1,255}".r

  /** Whether `id` is a node id both texts may name (qod-node `IsExchangeNodeId`). */
  def nodeIdOk(id: String): Boolean = NodeId.matches(id)

  /** The open directive of `node` (its key `key`) for `run`, expiring at `expires` (ms). */
  def open(
      key: Array[Byte],
      node: String,
      run: String,
      exchanges: List[ExchangeOpening],
      expires: Long
  ): String = signed(key, OpenDomain, openPayload(node, run, exchanges, expires))

  /** The canonical payload of [[open]]: exchanges by id, partitions ascending, senders sorted. */
  def openPayload(
      node: String,
      run: String,
      exchanges: List[ExchangeOpening],
      expires: Long
  ): String =
    common(node, run)
    require(exchanges.nonEmpty && exchanges.size <= MaxEntries, "1 to 256 exchanges")
    require(exchanges.map(_.exchange).distinct.size == exchanges.size, "each exchange once")
    exchanges.foreach { e =>
      exchangeOk(e.exchange)
      partitionsOk(e.partitions)
      require(e.senders.nonEmpty && e.senders.size <= MaxEntries, "1 to 256 senders")
      require(e.senders.distinct.size == e.senders.size, "each sender once")
      require(e.senders.forall(nodeIdOk), "a sender is not a node id")
    }
    CanonicalJson.render(
      Json.obj(
        "exchanges" -> Json.arr(exchanges.sortBy(_.exchange).map { e =>
          Json.obj(
            "exchange"   -> Json.fromInt(e.exchange),
            "partitions" -> Json.arr(e.partitions.sorted.map(Json.fromInt)*),
            "senders"    -> Json.arr(e.senders.sorted.map(Json.fromString)*)
          )
        }*),
        "expires" -> Json.fromLong(expires),
        "node"    -> Json.fromString(node),
        "run"     -> Json.fromString(run),
        "v"       -> Json.fromInt(Version)
      )
    )

  /** The credential `sender` presents to `node` (its key `key`) for `partitions` of `exchange` of
    * `run`, expiring at `expires` (ms).
    */
  def credential(
      key: Array[Byte],
      node: String,
      sender: String,
      run: String,
      exchange: Int,
      partitions: List[Int],
      expires: Long
  ): String =
    signed(
      key,
      CredentialDomain,
      credentialPayload(node, sender, run, exchange, partitions, expires)
    )

  /** The canonical payload of [[credential]], partitions ascending. */
  def credentialPayload(
      node: String,
      sender: String,
      run: String,
      exchange: Int,
      partitions: List[Int],
      expires: Long
  ): String =
    common(node, run)
    require(nodeIdOk(sender), "the sender is not a node id")
    exchangeOk(exchange)
    partitionsOk(partitions)
    CanonicalJson.render(
      Json.obj(
        "exchange"   -> Json.fromInt(exchange),
        "expires"    -> Json.fromLong(expires),
        "node"       -> Json.fromString(node),
        "partitions" -> Json.arr(partitions.sorted.map(Json.fromInt)*),
        "run"        -> Json.fromString(run),
        "sender"     -> Json.fromString(sender),
        "v"          -> Json.fromInt(Version)
      )
    )

  private def common(node: String, run: String): Unit =
    require(nodeIdOk(node), "the receiving node is not a node id")
    require(Run.matches(run), "a run is 32 lowercase hex digits")

  private def exchangeOk(exchange: Int): Unit =
    require(exchange >= 0 && exchange <= MaxExchangeId, "an exchange id is 0 to 4095")

  private def partitionsOk(partitions: List[Int]): Unit =
    require(partitions.nonEmpty && partitions.size <= MaxEntries, "1 to 256 partitions")
    require(partitions.distinct.size == partitions.size, "each partition once")
    require(partitions.forall(p => p >= 0 && p <= MaxPartition), "a partition is 0 to 255")

  private def signed(key: Array[Byte], domain: String, payload: String): String =
    val bytes = payload.getBytes(StandardCharsets.UTF_8)
    Base64.getUrlEncoder.withoutPadding.encodeToString(bytes) + "." +
      NodeHandles.hex(NodeHandles.hmac(key, domain.getBytes(StandardCharsets.UTF_8) ++ bytes))
