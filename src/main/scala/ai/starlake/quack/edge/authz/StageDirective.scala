package ai.starlake.quack.edge.authz

import io.circe.Json

/** What every statement of a stage task runs under (plan facts v2, `clock`): the transaction's
  * start in microseconds since the epoch, `TimeZone` and `Calendar`.
  */
final case class StageClock(start: Long, timeZone: String, calendar: String)

/** One node a stage task's send streams to: its node id, its exchange address (`host:port`, an IPv6
  * host in brackets), the partitions of the exchange it owns and the credential this task's node
  * presents there ([[ExchangeTokens.credential]], signed with that node's key).
  */
final case class StageTarget(
    node: String,
    address: String,
    partitions: List[Int],
    credential: String
)

/** One exchange a stage task feeds: its partition count and every node owning a partition of it. */
final case class StageSend(exchange: Int, partitions: Int, to: List[StageTarget])

/** One node that sent rows to a partition a stage task reads (plan 4, format 3): its node id and
  * the rows it sent there, the sum of what its producer tasks of the exchange answered. A sender is
  * a node, not a task: the credential a stream carries names the node.
  */
final case class StageSender(node: String, rows: Long)

/** One partition a stage task reads, with each node that sent rows to it. The node reads it only
  * when it holds from each exactly its `rows` and none from another node (else
  * `QoD: exchange_incomplete`).
  */
final case class StageReceive(exchange: Int, partition: Int, senders: List[StageSender])

/** How a stage task compresses the streams it sends to other nodes (qod-node `ExchangeCodec`):
  * Arrow IPC body compression, LZ4 frame or ZSTD at its default level, or none. A receiver reads
  * any of them; rows a node delivers to itself are never compressed.
  */
enum ExchangeCompression(val wire: String):
  case Lz4  extends ExchangeCompression("lz4")
  case Zstd extends ExchangeCompression("zstd")
  case Off  extends ExchangeCompression("none")

object ExchangeCompression:
  def of(wire: String): Option[ExchangeCompression] = values.find(_.wire == wire)

/** The `stage` member of a stage task's session handle (qod-node `ReadStageDirective`): the clock,
  * the run, what the task sends and what it reads, and how its sends are compressed. A handle whose
  * `task` is `"stage"` carries it, and only such a handle.
  */
final case class StageDirective(
    clock: StageClock,
    run: String,
    sends: List[StageSend],
    reads: List[StageReceive],
    compression: ExchangeCompression
):

  /** The member as the handle carries it. */
  def json: Json =
    Json.obj(
      "clock" -> Json.obj(
        "calendar" -> Json.fromString(clock.calendar),
        "start"    -> Json.fromLong(clock.start),
        "timeZone" -> Json.fromString(clock.timeZone)
      ),
      "compression" -> Json.fromString(compression.wire),
      "reads"       -> Json.arr(reads.map { r =>
        Json.obj(
          "exchange"  -> Json.fromInt(r.exchange),
          "partition" -> Json.fromInt(r.partition),
          "senders"   -> Json.arr(r.senders.map { s =>
            Json.obj("node" -> Json.fromString(s.node), "rows" -> Json.fromLong(s.rows))
          }*)
        )
      }*),
      "run"   -> Json.fromString(run),
      "sends" -> Json.arr(sends.map { s =>
        Json.obj(
          "exchange"   -> Json.fromInt(s.exchange),
          "partitions" -> Json.fromInt(s.partitions),
          "to"         -> Json.arr(s.to.map { t =>
            Json.obj(
              "address"    -> Json.fromString(t.address),
              "credential" -> Json.fromString(t.credential),
              "node"       -> Json.fromString(t.node),
              "partitions" -> Json.arr(t.partitions.map(Json.fromInt)*)
            )
          }*)
        )
      }*)
    )

object StageDirective:

  /** At most this many sends, reads, receivers per send and senders per read (qod-node
    * `kMaxStageDirectiveEntries`).
    */
  val MaxEntries = 256

  /** The largest exchange id (qod-node `kMaxStageExchangeId`). */
  val MaxExchangeId = 4095

  /** The most partitions of one exchange (qod-node `kMaxStagePartitions`). */
  val MaxPartitions = 256

  /** The longest clock name (qod-node `kMaxStageClockName`). */
  val MaxClockName = 64

  /** The longest exchange address (plan 4, format 3). */
  val MaxAddress = 300

  /** The longest credential (qod-node `kMaxStageCredential`, 64 KiB). */
  val MaxCredential: Int = 64 * 1024

  private val Run       = "[0-9a-f]{32}".r
  private val ClockName = "[A-Za-z0-9_+\\-/.]*".r
  private val NodeId    = "[A-Za-z0-9._:-]{1,255}".r
  private val HostPort  = "([A-Za-z0-9.-]+|\\[[0-9A-Fa-f:.]+\\]):([1-9][0-9]{0,4})".r

  /** The first rule `d` breaks of those qod-node reads a stage directive by (`bad stage directive:
    * <member>`), or None: the manager never mints a handle the node refuses.
    */
  def check(d: StageDirective): Option[String] =
    def clockOk(name: String): Boolean =
      name.length <= MaxClockName && ClockName.matches(name)
    def addressOk(a: String): Boolean =
      a.length <= MaxAddress && (a match
        case HostPort(_, port) => port.toInt >= 1 && port.toInt <= 65535
        case _                 => false)
    def toOk(s: StageSend): Boolean =
      val owners = s.to.flatMap(_.partitions).groupBy(identity).view.mapValues(_.size).toMap
      s.to.nonEmpty && s.to.size <= MaxEntries && s.to.map(_.node).distinct.size == s.to.size &&
      s.to.forall { t =>
        NodeId.matches(t.node) && addressOk(t.address) && t.credential.nonEmpty &&
        t.credential.length <= MaxCredential && t.partitions.nonEmpty &&
        t.partitions.distinct.size == t.partitions.size &&
        t.partitions.forall(p => p >= 0 && p < s.partitions)
      } && (0 until s.partitions).forall { p =>
        owners.get(p).exists(n => n == 1 || s.partitions == 1)
      }
    if !Run.matches(d.run) then Some("run")
    else if !clockOk(d.clock.timeZone) || !clockOk(d.clock.calendar) then Some("clock")
    else if d.sends.isEmpty && d.reads.isEmpty then Some("nothing to send or read")
    else if d.sends.size > MaxEntries || d.reads.size > MaxEntries then Some("too many exchanges")
    else if d.sends.exists(s =>
        s.exchange < 0 || s.exchange > MaxExchangeId || s.partitions < 1 ||
          s.partitions > MaxPartitions
      ) || d.sends.map(_.exchange).distinct.size != d.sends.size
    then Some("sends")
    else if d.sends.exists(s => !toOk(s)) then Some("to")
    else if d.reads.exists(r =>
        r.exchange < 0 || r.exchange > MaxExchangeId || r.partition < 0 ||
          r.partition >= MaxPartitions || r.senders.size > MaxEntries ||
          r.senders.map(_.node).distinct.size != r.senders.size ||
          r.senders.exists(s => !NodeId.matches(s.node) || s.rows < 0)
      ) || d.reads.map(r => (r.exchange, r.partition)).distinct.size != d.reads.size
    then Some("reads")
    else None
