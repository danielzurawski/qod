package ai.starlake.quack.split.engine

import ai.starlake.quack.edge.authz.{
  ExchangeCompression,
  ExchangeOpening,
  NodeKeys,
  StageClock,
  StageDirective,
  StageReceive,
  StageSend,
  StageSender,
  StageTarget
}

/** Signs a run's exchange texts with each receiving node's key (plan 4, formats 1 and 2):
  * [[NodeKeys.openDirective]] and [[NodeKeys.exchangeCredential]] in production.
  */
trait ExchangeSigner:
  def open(node: String, run: String, exchanges: List[ExchangeOpening], expires: Long): String
  def credential(
      receiver: String,
      sender: String,
      run: String,
      exchange: Int,
      partitions: List[Int],
      expires: Long
  ): String

object ExchangeSigner:
  def of(keys: NodeKeys): ExchangeSigner = new ExchangeSigner:
    def open(node: String, run: String, exchanges: List[ExchangeOpening], expires: Long): String =
      keys.openDirective(node, run, exchanges, expires)
    def credential(
        receiver: String,
        sender: String,
        run: String,
        exchange: Int,
        partitions: List[Int],
        expires: Long
    ): String = keys.exchangeCredential(receiver, sender, run, exchange, partitions, expires)

/** A claimed node as a run's texts name it: its id and its exchange address (`host:port`, an IPv6
  * host in brackets).
  */
final case class RunNode(id: String, address: String)

object RunNode:

  /** `host` and `port` as an exchange address: an IPv6 host goes in brackets. */
  def address(host: String, port: Int): String =
    if host.contains(':') && !host.startsWith("[") then s"[$host]:$port" else s"$host:$port"

/** The texts of one run over its [[Schedule]]: each receiving node's open directive and each task's
  * stage directive, every credential signed for the receiving node it is presented to. `nodes` is
  * the claimed nodes in the schedule's order, the coordinator first; `expires` the instant (ms
  * since the epoch) every text stops being honored; `compression` how every task compresses its
  * sends.
  */
final class Directives(
    schedule: Schedule,
    nodes: Vector[RunNode],
    run: String,
    clock: StageClock,
    expires: Long,
    signer: ExchangeSigner,
    compression: ExchangeCompression
):
  require(nodes.size == schedule.nodes, "a node for each place of the schedule")

  /** Node `n`'s open directive, or None when it receives nothing. */
  def open(n: Int): Option[String] =
    schedule.openings(n) match
      case Nil      => None
      case openings =>
        Some(
          signer.open(
            nodes(n).id,
            run,
            openings.map((e, parts, senders) =>
              ExchangeOpening(e, parts, senders.map(nodes(_).id))
            ),
            expires
          )
        )

  /** The nodes that receive anything in this run. */
  def receiving: List[Int] = (0 until nodes.size).toList.filter(schedule.openings(_).nonEmpty)

  /** The directive of task `t` of stage `s` on node `n`, each read's senders and their rows from
    * `state`.
    */
  def task(s: Int, t: Int, n: Int, state: RunState): StageDirective =
    val stage = schedule.graph.stage(s)
    val sends = stage.outputs.sorted.map { e =>
      StageSend(
        e,
        schedule.graph.exchange(e).partitions,
        schedule.receivers(e).map { (r, parts) =>
          StageTarget(
            nodes(r).id,
            nodes(r).address,
            parts,
            signer.credential(nodes(r).id, nodes(n).id, run, e, parts, expires)
          )
        }
      )
    }
    val reads = state.reads(s, t).map { (e, p, senders) =>
      StageReceive(e, p, senders.map((m, rows) => StageSender(nodes(m).id, rows)))
    }
    StageDirective(clock, run, sends, reads, compression)
