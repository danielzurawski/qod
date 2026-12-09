package ai.starlake.quack.split.engine

import ai.starlake.quack.edge.authz.{
  ExchangeCompression,
  ExchangeOpening,
  ExchangeTokens,
  NodeHandles,
  StageClock,
  StageDirective,
  StageReceive,
  StageSender
}
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.nio.file.{Files, Paths}

/** Where a run's tasks go, the order they are handed out in, the barrier, and the texts each node
  * and task gets, over plan 3's TPC-H stage graphs.
  */
class ScheduleSpec extends AnyFlatSpec with Matchers:

  private def graph(name: String): StageGraph = ScheduleSpec.golden(name)

  // q01: leaf (8 tasks, partial aggregate) -> hash e0 (8 partitions) -> final aggregate (8 tasks)
  // -> gather e1 -> final stage. q03: leaf (5 tasks) -> broadcast e0 -> join (8 tasks) -> gather e1
  // -> final stage.
  private val Q01 = graph("q01")
  private val Q03 = graph("q03")

  "Schedule" should "pin one-task stages to the coordinator and hash readers to their partition's owner" in {
    val s = Schedule(Q01, 3)
    s.pins(0).forall(_.isEmpty) shouldBe true
    s.pins(1) shouldBe Vector.tabulate(Q01.stage(1).tasks)(t => Some(t % 3))
    s.pins(2) shouldBe Vector(Some(0))
    s.receivers(0) shouldBe (0 until Q01.exchange(0).partitions).toList
      .groupBy(_ % 3)
      .toList
      .sortBy(_._1)
    s.receivers(1) shouldBe List(0 -> List(0))
    s.senders(0) shouldBe List(0, 1, 2)
    s.senders(1) shouldBe List(0, 1, 2)
  }

  it should "send a broadcast once to each node that may read it, and a gather to the coordinator" in {
    val s = Schedule(Q03, 4)
    s.receivers(0) shouldBe (0 until 4).toList.map(_ -> List(0))
    s.receivers(1) shouldBe List(0 -> List(0))
    s.openings(0) shouldBe List((0, List(0), List(0, 1, 2, 3)), (1, List(0), List(0, 1, 2, 3)))
    s.openings(3) shouldBe List((0, List(0), List(0, 1, 2, 3)))
  }

  "RunState" should "hand out pinned tasks first, hold a stage until its inputs are complete, and never the final stage" in {
    val s0 = RunState.start(Schedule(Q01, 2))
    s0.ready(0) shouldBe true
    s0.ready(1) shouldBe false
    s0.next(0) shouldBe Some((0, 0))
    val s1 = s0.start(0, 0, 0)
    s1.next(0) shouldBe None
    s1.next(1) shouldBe Some((0, 1))
    // Every leaf task answers, each sending one row to every partition.
    val parts = Q01.exchange(0).partitions
    val leafs = Q01.stage(0).tasks
    val all   = (0 until leafs).foldLeft(s0) { (st, t) =>
      st.start(0, t, t % 2)
        .finish(0, t, t % 2, (0 until parts).toList.map(p => SentRows(0, p, 1L, 10L)))
        .fold(e => fail(e), identity)
    }
    all.complete(0) shouldBe true
    all.ready(1) shouldBe true
    all.next(1) shouldBe Some((1, 1))
    all.next(0) shouldBe Some((1, 0))
    // Each node's rows apart, its tasks' answers added: node 0 ran the even tasks, node 1 the odd.
    all.reads(1, 3) shouldBe List(
      (0, 3, List(0 -> ((leafs + 1) / 2).toLong, 1 -> (leafs / 2).toLong))
    )
    all.bytes shouldBe leafs.toLong * parts * 10L
    val stage1 = (0 until Q01.stage(1).tasks).foldLeft(all) { (st, t) =>
      st.start(1, t, t % 2)
        .finish(1, t, t % 2, List(SentRows(1, 0, 2L, 1L)))
        .fold(e => fail(e), identity)
    }
    stage1.remaining shouldBe 0
    stage1.next(0) shouldBe None
    val mids = Q01.stage(1).tasks
    stage1.reads(2, 0) shouldBe List((1, 0, List(0 -> 2L * ((mids + 1) / 2), 1 -> 2L * (mids / 2))))
  }

  it should "hand out each task once, so no node sends a partition the same rows twice in a run" in {
    @scala.annotation.tailrec
    def drain(st: RunState, handed: List[(Int, Int)]): List[(Int, Int)] =
      (0 until 3).iterator.flatMap(n => st.next(n).map(n -> _)).nextOption() match
        case None              => handed
        case Some((n, (s, t))) =>
          val sent = Q01.stage(s).outputs.map(e => SentRows(e, 0, 1L, 1L))
          drain(
            st.start(s, t, n).finish(s, t, n, sent).fold(e => fail(e), identity),
            (s, t) :: handed
          )
    val handed = drain(RunState.start(Schedule(Q01, 3)), Nil)
    handed.distinct.size shouldBe handed.size
    handed.toSet shouldBe Q01.stages
      .filter(_.id != Q01.finalStage)
      .flatMap(st => (0 until st.tasks).map(st.id -> _))
      .toSet
  }

  it should "refuse an answer its stage cannot give" in {
    val s = RunState.start(Schedule(Q01, 2)).start(0, 0, 0)
    s.finish(0, 0, 0, List(SentRows(1, 0, 1L, 1L))).isLeft shouldBe true
    s.finish(0, 0, 0, List(SentRows(0, Q01.exchange(0).partitions, 1L, 1L))).isLeft shouldBe true
    s.finish(0, 0, 0, List(SentRows(0, 0, -1L, 1L))).isLeft shouldBe true
    s.finish(0, 0, 0, List(SentRows(0, 0, 1L, 1L, -1L))).isLeft shouldBe true
    s.finish(0, 0, 0, List(SentRows(0, 0, 1L, 1L), SentRows(0, 0, 1L, 1L))).isLeft shouldBe true
    s.finish(0, 0, 0, Nil).isRight shouldBe true
  }

  "a run's state" should "count the bytes each exchange received, as its producers reported them" in {
    val s0 = RunState.start(Schedule(Q01, 2)).start(0, 0, 0)
    val s1 = s0
      .finish(0, 0, 0, List(SentRows(0, 0, 3L, 100L), SentRows(0, 1, 2L, 50L)))
      .fold(e => fail(e), identity)
    s1.exchangeBytes shouldBe Map(0 -> 150L)
    val s2 =
      s1.start(0, 1, 1).finish(0, 1, 1, List(SentRows(0, 0, 1L, 7L))).fold(e => fail(e), identity)
    s2.exchangeBytes shouldBe Map(0 -> 157L)
    s2.bytes shouldBe 157L
  }

  private val Run   = "00112233445566778899aabbccddeeff"
  private val Clock = StageClock(1761200000000000L, "UTC", "gregorian")
  private val Nodes =
    Vector(
      RunNode("n-0", "10.0.0.1:21901"),
      RunNode("n-1", "10.0.0.2:21901"),
      RunNode("n-2", "[fd00::3]:21901")
    )
  private val Secret = "s" * 32
  private val Signer = new ExchangeSigner:
    def open(node: String, run: String, exchanges: List[ExchangeOpening], expires: Long) =
      ExchangeTokens.open(NodeHandles.nodeKey(Secret, node), node, run, exchanges, expires)
    def credential(r: String, s: String, run: String, e: Int, p: List[Int], expires: Long) =
      ExchangeTokens.credential(NodeHandles.nodeKey(Secret, r), r, s, run, e, p, expires)

  "Directives" should "open each receiving node with every exchange it receives, and only those" in {
    val d = new Directives(
      Schedule(Q01, 3),
      Nodes,
      Run,
      Clock,
      1761200300000L,
      Signer,
      ExchangeCompression.Lz4
    )
    d.receiving shouldBe List(0, 1, 2)
    val opening = Schedule(Q01, 3)
      .openings(1)
      .map((e, parts, senders) => ExchangeOpening(e, parts, senders.map(Nodes(_).id)))
    d.open(1) shouldBe Some(
      ExchangeTokens.open(NodeHandles.nodeKey(Secret, "n-1"), "n-1", Run, opening, 1761200300000L)
    )
  }

  it should "write each task's sends with a credential per receiver, and its reads with each node's rows" in {
    val sched = Schedule(Q01, 3)
    val d     =
      new Directives(sched, Nodes, Run, Clock, 1761200300000L, Signer, ExchangeCompression.Lz4)
    val leaf = d.task(0, 0, 2, RunState.start(sched))
    leaf.reads shouldBe Nil
    leaf.sends.map(_.exchange) shouldBe List(0)
    leaf.sends.head.to.map(_.node) shouldBe List("n-0", "n-1", "n-2")
    leaf.sends.head.to(1).credential shouldBe ExchangeTokens.credential(
      NodeHandles.nodeKey(Secret, "n-1"),
      "n-1",
      "n-2",
      Run,
      0,
      sched.receivers(0)(1)._2,
      1761200300000L
    )
    StageDirective.check(leaf) shouldBe None
    val reader =
      d.task(1, 4, 1, RunState.start(sched).copy(sent = Map((0, 4, 2) -> 2L, (0, 4, 0) -> 5L)))
    reader.reads shouldBe List(
      StageReceive(0, 4, List(StageSender("n-0", 5L), StageSender("n-2", 2L)))
    )
    reader.sends.head.to.map(_.node) shouldBe List("n-0")
    StageDirective.check(reader) shouldBe None
    val last = d.task(2, 0, 0, RunState.start(sched).copy(sent = Map((1, 0, 1) -> 3L)))
    last shouldBe StageDirective(
      Clock,
      Run,
      Nil,
      List(StageReceive(1, 0, List(StageSender("n-1", 3L)))),
      ExchangeCompression.Lz4
    )
    leaf.compression shouldBe ExchangeCompression.Lz4
    new Directives(sched, Nodes, Run, Clock, 1761200300000L, Signer, ExchangeCompression.Zstd)
      .task(0, 0, 2, RunState.start(sched))
      .compression shouldBe ExchangeCompression.Zstd
  }

  "a range exchange" should "pin its readers' tasks and give each partition one node, as a hash does" in {
    val cut = ExchangeCut(
      "BIGINT",
      Vector(RangeSpec(None, Some("5"), nulls = true), RangeSpec(Some("5"), None, nulls = false))
    )
    val g = StageGraph(
      List(
        Stage(0, 0, 1, List(StageOp(0, OpMode.Whole)), List(StageRead(0, None)), Nil, List(0)),
        Stage(
          1,
          1,
          2,
          List(StageOp(1, OpMode.Whole), StageOp(3, OpMode.Whole)),
          List(StageRead(3, Some(CutSpec("k", cut.typeName, cut.ranges)))),
          List(StageInput(0, 1, 0)),
          List(1)
        ),
        Stage(2, 2, 1, List(StageOp(2, OpMode.Whole)), Nil, List(StageInput(1, 2, 0)), Nil)
      ),
      List(
        Exchange(0, ExchangeKind.Range, 0, List(ExchangeKey(0, "BIGINT")), 2, List(1), Some(cut)),
        Exchange(1, ExchangeKind.Gather, 1, Nil, 1, List(2))
      ),
      2,
      Nil
    )
    StageGraph.check(g) shouldBe None
    val s = Schedule(g, 2)
    s.pins(1) shouldBe Vector(Some(Schedule.owner(0, 2)), Some(Schedule.owner(1, 2)))
    s.receivers(0) shouldBe List(0, 1).groupBy(Schedule.owner(_, 2)).toList.sortBy(_._1)
  }

  "RunNode.address" should "bracket an IPv6 host" in {
    RunNode.address("10.0.0.1", 21901) shouldBe "10.0.0.1:21901"
    RunNode.address("fd00::3", 21901) shouldBe "[fd00::3]:21901"
    RunNode.address("node-1.pool.svc", 9) shouldBe "node-1.pool.svc:9"
  }

object ScheduleSpec:

  /** Plan 3's checked-in stage graph of TPC-H query `name` (`q01`, ...). */
  def golden(name: String): StageGraph =
    val dir  = Paths.get("native/qod-node/tests/golden/stage-sql")
    val file = Option(dir.resolve(s"$name.graph"))
      .filter(Files.exists(_))
      .getOrElse(dir.resolve(s"${name.toUpperCase}.graph"))
    val text = Files.readAllLines(file).stream().filter(_.startsWith("graph ")).findFirst().get
    StageGraph.parse(text.drop(6)).fold(e => throw new IllegalStateException(e), identity)
