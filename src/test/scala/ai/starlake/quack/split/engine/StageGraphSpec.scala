package ai.starlake.quack.split.engine

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

/** The stage graph format (version 3): its JSON and the rules every graph keeps. */
class StageGraphSpec extends AnyFlatSpec with Matchers:

  private val ranges =
    Vector(RangeSpec(None, Some("100"), true), RangeSpec(Some("100"), None, false))

  /** A two-task scan and partial aggregate hashed into two partitions, a final aggregate per
    * partition, and the final stage gathering its rows.
    */
  private val graph = StageGraph(
    List(
      Stage(
        0,
        1,
        2,
        List(StageOp(0, OpMode.Whole), StageOp(1, OpMode.Partial)),
        List(StageRead(0, Some(CutSpec("k", "BIGINT", ranges)))),
        Nil,
        List(0)
      ),
      Stage(1, 1, 2, List(StageOp(1, OpMode.Final)), Nil, List(StageInput(0, 1, 0)), List(1)),
      Stage(2, 2, 1, List(StageOp(2, OpMode.Whole)), Nil, List(StageInput(1, 2, 0)), Nil)
    ),
    List(
      Exchange(0, ExchangeKind.Hash, 0, List(ExchangeKey(3, "BIGINT")), 2, List(1)),
      Exchange(1, ExchangeKind.Gather, 1, Nil, 1, List(2))
    ),
    2,
    Nil
  )

  private val golden =
    """{"exchanges":[{"cut":null,"from":0,"id":0,"keys":[{"col":3,"type":"BIGINT"}],"kind":"hash","partitions":2,"readers":[1]},{"cut":null,"from":1,"id":1,"keys":[],"kind":"gather","partitions":1,"readers":[2]}],"final":2,"shared":[],"stages":[{"id":0,"inputs":[],"ops":[{"mode":"whole","op":0},{"mode":"partial","op":1}],"outputs":[0],"reads":[{"cut":{"column":"k","ranges":[{"hi":"100","lo":null,"nulls":true},{"hi":null,"lo":"100","nulls":false}],"type":"BIGINT"},"keep":[],"op":0}],"root":1,"tasks":2},{"id":1,"inputs":[{"exchange":0,"op":1,"slot":0}],"ops":[{"mode":"final","op":1}],"outputs":[1],"reads":[],"root":1,"tasks":2},{"id":2,"inputs":[{"exchange":1,"op":2,"slot":0}],"ops":[{"mode":"whole","op":2}],"outputs":[],"reads":[],"root":2,"tasks":1}],"v":3}"""

  "StageGraph.json" should "write the format's keys, sorted, and read back the same graph" in:
    val text = StageGraph.json(graph)
    text should startWith(
      """{"exchanges":[{"cut":null,"from":0,"id":0,"keys":[{"col":3,"type":"BIGINT"}],"kind":"hash""""
    )
    text should include(""""cut":{"column":"k","ranges":[{"hi":"100","lo":null,"nulls":true}""")
    text should include(""""final":2""")
    text should include(""""shared":[]""")
    text should include(""""v":3""")
    StageGraph.parse(text) shouldBe Right(graph)

  it should "write the shares it runs and read them back" in:
    val shared = graph.copy(shared = List(0, 2))
    val text   = StageGraph.json(shared)
    text should include(""""final":2,"shared":[0,2],"stages":""")
    StageGraph.parse(text) shouldBe Right(shared)
    StageGraph.check(shared) shouldBe None

  it should "pin every key and value of the format" in:
    StageGraph.json(graph) shouldBe golden

  it should "refuse another version" in:
    StageGraph.parse(StageGraph.json(graph).replace(""""v":3""", """"v":2""")).isLeft shouldBe true

  it should "refuse a graph with no shared member" in:
    StageGraph.parse(StageGraph.json(graph).replace(""""shared":[],""", "")).isLeft shouldBe true

  "StageGraph.json" should "write a read's keeps, a range or none, and read them back" in:
    val kept = graph.copy(stages =
      graph.stages.updated(
        0,
        graph
          .stages(0)
          .copy(reads =
            List(
              StageRead(
                0,
                Some(CutSpec("k", "BIGINT", ranges)),
                List(
                  KeepSpec("d", "DATE", Some("2000-01-01"), Some("2000-12-31")),
                  KeepSpec("k", "BIGINT", None, None)
                )
              )
            )
          )
      )
    )
    val text = StageGraph.json(kept)
    text should include(
      """"keep":[{"column":"d","hi":"2000-12-31","lo":"2000-01-01","type":"DATE"},{"column":"k","hi":null,"lo":null,"type":"BIGINT"}],"op":0"""
    )
    StageGraph.parse(text) shouldBe Right(kept)
    StageGraph.check(kept) shouldBe None

  "StageGraph.check" should "refuse a keep with one bound, and more keeps than a read takes" in:
    def keeping(keep: List[KeepSpec]) =
      graph.copy(stages =
        graph.stages.updated(
          0,
          graph.stages(0).copy(reads = List(graph.stages(0).reads.head.copy(keep = keep)))
        )
      )
    StageGraph.check(keeping(List(KeepSpec("k", "BIGINT", Some("1"), None)))) shouldBe
      Some("stage 0 keeps get 0 to a range with one bound")
    StageGraph.check(
      keeping(List.fill(StageGraph.MaxKeeps + 1)(KeepSpec("k", "BIGINT", None, None)))
    ) shouldBe
      Some("stage 0 keeps get 0 to more than 8 ranges")

  "StageGraph.check" should "accept a graph keeping every rule" in:
    StageGraph.check(graph) shouldBe None

  it should "refuse shares that are not sorted, distinct ids" in:
    StageGraph.check(graph.copy(shared = List(2, 0))).get should include("shared")
    StageGraph.check(graph.copy(shared = List(0, 0))).get should include("shared")
    StageGraph.check(graph.copy(shared = List(-1))).get should include("shared")

  it should "refuse a share id past the most a statement offers, as qod-node does" in:
    // qod-node reads share ids below kMaxShareGroups only (stage_sql.cpp, ReadShared).
    StageGraph.MaxShares shouldBe 8
    StageGraph.check(graph.copy(shared = List(0, StageGraph.MaxShares - 1))) shouldBe None
    StageGraph.check(graph.copy(shared = List(0, StageGraph.MaxShares))) shouldBe
      Some("the shared ids are not all below 8")

  it should "refuse a graph of one stage and a final stage that is not the last, as qod-node does" in:
    // qod-node reads no graph of fewer than two stages, nor one whose final stage is not the last
    // (stage_sql.cpp, ReadStageGraph).
    val one = StageGraph(
      List(Stage(0, 0, 1, List(StageOp(0, OpMode.Whole)), List(StageRead(0, None)), Nil, Nil)),
      Nil,
      0,
      Nil
    )
    StageGraph.check(one) shouldBe Some("a graph of fewer than two stages")
    StageGraph.check(one.copy(stages = Nil)) shouldBe Some("a graph of fewer than two stages")
    StageGraph.check(graph.copy(finalStage = 1)) shouldBe Some("the final stage is not the last")

  it should "refuse a final stage of several tasks" in:
    val bad = graph.copy(stages = graph.stages.updated(2, graph.stages(2).copy(tasks = 2)))
    StageGraph.check(bad) shouldBe Some("the final stage has more than one task")

  it should "refuse a cut whose ranges are not the stage's tasks" in:
    val read = StageRead(0, Some(CutSpec("k", "BIGINT", ranges.take(1))))
    val bad = graph.copy(stages = graph.stages.updated(0, graph.stages(0).copy(reads = List(read))))
    StageGraph.check(bad) shouldBe Some(
      "stage 0 cuts get 0 into ranges that are not 2 contiguous ranges"
    )

  it should "refuse a hash exchange whose reader does not run one task per partition" in:
    val bad = graph.copy(stages = graph.stages.updated(1, graph.stages(1).copy(tasks = 3)))
    StageGraph.check(bad) shouldBe Some(
      "hash exchange 0 has a reader whose task count is not its partitions"
    )

  it should "refuse an exchange read by a stage it does not list" in:
    val bad =
      graph.copy(exchanges = graph.exchanges.updated(1, graph.exchanges(1).copy(readers = Nil)))
    StageGraph.check(bad) shouldBe Some("stage 2 reads exchange 1 without being its reader")

  it should "refuse a stage that feeds nothing before the final one" in:
    val bad = graph.copy(stages = graph.stages.updated(1, graph.stages(1).copy(outputs = Nil)))
    StageGraph.check(bad) shouldBe Some("stage 1 feeds no exchange")

  private def withRanges(rs: Vector[RangeSpec]): StageGraph =
    val read = StageRead(0, Some(CutSpec("k", "BIGINT", rs)))
    graph.copy(stages = graph.stages.updated(0, graph.stages(0).copy(reads = List(read))))

  private val badRanges = Some("stage 0 cuts get 0 into ranges that are not 2 contiguous ranges")

  it should "refuse a first range with a lower bound" in:
    val bad = withRanges(Vector(RangeSpec(Some("0"), Some("100"), true), ranges(1)))
    StageGraph.check(bad) shouldBe badRanges

  it should "refuse a first range without the NULLs" in:
    val bad = withRanges(Vector(RangeSpec(None, Some("100"), false), ranges(1)))
    StageGraph.check(bad) shouldBe badRanges

  it should "refuse a last range with an upper bound" in:
    val bad = withRanges(Vector(ranges(0), RangeSpec(Some("100"), Some("200"), false)))
    StageGraph.check(bad) shouldBe badRanges

  it should "refuse a later range holding the NULLs" in:
    val bad = withRanges(Vector(ranges(0), RangeSpec(Some("100"), None, true)))
    StageGraph.check(bad) shouldBe badRanges

  it should "refuse ranges that do not meet" in:
    val bad = withRanges(Vector(ranges(0), RangeSpec(Some("101"), None, false)))
    StageGraph.check(bad) shouldBe badRanges

  it should "refuse a read of a get outside the stage's operators" in:
    val read = StageRead(5, None)
    val bad = graph.copy(stages = graph.stages.updated(0, graph.stages(0).copy(reads = List(read))))
    StageGraph.check(bad) shouldBe Some("stage 0 reads get 5 outside its operators")

  it should "refuse an input to an operator outside the stage's operators" in:
    val bad = graph.copy(stages =
      graph.stages.updated(1, graph.stages(1).copy(inputs = List(StageInput(0, 7, 0))))
    )
    StageGraph.check(bad) shouldBe Some(
      "stage 1 feeds an input to operator 7 outside its operators"
    )

  private val neither = (op: Int) =>
    Some(s"operator $op runs neither once whole nor as a partial and a later final")

  it should "refuse an operator run whole in two stages" in:
    val s0  = graph.stages(0).copy(ops = graph.stages(0).ops :+ StageOp(2, OpMode.Whole))
    val bad = graph.copy(stages = graph.stages.updated(0, s0))
    StageGraph.check(bad) shouldBe neither(2)

  it should "refuse a partial with no final" in:
    val s1 = graph
      .stages(1)
      .copy(root = 3, ops = List(StageOp(3, OpMode.Whole)), inputs = List(StageInput(0, 3, 0)))
    val bad = graph.copy(stages = graph.stages.updated(1, s1))
    StageGraph.check(bad) shouldBe neither(1)

  it should "refuse a final in a stage before its partial" in:
    val s0  = graph.stages(0).copy(ops = List(StageOp(0, OpMode.Whole), StageOp(1, OpMode.Final)))
    val s1  = graph.stages(1).copy(ops = List(StageOp(1, OpMode.Partial)))
    val bad = graph.copy(stages = graph.stages.updated(0, s0).updated(1, s1))
    StageGraph.check(bad) shouldBe neither(1)

  it should "refuse a whole and a final of one operator" in:
    val s0  = graph.stages(0).copy(ops = List(StageOp(0, OpMode.Whole), StageOp(1, OpMode.Whole)))
    val bad = graph.copy(stages = graph.stages.updated(0, s0))
    StageGraph.check(bad) shouldBe neither(1)

  it should "refuse a broadcast whose readers all run one task" in:
    val bad = graph.copy(exchanges =
      graph.exchanges.updated(1, graph.exchanges(1).copy(kind = ExchangeKind.Broadcast))
    )
    StageGraph.check(bad) shouldBe Some(
      "broadcast exchange 1 has only one-task readers, which a gather serves"
    )

  /** A one-task scan (stage 0) broadcast to `readers`: stage 1, of two tasks, which gathers into
    * the final stage, and the final stage itself when `readers` lists it.
    */
  private def broadcastGraph(readers: List[Int]): StageGraph =
    StageGraph(
      List(
        Stage(0, 0, 1, List(StageOp(0, OpMode.Whole)), Nil, Nil, List(0)),
        Stage(
          1,
          1,
          2,
          List(StageOp(1, OpMode.Whole)),
          Nil,
          List(StageInput(0, 1, 0)),
          List(1)
        ),
        Stage(
          2,
          2,
          1,
          List(StageOp(2, OpMode.Whole)),
          Nil,
          List(StageInput(1, 2, 0)) ++ (if readers.contains(2) then List(StageInput(0, 2, 1))
                                        else Nil),
          Nil
        )
      ),
      List(
        Exchange(0, ExchangeKind.Broadcast, 0, Nil, 1, readers),
        Exchange(1, ExchangeKind.Gather, 1, Nil, 1, List(2))
      ),
      2,
      Nil
    )

  it should "accept a broadcast read by a stage of two tasks" in:
    StageGraph.check(broadcastGraph(List(1))) shouldBe None

  it should "accept a broadcast read by a two-task and a one-task stage" in:
    StageGraph.check(broadcastGraph(List(1, 2))) shouldBe None

  it should "refuse interior range bounds that are missing" in:
    val bad = withRanges(Vector(RangeSpec(None, None, true), RangeSpec(None, None, false)))
    StageGraph.check(bad) shouldBe badRanges

  it should "refuse a lone final" in:
    val s0  = graph.stages(0).copy(root = 0, ops = List(StageOp(0, OpMode.Whole)))
    val bad = graph.copy(stages = graph.stages.updated(0, s0))
    StageGraph.check(bad) shouldBe neither(1)

  it should "refuse a partial in two stages" in:
    val s1  = graph.stages(1).copy(ops = List(StageOp(1, OpMode.Partial)))
    val bad = graph.copy(stages = graph.stages.updated(1, s1))
    StageGraph.check(bad) shouldBe neither(1)

  private val TwoRanges =
    Vector(RangeSpec(None, Some("5"), nulls = true), RangeSpec(Some("5"), None, nulls = false))

  /** Stage 0 reads get 0 whole in one task and moves it by range into stage 1's two tasks, which
    * read get 3 cut on the same ranges (`reads`) and gather into the final stage.
    */
  private def ranged(
      change: Exchange => Exchange = identity,
      reads: List[StageRead] = List(StageRead(3, Some(CutSpec("k", "BIGINT", TwoRanges))))
  ): StageGraph =
    val cut = ExchangeCut("BIGINT", TwoRanges)
    StageGraph(
      List(
        Stage(0, 0, 1, List(StageOp(0, OpMode.Whole)), List(StageRead(0, None)), Nil, List(0)),
        Stage(
          1,
          1,
          2,
          List(StageOp(1, OpMode.Whole), StageOp(3, OpMode.Whole)),
          reads,
          List(StageInput(0, 1, 0)),
          List(1)
        ),
        Stage(2, 2, 1, List(StageOp(2, OpMode.Whole)), Nil, List(StageInput(1, 2, 0)), Nil)
      ),
      List(
        change(
          Exchange(0, ExchangeKind.Range, 0, List(ExchangeKey(0, "BIGINT")), 2, List(1), Some(cut))
        ),
        Exchange(1, ExchangeKind.Gather, 1, Nil, 1, List(2))
      ),
      2,
      Nil
    )

  "a range exchange" should "keep the format's rules and round-trip with its cut" in:
    StageGraph.check(ranged()) shouldBe None
    StageGraph.parse(StageGraph.json(ranged())) shouldBe Right(ranged())
    StageGraph.json(ranged()) should include(
      """"cut":{"ranges":[{"hi":"5","lo":null,"nulls":true},{"hi":null,"lo":"5","nulls":false}],"type":"BIGINT"}"""
    )
    StageGraph.json(ranged()) should include(""""cut":null""")

  it should "be refused without one key, a cut, its partitions' ranges or the key's type" in:
    StageGraph.check(ranged(_.copy(cut = None))).get should include("has not one key and a cut")
    StageGraph.check(ranged(e => e.copy(keys = e.keys ++ e.keys))).get should include(
      "has not one key and a cut"
    )
    StageGraph
      .check(ranged(e => e.copy(cut = e.cut.map(c => c.copy(ranges = c.ranges.take(1))))))
      .get should include("ranges that are not its 2 partitions' contiguous ranges")
    StageGraph
      .check(ranged(e => e.copy(keys = List(ExchangeKey(0, "INTEGER")))))
      .get should include("keys a type other than its cut's")

  it should "be refused when a reader holds no cut read on its ranges" in:
    val refused = "range exchange 0 reader stage 1 has no cut read on its ranges"
    StageGraph.check(ranged(reads = Nil)) shouldBe Some(refused)
    StageGraph.check(ranged(reads = List(StageRead(3, None)))) shouldBe Some(refused)
    // Another bound, and another type.
    val moved = TwoRanges
      .updated(0, TwoRanges(0).copy(hi = Some("6")))
      .updated(1, TwoRanges(1).copy(lo = Some("6")))
    StageGraph.check(
      ranged(reads = List(StageRead(3, Some(CutSpec("k", "BIGINT", moved)))))
    ) shouldBe
      Some(refused)
    StageGraph.check(
      ranged(reads = List(StageRead(3, Some(CutSpec("k", "INTEGER", TwoRanges)))))
    ) shouldBe Some(refused)
    // Another count: three ranges in a stage of two tasks are refused as the read's own cut.
    val three = Vector(
      RangeSpec(None, Some("3"), nulls = true),
      RangeSpec(Some("3"), Some("5"), nulls = false),
      RangeSpec(Some("5"), None, nulls = false)
    )
    StageGraph
      .check(ranged(reads = List(StageRead(3, Some(CutSpec("k", "BIGINT", three))))))
      .get should include("stage 1 cuts get 3 into ranges that are not 2 contiguous ranges")

  "an exchange that does not range" should "be refused a cut" in:
    val cut = ExchangeCut("BIGINT", Vector(RangeSpec(None, None, nulls = true)))
    val g   = ranged()
    StageGraph
      .check(g.copy(exchanges = g.exchanges.updated(1, g.exchanges(1).copy(cut = Some(cut)))))
      .get should include("gather exchange 1 has a cut")
