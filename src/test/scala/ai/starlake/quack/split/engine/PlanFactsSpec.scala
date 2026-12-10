package ai.starlake.quack.split.engine

import io.circe.Json
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

/** Plan facts v2 as the planner reads them: every TPC-H golden decodes and keeps the format's
  * invariants; a refusal reads as its code; a document breaking an invariant is unreadable.
  */
class PlanFactsSpec extends AnyFlatSpec with Matchers:

  "PlanFacts.read" should "read all 22 TPC-H goldens" in:
    TpchFacts.Names.foreach { name =>
      val facts = TpchFacts.load(name)
      withClue(name) {
        facts.inStatement(facts.root) shouldBe true
        if facts.shares.isEmpty then facts.root shouldBe facts.operators.size - 1
      }
    }

  it should "read Q5's six gets and its joins" in:
    val facts = TpchFacts.load("q05")
    facts.gets.map(_.body.asInstanceOf[OpBody.Get].table).toSet shouldBe
      Set("lineitem", "orders", "customer", "supplier", "nation", "region")
    facts.op(5).body shouldBe OpBody.Join(
      "inner",
      List(
        Condition(
          "=",
          Some(FactKey.Col(9, None)),
          Some(FactKey.Col(11, None)),
          Some("INTEGER"),
          Nil
        )
      ),
      None,
      false
    )
    facts.op(0).estimate shouldBe 60000L

  it should "find the materialized CTE a reference reads" in:
    val facts = TpchFacts.load("q17")
    val ref   = facts.operators.find(_.body.isInstanceOf[OpBody.CteRef]).get
    val id    = ref.body.asInstanceOf[OpBody.CteRef].cteId
    facts.cteOf(id).map(_.body) shouldBe Some(OpBody.MaterializedCte(id))

  it should "read Q16's null-aware mark join and its count of distinct values" in:
    val facts = TpchFacts.load("q16")
    facts.op(6).body shouldBe OpBody.Join(
      "mark",
      List(
        Condition("=", Some(FactKey.Col(1, None)), Some(FactKey.Col(7, None)), Some("BIGINT"), Nil)
      ),
      Some(8),
      true
    )
    facts.op(8).body shouldBe OpBody.Aggregate(
      List(
        GroupKey(9, FactKey.Col(3, None)),
        GroupKey(10, FactKey.Col(4, None)),
        GroupKey(11, FactKey.Col(5, None))
      ),
      List(AggregateCall(12, "count", true, false, false, List(FactKey.Col(1, None)))),
      List(List(0, 1, 2)),
      Nil
    )

  it should "read Q17's key cast to DOUBLE" in:
    TpchFacts.load("q17").op(13).body shouldBe OpBody.Join(
      "inner",
      List(
        Condition(
          "<",
          Some(FactKey.Col(10, Some("DOUBLE"))),
          Some(FactKey.Col(22, None)),
          Some("DOUBLE"),
          Nil
        ),
        Condition(
          "not_distinct",
          Some(FactKey.Col(12, None)),
          Some(FactKey.Col(23, None)),
          Some("BIGINT"),
          Nil
        )
      ),
      None,
      false
    )

  it should "read all 22 TPC-H goldens from their text, inside the nesting bound" in:
    TpchFacts.Names.foreach { name =>
      withClue(name) {
        PlanFacts.read(TpchFacts.document(name, 1).noSpaces) match
          case Right(FactsAnswer.Described(_)) => succeed
          case other                           => fail(s"not described: $other")
      }
    }

  /** What `f` gave or threw (a StackOverflowError included). */
  private def caught[A](f: => A): Either[Throwable, A] =
    try Right(f)
    catch case e: Throwable => Left(e)

  it should "refuse text nested past the bound before parsing it, and never print a value it refuses" in:
    val deep = 50000
    caught(
      PlanFacts.read(s"""{"v":${PlanFacts.Version},"refusal":""" + "[" * deep + "]" * deep + "}")
    ) shouldBe
      Right(Left(s"the facts nest deeper than ${PlanFacts.MaxNesting} levels"))
    // The same value as a document: refused by its path and the type expected there, never by
    // the value, whose printing would recurse once per level.
    val nested = (1 to deep).foldLeft(Json.arr())((inner, _) => Json.arr(inner))
    caught(
      PlanFacts.read(Json.obj("v" -> Json.fromInt(PlanFacts.Version), "refusal" -> nested))
    ) shouldBe
      Right(Left("DecodingFailure at .refusal: expected string"))

  it should "count only the brackets a JSON parser would" in:
    val max = PlanFacts.MaxNesting
    PlanFacts.nestsTooDeep("[" * max + "]" * max) shouldBe false
    PlanFacts.nestsTooDeep("[" * (max + 1) + "]" * (max + 1)) shouldBe true
    // Brackets inside a string, after an escaped quote, open nothing.
    PlanFacts.nestsTooDeep("[\"\\\"" + "[" * (max + 1) + "\"]") shouldBe false
    // A closer with nothing open banks nothing.
    PlanFacts.nestsTooDeep("]" * 10 + "[" * (max + 1)) shouldBe true

  it should "read a refusal as its code" in:
    PlanFacts.read(s"""{"v":${PlanFacts.Version},"refusal":"writes","hash":""}""") shouldBe
      Right(FactsAnswer.Refused("writes"))

  it should "refuse another version" in:
    PlanFacts.read("""{"v":1,"refusal":""}""") shouldBe Left(
      s"DecodingFailure at : plan facts version 1, expected ${PlanFacts.Version}"
    )

  it should "refuse facts whose root is not the last operator" in:
    val doc = TpchFacts.document("q06", 1)
    PlanFacts.read(doc.deepMerge(Json.obj("root" -> Json.fromInt(0)))) shouldBe
      Left("root 0 is not the last operator")

  it should "refuse an operator type outside the closed list" in:
    val doc = TpchFacts.document("q06", 1)
    val ops = doc.hcursor.downField("operators").as[List[Json]].toOption.get
    val bad = ops.head.deepMerge(Json.obj("type" -> Json.fromString("pivot")))
    PlanFacts
      .read(doc.deepMerge(Json.obj("operators" -> Json.arr((bad :: ops.tail)*)))) shouldBe
      Left("DecodingFailure at .operators[0]: unknown operator type pivot")

  // Hand-written documents, one per shape the TPC-H goldens do not hold. The member names and
  // value shapes are plan_facts.cpp's.

  private def s(v: String): Json                                      = Json.fromString(v)
  private def i(v: Int): Json                                         = Json.fromInt(v)
  private def b(v: Boolean): Json                                     = Json.fromBoolean(v)
  private def col(id: Int, tpe: String, extra: (String, Json)*): Json =
    Json.obj(("id" -> i(id)) +: ("type" -> s(tpe)) +: extra*)
  private def op(
      id: Int,
      tpe: String,
      children: List[Int],
      output: List[Int],
      extra: (String, Json)*
  ): Json =
    Json.obj(
      ("id"         -> i(id)) +: ("type"                          -> s(tpe)) +:
        ("children" -> Json.arr(children.map(i)*)) +: ("estimate" -> i(10)) +:
        ("output"   -> Json.arr(output.map(i)*)) +: extra*
    )
  private def key(c: Int): Json        = Json.obj("col" -> i(c))
  private def eq(l: Int, r: Int): Json =
    Json.obj("op" -> s("="), "left" -> key(l), "right" -> key(r), "hashType" -> s("INTEGER"))

  /** A described document over `ops` and `columns` whose result is column 0, its root `root` (the
    * last operator when -1) and its `shares` (none by default).
    */
  private def doc(
      ops: List[Json],
      columns: List[Json],
      clock: Option[Json] = None,
      root: Int = -1,
      shares: Json = Json.arr()
  ): Json =
    Json.obj(
      ("v"           -> i(PlanFacts.Version)) +: ("refusal" -> s("")) +:
        ("root"      -> i(if root == -1 then ops.size - 1 else root)) +:
        ("operators" -> Json.arr(ops*)) +: ("columns"       -> Json.arr(columns*)) +:
        ("schema"    -> Json.arr(Json.obj("name" -> s("a"), "type" -> s("INTEGER")))) +:
        ("result"    -> Json.arr(i(0))) +: ("hash"          -> s("")) +: ("shares" -> shares) +:
        clock.map("clock" -> _).toList*
    )

  private def described(json: Json): PlanFacts =
    PlanFacts.read(json) match
      case Right(FactsAnswer.Described(facts)) => facts
      case other                               => fail(s"not described: $other")

  private val Ints = List(col(0, "INTEGER"))

  it should "read a set operation of three children" in:
    val facts = described(
      doc(
        List(
          op(0, "dummy_scan", Nil, List(0)),
          op(1, "dummy_scan", Nil, List(0)),
          op(2, "dummy_scan", Nil, List(0)),
          op(3, "set_operation", List(0, 1, 2), List(0), "setOp" -> s("union"), "all" -> b(true))
        ),
        Ints
      )
    )
    facts.op(3).children shouldBe List(0, 1, 2)
    facts.op(3).body shouldBe OpBody.SetOperation("union", true)

  it should "refuse a set operation of one child" in:
    PlanFacts.read(
      doc(
        List(
          op(0, "dummy_scan", Nil, List(0)),
          op(1, "set_operation", List(0), List(0), "setOp" -> s("union"), "all" -> b(false))
        ),
        Ints
      )
    ) shouldBe Left("operator 1 has 1 children")

  it should "refuse a join of three children" in:
    PlanFacts.read(
      doc(
        List(
          op(0, "dummy_scan", Nil, List(0)),
          op(1, "dummy_scan", Nil, List(0)),
          op(2, "dummy_scan", Nil, List(0)),
          op(3, "cross_product", List(0, 1, 2), List(0))
        ),
        Ints
      )
    ) shouldBe Left("operator 3 has 3 children")

  it should "refuse a column that comes from itself or from a column after it" in:
    val scan = List(op(0, "dummy_scan", Nil, List(0, 1, 2)))
    PlanFacts.read(
      doc(scan, List(col(0, "INTEGER"), col(1, "INTEGER", "from" -> i(1)), col(2, "INTEGER")))
    ) shouldBe Left("column 1 comes from a column not before it")
    // Two columns, each from the other: a loop the lineage walk would never leave.
    PlanFacts.read(
      doc(
        scan,
        List(
          col(0, "INTEGER"),
          col(1, "INTEGER", "from" -> i(2)),
          col(2, "INTEGER", "from" -> i(1))
        )
      )
    ) shouldBe Left("column 1 comes from a column not before it")
    described(
      doc(scan, List(col(0, "INTEGER"), col(1, "INTEGER", "from" -> i(0)), col(2, "INTEGER")))
    ).column(1).from shouldBe Some(0)

  it should "read a projection column merging two of its child's columns, and refuse any other merge (format 6)" in:
    // A dummy scan of columns 0 and 1 (INTEGER) and 2 (BIGINT), then a projection of column 3.
    def merging(
        merge: List[Int],
        tpe: String = "INTEGER",
        childOutputs: List[Int] = List(0, 1, 2)
    ): Json =
      doc(
        List(op(0, "dummy_scan", Nil, childOutputs), op(1, "projection", List(0), List(3))),
        List(
          col(0, "INTEGER"),
          col(1, "INTEGER"),
          col(2, "BIGINT"),
          col(3, tpe, "merge" -> Json.arr(merge.map(i)*))
        )
      )
    described(merging(List(0, 1))).column(3).merge shouldBe List(0, 1)
    described(merging(List(1, 0))).column(3).merge shouldBe List(1, 0)
    described(doc(List(op(0, "dummy_scan", Nil, List(0))), Ints)).column(0).merge shouldBe Nil
    val refused =
      "column 3 merges other than two columns its projection's child outputs, before it and of its type"
    PlanFacts.read(merging(List(0, 2))) shouldBe Left(refused)
    PlanFacts.read(merging(List(0, 1), tpe = "BIGINT")) shouldBe Left(refused)
    PlanFacts.read(merging(List(0, 0))) shouldBe Left(refused)
    PlanFacts.read(merging(List(0))) shouldBe Left(refused)
    PlanFacts.read(merging(List(0, 1), childOutputs = List(0, 2))) shouldBe Left(refused)
    // On a column no projection outputs.
    PlanFacts.read(
      doc(
        List(op(0, "dummy_scan", Nil, List(0, 1, 2))),
        List(
          col(0, "INTEGER"),
          col(1, "INTEGER"),
          col(2, "INTEGER", "merge" -> Json.arr(i(0), i(1)))
        )
      )
    ) shouldBe Left(
      "column 2 merges other than two columns its projection's child outputs, before it and of its type"
    )
    // Naming a column after it.
    PlanFacts.read(
      doc(
        List(op(0, "dummy_scan", Nil, List(0, 2)), op(1, "projection", List(0), List(1))),
        List(
          col(0, "INTEGER"),
          col(1, "INTEGER", "merge" -> Json.arr(i(0), i(2))),
          col(2, "INTEGER")
        )
      )
    ) shouldBe Left(
      "column 1 merges other than two columns its projection's child outputs, before it and of its type"
    )

  it should "refuse a CTE reference numbered before its CTE's definition" in:
    def cte(defined: Int, ref: Int): Json =
      doc(
        List(
          if ref == 0 then op(0, "cte_ref", Nil, List(0), "cteId" -> i(0))
          else op(0, "dummy_scan", Nil, List(1)),
          if ref == 1 then op(1, "cte_ref", Nil, List(0), "cteId" -> i(0))
          else op(1, "dummy_scan", Nil, List(1)),
          op(2, "materialized_cte", List(defined, ref), List(0), "cteId" -> i(0))
        ),
        List(col(0, "INTEGER"), col(1, "INTEGER"))
      )
    PlanFacts.read(cte(defined = 1, ref = 0)) shouldBe
      Left("cte_ref 0 comes before the definition of CTE 0")
    described(cte(defined = 0, ref = 1)).op(1).body shouldBe OpBody.CteRef(0)

  it should "read a get, a window, a distinct and two limits" in:
    val facts = described(
      doc(
        List(
          op(
            0,
            "get",
            Nil,
            List(0, 1, 2),
            "catalog" -> s("lake"),
            "schema"  -> s("main"),
            "table"   -> s("t"),
            "kind"    -> s("ducklake"),
            "masked"  -> Json.arr(),
            "filters" -> Json.arr(
              Json.obj(
                "column" -> s("a"),
                "op"     -> s("in"),
                "type"   -> s("INTEGER"),
                "values" -> Json.arr(s("1"), s("2"), s("3"))
              )
            ),
            "keys"        -> Json.arr(s("a")),
            "rowFiltered" -> b(false)
          ),
          op(
            1,
            "window",
            List(0),
            List(0, 1, 2, 3),
            "windows" -> Json.arr(
              Json.obj(
                "column"     -> i(3),
                "function"   -> s("row_number"),
                "partitions" -> Json.arr(key(0)),
                "orders"     -> Json.arr(
                  Json.obj("key" -> key(0), "order" -> s("DESCENDING"), "nulls" -> s("NULLS_LAST"))
                ),
                "distinct" -> b(false),
                "filter"   -> b(false)
              )
            )
          ),
          op(
            2,
            "distinct",
            List(1),
            List(0, 3),
            "distinctType" -> s("distinct_on"),
            "on"           -> Json.arr(key(0)),
            "orders"       -> Json.arr()
          ),
          op(3, "limit", List(2), List(0, 3), "limit" -> i(10), "offset"     -> Json.Null),
          op(4, "limit", List(3), List(0, 3), "limit" -> Json.Null, "offset" -> Json.Null)
        ),
        List(
          col(
            0,
            "INTEGER",
            "name"   -> s("a"),
            "source" -> Json.obj("op" -> i(0), "column" -> s("a"))
          ),
          col(1, "BIGINT", "virtual" -> b(true)),
          col(2, "INTEGER", "name"   -> s("s"), "partial" -> b(true)),
          col(3, "BIGINT")
        )
      )
    )
    facts.op(0).body shouldBe OpBody.Get(
      "lake",
      "main",
      "t",
      "ducklake",
      Nil,
      List(GetFilter("a", "in", "INTEGER", List("1", "2", "3"))),
      List("a"),
      false
    )
    facts.column(1) shouldBe FactColumn(1, "BIGINT", None, true, false, None, None)
    facts.column(2) shouldBe FactColumn(2, "INTEGER", Some("s"), false, true, None, None)
    facts.op(1).body shouldBe OpBody.Window(
      List(
        WindowCall(
          3,
          "row_number",
          List(FactKey.Col(0, None)),
          List(FactOrder(FactKey.Col(0, None), "DESCENDING", "NULLS_LAST")),
          false,
          false
        )
      )
    )
    facts.op(2).body shouldBe OpBody.Distinct("distinct_on", List(FactKey.Col(0, None)), Nil)
    facts.op(3).body shouldBe OpBody.Limit(Some(10L), None)
    facts.op(4).body shouldBe OpBody.Limit(None, None)

  it should "read delim, any and cross joins, an empty result, a dummy scan and the clock" in:
    val facts = described(
      doc(
        List(
          op(0, "dummy_scan", Nil, List(0)),
          op(1, "delim_get", Nil, List(0), "delimId" -> i(7)),
          op(
            2,
            "delim_join",
            List(0, 1),
            List(0),
            "joinType"   -> s("inner"),
            "conditions" -> Json.arr(eq(0, 0)),
            "delimId"    -> i(7),
            "flipped"    -> b(true),
            "delimKeys"  -> Json.arr(key(0))
          ),
          op(3, "empty_result", Nil, List(0)),
          op(4, "any_join", List(2, 3), List(0), "joinType" -> s("left"), "cols" -> Json.arr(i(0))),
          op(5, "dummy_scan", Nil, List(0)),
          op(6, "cross_product", List(4, 5), List(0))
        ),
        Ints,
        Some(
          Json.obj(
            "start"    -> Json.fromLong(1796000000000000L),
            "timeZone" -> s("UTC"),
            "calendar" -> s("gregorian")
          )
        )
      )
    )
    facts.op(0).body shouldBe OpBody.DummyScan
    facts.op(1).body shouldBe OpBody.DelimGet(7)
    facts.op(2).body shouldBe OpBody.DelimJoin(
      "inner",
      List(
        Condition("=", Some(FactKey.Col(0, None)), Some(FactKey.Col(0, None)), Some("INTEGER"), Nil)
      ),
      7,
      true,
      List(FactKey.Col(0, None))
    )
    facts.op(3).body shouldBe OpBody.EmptyResult
    facts.op(4).body shouldBe OpBody.AnyJoin("left", List(0))
    facts.op(6).body shouldBe OpBody.CrossProduct
    facts.clock shouldBe Some(Clock(1796000000000000L, "UTC", "gregorian"))

  it should "read a plan past the depth bound as the refusal plan_too_deep" in:
    def chain(depth: Int): Json =
      doc(
        op(0, "dummy_scan", Nil, List(0)) ::
          (1 until depth).toList.map(id =>
            op(id, "filter", List(id - 1), List(0), "terms" -> Json.arr())
          ),
        Ints
      )
    described(chain(PlanFacts.MaxDepth)).operators.size shouldBe PlanFacts.MaxDepth
    PlanFacts.read(chain(PlanFacts.MaxDepth + 1)) shouldBe
      Right(FactsAnswer.Refused(PlanFacts.TooDeep))

  it should "read a filter's terms and a get's row filter (format 4)" in:
    val facts = described(
      doc(
        List(
          op(
            0,
            "get",
            Nil,
            List(0, 1),
            "catalog"     -> s("lake"),
            "schema"      -> s("main"),
            "table"       -> s("d"),
            "kind"        -> s("ducklake"),
            "masked"      -> Json.arr(),
            "filters"     -> Json.arr(),
            "keys"        -> Json.arr(),
            "rowFiltered" -> b(true)
          ),
          op(
            1,
            "filter",
            List(0),
            List(0, 1),
            "terms" -> Json.arr(
              Json.obj("col" -> i(1), "op" -> s("="), "type" -> s("INTEGER"), "value" -> s("2000")),
              Json.obj(
                "col"    -> i(1),
                "op"     -> s("in"),
                "type"   -> s("INTEGER"),
                "values" -> Json.arr(s("1999"), s("2000"))
              )
            )
          )
        ),
        List(
          col(
            0,
            "INTEGER",
            "name"   -> s("k"),
            "source" -> Json.obj("op" -> i(0), "column" -> s("k"))
          ),
          col(
            1,
            "INTEGER",
            "name"   -> s("y"),
            "source" -> Json.obj("op" -> i(0), "column" -> s("y"))
          )
        )
      )
    )
    facts.op(0).body shouldBe OpBody.Get("lake", "main", "d", "ducklake", Nil, Nil, Nil, true)
    facts.op(1).body shouldBe OpBody.Filter(
      List(
        FilterTerm(1, "=", "INTEGER", List("2000")),
        FilterTerm(1, "in", "INTEGER", List("1999", "2000"))
      )
    )

  it should "refuse a filter term on a column its child does not output, and a format 3 filter" in:
    def withTerm(column: Int): Json =
      doc(
        List(
          op(0, "dummy_scan", Nil, List(0)),
          op(
            1,
            "filter",
            List(0),
            List(0),
            "terms" -> Json.arr(
              Json
                .obj("col" -> i(column), "op" -> s("="), "type" -> s("INTEGER"), "value" -> s("1"))
            )
          )
        ),
        List(col(0, "INTEGER"), col(1, "INTEGER"))
      )
    described(withTerm(0)).op(1).body shouldBe OpBody.Filter(
      List(FilterTerm(0, "=", "INTEGER", List("1")))
    )
    PlanFacts.read(withTerm(1)).isLeft shouldBe true
    PlanFacts
      .read(doc(List(op(0, "dummy_scan", Nil, List(0)), op(1, "filter", List(0), List(0))), Ints))
      .isLeft shouldBe true

  /** Two scans of one column each (`left`, `right` their types) joined on `condition`. */
  private def joinOf(condition: Json, left: String = "INTEGER", right: String = "INTEGER"): Json =
    doc(
      List(
        op(0, "dummy_scan", Nil, List(0)),
        op(1, "dummy_scan", Nil, List(1)),
        op(
          2,
          "comparison_join",
          List(0, 1),
          List(0, 1),
          "joinType"   -> s("inner"),
          "conditions" -> Json.arr(condition)
        )
      ),
      List(col(0, left), col(1, right), col(2, "INTEGER"))
    )

  private val Untyped = Left("operator 2 has a key whose type is not its condition's hash type")
  private val Outside = Left(
    "operator 2 has a condition reading a column outside its children's output"
  )

  it should "refuse a key whose type is not its condition's hash type" in:
    described(joinOf(eq(0, 1))).op(2).body shouldBe a[OpBody.Join]
    // A cast to another type than the comparison's.
    val cast = Json.obj(
      "op"       -> s("="),
      "left"     -> Json.obj("col" -> i(0), "cast" -> s("BIGINT")),
      "right"    -> key(1),
      "hashType" -> s("INTEGER")
    )
    PlanFacts.read(joinOf(cast)) shouldBe Untyped
    // An uncast column of another type than the comparison's, on either side.
    PlanFacts.read(joinOf(eq(0, 1), right = "BIGINT")) shouldBe Untyped
    PlanFacts.read(joinOf(eq(0, 1), left = "BIGINT")) shouldBe Untyped

  it should "refuse a condition reading a column outside its children's output" in:
    // The left key reading the right child's column, the right key the left child's.
    PlanFacts.read(joinOf(eq(1, 1))) shouldBe Outside
    PlanFacts.read(joinOf(eq(0, 0))) shouldBe Outside
    // An expression reading a column neither child outputs.
    PlanFacts.read(joinOf(Json.obj("op" -> s("expr"), "cols" -> Json.arr(i(0), i(2))))) shouldBe
      Outside
    described(joinOf(Json.obj("op" -> s("expr"), "cols" -> Json.arr(i(0), i(1)))))
      .op(2)
      .body shouldBe OpBody.Join(
      "inner",
      List(Condition("expr", None, None, None, List(0, 1))),
      None,
      false
    )

  it should "refuse a set operation with an input of another width" in:
    PlanFacts.read(
      doc(
        List(
          op(0, "dummy_scan", Nil, List(0)),
          op(1, "dummy_scan", Nil, List(0, 1)),
          op(2, "set_operation", List(0, 1), List(0), "setOp" -> s("union"), "all" -> b(true))
        ),
        List(col(0, "INTEGER"), col(1, "INTEGER"))
      )
    ) shouldBe Left("set operation 2 has an input whose width is not its own")

  // A rollup of column 3 into column 0, counted into 1, GROUPING() into 2.
  private val RolledCols =
    List(col(0, "INTEGER"), col(1, "BIGINT"), col(2, "BIGINT"), col(3, "INTEGER"))
  private def rolledDoc(sets: Json, groupingCalls: Json): Json =
    doc(
      List(
        op(0, "dummy_scan", Nil, List(3)),
        op(
          1,
          "aggregate",
          List(0),
          List(0, 1, 2),
          "groups"     -> Json.arr(Json.obj("column" -> i(0), "key" -> key(3))),
          "aggregates" -> Json.arr(
            Json.obj(
              "column"   -> i(1),
              "function" -> s("count_star"),
              "distinct" -> b(false),
              "filter"   -> b(false),
              "orderBy"  -> b(false),
              "args"     -> Json.arr()
            )
          ),
          "sets"          -> sets,
          "groupingCalls" -> groupingCalls
        )
      ),
      RolledCols
    )
  private def ints(v: Int*): Json = Json.arr(v.map(i)*)

  it should "read a rollup's sets and GROUPING() calls" in:
    val facts = described(
      rolledDoc(
        Json.arr(ints(0), ints()),
        Json.arr(Json.obj("column" -> i(2), "groups" -> ints(0)))
      )
    )
    val body = facts.op(1).body.asInstanceOf[OpBody.Aggregate]
    body.sets shouldBe List(List(0), Nil)
    body.groupingCalls shouldBe List(GroupingCall(2, List(0)))
    body.rolled shouldBe true

  it should "read a plain aggregate as one set of every group" in:
    val plain = rolledDoc(Json.arr(), Json.arr()).hcursor
      .downField("operators")
      .downN(1)
      .withFocus(_.mapObject(_.remove("sets").remove("groupingCalls")))
      .top
      .get
    val body = described(plain).op(1).body.asInstanceOf[OpBody.Aggregate]
    body.sets shouldBe List(List(0))
    body.groupingCalls shouldBe Nil
    body.rolled shouldBe false

  it should "refuse a set or a GROUPING() call naming no group, and a GROUPING() column it does not output" in:
    PlanFacts.read(rolledDoc(Json.arr(ints(1)), Json.arr())).isLeft shouldBe true
    PlanFacts
      .read(
        rolledDoc(
          Json.arr(ints(0), ints()),
          Json.arr(Json.obj("column" -> i(2), "groups" -> ints(1)))
        )
      )
      .isLeft shouldBe true
    PlanFacts
      .read(
        rolledDoc(
          Json.arr(ints(0), ints()),
          Json.arr(Json.obj("column" -> i(3), "groups" -> ints(0)))
        )
      )
      .isLeft shouldBe true

  it should "refuse an aggregate listing no grouping set" in:
    PlanFacts.read(rolledDoc(Json.arr(), Json.arr())) shouldBe Left(
      "aggregate 1 has no grouping set"
    )

  it should "refuse a CTE id materialized twice" in:
    PlanFacts.read(
      doc(
        List(
          op(0, "dummy_scan", Nil, List(0)),
          op(1, "dummy_scan", Nil, List(0)),
          op(2, "materialized_cte", List(0, 1), List(0), "cteId" -> i(0)),
          op(3, "dummy_scan", Nil, List(0)),
          op(4, "materialized_cte", List(3, 2), List(0), "cteId" -> i(0))
        ),
        Ints
      )
    ) shouldBe Left("CTE 0 is materialized twice")

  /** Two ungrouped counts over `t`, each block an aggregate over a filter over a get, put together
    * by a union, and one share: a cover counting under both predicates, each compensation a
    * projection over a reference to it.
    */
  private def twoCounts(): (FactsBuilder, Node, Node, Node, List[Share]) =
    val b    = new FactsBuilder
    val cols = List("k" -> "BIGINT", "v" -> "BIGINT")
    val a1   =
      b.aggregate(b.filter(b.get("t", cols, 1000), 100), Nil, List(("count_star", None, false)), 1)
    val a2 =
      b.aggregate(b.filter(b.get("t", cols, 1000), 300), Nil, List(("count_star", None, false)), 1)
    val root  = b.setOperation("union", all = true, List(a1, a2), 2)
    val cover = b.aggregate(
      b.filter(b.get("t", cols, 1000), 400),
      Nil,
      List(("count_star", None, false), ("count_star", None, false)),
      1
    )
    val r1          = b.cteRef(0, cover)
    val (c1, from1) = b.compensation(r1, a1, List(Some(r1.cols(0))))
    val r2          = b.cteRef(0, cover)
    val (c2, from2) = b.compensation(r2, a2, List(Some(r2.cols(1))))
    val share       =
      Share(
        0,
        0,
        cover.op,
        List(ShareConsumer(a1.op, c1.op, from1), ShareConsumer(a2.op, c2.op, from2))
      )
    (b, root, a1, a2, List(share))

  it should "keep the format's rules with a share" in:
    val (b, root, _, _, shares) = twoCounts()
    val facts                   = b.buildShared(root, shares)
    facts.cteDefinition(0) shouldBe Some(shares.head.cover)
    facts.inStatement(root.op) shouldBe true
    facts.inStatement(shares.head.cover) shouldBe false

  it should "refuse a replacement that does not answer its consumer's columns" in:
    val (b, root, _, _, shares) = twoCounts()
    val wrong                   =
      shares.map(s => s.copy(consumers = s.consumers.map(c => c.copy(replacement = s.cover))))
    PlanFacts.check(b.uncheckedShared(root, wrong)).get should include("does not answer")

  it should "refuse a share operator nothing reaches" in:
    val (b, root, _, _, shares) = twoCounts()
    val dropped                 = shares.map(s => s.copy(consumers = s.consumers.take(1)))
    PlanFacts.check(b.uncheckedShared(root, dropped)).get should include(
      "not the child of exactly one"
    )

  it should "refuse a consumer inside another consumer" in:
    val (b, root, a1, _, shares) = twoCounts()
    val inner                    = a1.op - 1 // a1's filter
    val nested                   = shares.map(s =>
      s.copy(consumers =
        s.consumers :+ ShareConsumer(inner, s.consumers.head.replacement, List(None))
      )
    )
    PlanFacts.check(b.uncheckedShared(root, nested)).get should include("lies inside")

  it should "refuse a from column its replacement's child does not output" in:
    val (b, root, _, _, shares) = twoCounts()
    val off                     =
      shares.map(s => s.copy(consumers = s.consumers.map(c => c.copy(from = List(Some(0))))))
    PlanFacts.check(b.uncheckedShared(root, off)).get should include("copies a column")

  it should "read a v5 document's shares" in:
    val facts = described(
      doc(
        List(
          op(0, "dummy_scan", Nil, List(0)),
          op(1, "dummy_scan", Nil, List(1)),
          op(2, "cross_product", List(0, 1), List(0, 1)),
          op(3, "dummy_scan", Nil, List(2)),
          op(4, "cte_ref", Nil, List(3), "cteId" -> i(0)),
          op(5, "projection", List(4), List(0)),
          op(6, "cte_ref", Nil, List(4), "cteId" -> i(0)),
          op(7, "projection", List(6), List(1))
        ),
        (0 to 4).toList.map(col(_, "INTEGER")),
        root = 2,
        shares = Json.arr(
          Json.obj(
            "id"        -> i(0),
            "cteId"     -> i(0),
            "cover"     -> i(3),
            "consumers" -> Json.arr(
              Json.obj("op" -> i(0), "replacement" -> i(5), "from" -> Json.arr(i(3))),
              Json.obj("op" -> i(1), "replacement" -> i(7), "from" -> Json.arr(i(-1)))
            )
          )
        )
      )
    )
    facts.shares shouldBe List(
      Share(0, 0, 3, List(ShareConsumer(0, 5, List(Some(3))), ShareConsumer(1, 7, List(None))))
    )
    facts.cteDefinition(0) shouldBe Some(3)

  it should "refuse a document whose operators after the root belong to no share" in:
    PlanFacts
      .read(
        doc(
          List(op(0, "dummy_scan", Nil, List(0)), op(1, "dummy_scan", Nil, List(0))),
          Ints,
          root = 0
        )
      )
      .isLeft shouldBe true

  it should "refuse shares out of order, a CTE defined twice, a cover in the statement, a consumer listed twice and one out of place" in:
    val (b, root, _, _, shares)               = twoCounts()
    def problem(changed: List[Share]): String =
      PlanFacts.check(b.uncheckedShared(root, changed)).get
    problem(shares.map(_.copy(id = 1))) shouldBe "share 0 has id 1"
    problem(shares ++ shares.map(_.copy(id = 1))) shouldBe "CTE 0 is defined twice"
    problem(shares.map(_.copy(cover = root.op))) shouldBe "share 0's cover is in the statement"
    problem(shares.map(s => s.copy(consumers = s.consumers :+ s.consumers.head))) shouldBe
      s"consumer ${shares.head.consumers.head.op} lies inside consumer ${shares.head.consumers.head.op}"
    val cover = shares.head.cover
    problem(
      shares.map(s => s.copy(consumers = s.consumers.head.copy(op = cover) :: s.consumers.tail))
    ) shouldBe s"share 0's consumer $cover is out of place"

  it should "refuse a share holding an operator of the statement" in:
    // The replacement reads the statement's operator 0, which the root does not reach.
    PlanFacts.read(
      doc(
        List(
          op(0, "dummy_scan", Nil, List(0)),
          op(1, "dummy_scan", Nil, List(0)),
          op(2, "dummy_scan", Nil, List(1)),
          op(3, "projection", List(0), List(0))
        ),
        List(col(0, "INTEGER"), col(1, "INTEGER")),
        root = 1,
        shares = Json.arr(
          Json.obj(
            "id"        -> i(0),
            "cteId"     -> i(0),
            "cover"     -> i(2),
            "consumers" -> Json.arr(
              Json.obj("op" -> i(1), "replacement" -> i(3), "from" -> Json.arr(i(0)))
            )
          )
        )
      )
    ) shouldBe Left("root 1 is not the last operator of the statement")

  it should "refuse a share's cover that is an operator's child" in:
    // The replacement reads the cover itself, not a reference to it.
    PlanFacts.read(
      doc(
        List(
          op(0, "dummy_scan", Nil, List(0)),
          op(1, "filter", List(0), List(0), "terms" -> Json.arr()),
          op(2, "dummy_scan", Nil, List(1)),
          op(3, "projection", List(2), List(0))
        ),
        List(col(0, "INTEGER"), col(1, "INTEGER")),
        root = 1,
        shares = Json.arr(
          Json.obj(
            "id"        -> i(0),
            "cteId"     -> i(0),
            "cover"     -> i(2),
            "consumers" -> Json.arr(
              Json.obj("op" -> i(0), "replacement" -> i(3), "from" -> Json.arr(i(-1)))
            )
          )
        )
      )
    ) shouldBe Left("operator 2, a share's cover or replacement, is a child")
