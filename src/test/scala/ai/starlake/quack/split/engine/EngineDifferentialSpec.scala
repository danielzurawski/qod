package ai.starlake.quack.split.engine

import ai.starlake.quack.edge.adapter.EngineCell
import ai.starlake.quack.ondemand.runtime.QodNodeTestBinary
import ai.starlake.quack.split.{FileStat, SplitCatalogReads}
import io.circe.Json
import io.circe.parser.parse
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.nio.file.{Files, Path, Paths}
import scala.jdk.CollectionConverters.*
import scala.sys.process.{Process, ProcessLogger}

/** The differential test of the distributed engine, a gate before it ships: queries generated from
  * a seed ([[DifferentialQueries]]) over dbgen's scale factor 0.01, each planned by this planner
  * from the facts qod-node answers for it, its graph composed by qod-node's `stage_sql_diff_test`
  * (every task on one DuckDB, through the in-process exchange) and compared with the query's own
  * answer: in order when the query orders every column, else as multisets; a DOUBLE or FLOAT cell
  * within a relative 1e-9 (summed in another order), every other cell exactly; a statement that
  * fails, by its error, which both sides must give (but for [[DifferentialQueries.Reruns]], whose
  * stages must raise each its own error where the query answers). Planned as
  * [[TpchStageGraphsSpec]] plans the 22 (the estimates times 10000, the gets read as DuckLake gets
  * of a catalog with TPC-H SF100's sizes and SF0.01's key ranges, eight nodes) under two profiles:
  * the defaults, and `eager`, which splits whatever the planner can cut, into small partitions and
  * with no broadcast past 4 KiB.
  *
  * The 99 TPC-DS queries ([[TpcdsSf1000]]'s texts) run the same way over dsdgen's scale factor
  * [[TpcdsSf]], where each answers rows (27 answer none at 0.01): planned from their facts there,
  * the estimates times [[TpcdsScale]], over [[tpcdsCatalog]] (the SF1000 recording's sizes,
  * [[TpcdsSf]]'s key ranges). A query whose facts the node refuses (or that the planner keeps on
  * one node) is listed with its reason, not failed. An ordered query is compared in order, but for
  * the ones in [[TpcdsTies]], compared on what they determine.
  *
  * The same families are generated over [[EventsData]], a data set unlike TPC's (a hot key, NULL
  * keys, UUID and case-sensitive VARCHAR join keys, a `NOT IN` list holding a NULL), built by
  * `--setup` and planned over each of its two layouts ([[EventsData.Layouts]]: files in key order,
  * and in arrival order, where no join key cuts), under both profiles.
  *
  * `QOD_DIFF_SEED` (default 1) and `QOD_DIFF_COUNT` (default 160) pick the generated queries, over
  * TPC-H and over the events alike (every run also holds [[DifferentialQueries.Always]], and
  * [[EventsData.Always]] over the events), `QOD_DIFF_TPCDS` (comma-separated names, default all 99)
  * the TPC-DS ones. Needs `stage_sql_diff_test` (a qod-node build with `-DQOD_NODE_TESTS=ON`:
  * beside `QOD_NODE_BIN`, or `QOD_NODE_DIFF_TEST`) and DuckDB's `tpch` and `tpcds` extensions;
  * cancels without them.
  */
class EngineDifferentialSpec extends AnyFlatSpec with Matchers:
  import EngineDifferentialSpec.*

  private lazy val seed  = sys.env.get("QOD_DIFF_SEED").map(_.toLong).getOrElse(1L)
  private lazy val count = sys.env.get("QOD_DIFF_COUNT").map(_.toInt).getOrElse(160)

  private lazy val queries = DifferentialQueries.generate(seed, count)

  private lazy val eventsQueries = DifferentialQueries.generate(seed, count, EventsData.Queries)

  private lazy val tpcdsNames: List[String] = sys.env
    .get("QOD_DIFF_TPCDS")
    .map(_.split(',').map(_.trim).filter(_.nonEmpty).toList)
    .filter(_.nonEmpty)
    .getOrElse(TpcdsSf1000.Queries)

  "the generated queries" should "be the same for a seed, uniquely named, of every family" in {
    DifferentialQueries.generate(seed, count) shouldBe queries
    queries.map(_.name).distinct.size shouldBe count + DifferentialQueries.Always.size
    queries.take(count).map(_.family).toSet shouldBe DifferentialQueries.Families.toSet
    all(queries.map(_.sql)) should not include "\n"
    all(queries.map(_.sql)) should not include "\t"
  }

  they should "all bind, each answering its facts, but the ones to run on one node" in withFacts {
    (_, dir) =>
      val refused = queries.flatMap(q => refusal(dir, q.name).map(r => (q, r)))
      withClue(refused.map((q, r) => s"${q.name}: $r\n  ${q.sql}").mkString("\n", "\n", "\n")) {
        refused.map((q, r) => q.name -> r) shouldBe
          DifferentialQueries.OneNode.map((q, r) => q.name -> r)
      }
  }

  Profiles.foreach { (profile, settings, cost, kinds) =>
    they should s"answer, composed from the planner's stages, what each answers alone ($profile)" in
      withFacts { (tsv, dir) =>
        val out     = Files.createDirectories(dir.resolve(profile))
        val planned = queries.map(q =>
          q -> plan(
            Files.readString(dir.resolve(s"${q.name}.facts")),
            settings,
            cost,
            TpchStageGraphsSpec.catalog,
            TpchScale
          )
        )
        planned.foreach {
          case (q, Right((hash, graph))) =>
            Files.writeString(
              out.resolve(s"${q.name}.graph"),
              s"hash $hash\ngraph ${StageGraph.json(graph)}\n"
            )
          case _ => ()
        }
        val split         = planned.collect { case (q, Right((_, g))) => q -> g }
        val (code, lines) = diffTest(binary.get, "--compose", tsv, out, TpchData)
        // A query of DifferentialQueries.Reruns differs as it must, with its own error, and only
        // such a query.
        val reruns           = DifferentialQueries.Reruns.map(_._1.name)
        val (reran, differs) = lines
          .filter(_.startsWith("DIFFERS "))
          .toList
          .partition(l =>
            DifferentialQueries.Reruns.exists((q, error) => reranOnOneNode(l, q.name, error))
          )
        info(s"$profile: ${split.size} of ${queries.size} split; " + coverage(split.map(_._2)))
        withClue(
          lines
            .filter(l => l.startsWith("DIFFERS") || l.startsWith("  "))
            .mkString("\n", "\n", "\n")
        ) {
          differs shouldBe empty
        }
        withClue("a query of DifferentialQueries.Reruns that does not differ so moved: ") {
          reran.map(_.stripPrefix("DIFFERS ").takeWhile(_ != ':')).sorted shouldBe reruns.sorted
        }
        lines.last shouldBe s"stage_sql_diff: composed ${split.size}, differ ${reran.size}"
        lines.filter(l => l.startsWith("FAIL: ") || l.endsWith(" failure(s)")) shouldBe empty
        code shouldBe (if reran.isEmpty then 0 else 1)
        // Each scalar subquery answering several rows raises DuckDB's guard composed as alone.
        val guards = DifferentialQueries.Raising.map(_.name)
        guards.filterNot(g => lines.exists(_.startsWith(s"$g: same error, "))) shouldBe empty
        // A grouping-sets aggregate splits at its finest grouping, its sets made in one final task,
        // or runs whole above distributed inputs: every rollup splits and answers what it answers
        // alone.
        val rollups = DifferentialQueries.Rollups.map(_.name)
        planned
          .collect { case (q, outcome) if rollups.contains(q.name) => (q.name, outcome) }
          .foreach((name, outcome) =>
            info(s"$profile: $name " + outcome.fold(r => s"not split, $r", _ => "split"))
          )
        split.map(_._1.name) should contain allElementsOf rollups
        rollups.filterNot(r => lines.exists(_.startsWith(s"$r: same, "))) shouldBe empty
        // The gate is only as good as what it splits: most queries, every exchange kind the profile
        // allows (`eager` broadcasts nothing past 4 KiB) and both halves of an aggregate.
        split.size should be >= queries.size * 8 / 10
        val graphs = split.map(_._2)
        graphs.flatMap(_.exchanges.map(_.kind)).toSet shouldBe kinds
        graphs.flatMap(_.stages.flatMap(_.ops.map(_.mode))).toSet shouldBe OpMode.values.toSet
      }
  }

  behavior of s"the TPC-DS queries at scale factor $TpcdsSf"

  Profiles.foreach { (profile, settings, cost, kinds) =>
    they should s"answer, composed from the planner's stages, what each answers alone ($profile)" in
      withTpcdsFacts { (tsv, dir) =>
        val out     = Files.createDirectories(dir.resolve(profile))
        val planned = tpcdsNames.map { q =>
          val facts = dir.resolve(s"$q.facts")
          q -> (
            if Files.exists(facts) then
              plan(Files.readString(facts), settings, cost, tpcdsCatalog, TpcdsScale)
            else Left("no_facts " + Files.readString(dir.resolve(s"$q.nofacts")).trim)
          )
        }
        planned.foreach {
          case (q, Right((hash, graph))) =>
            Files.writeString(
              out.resolve(s"$q.graph"),
              s"hash $hash\ngraph ${StageGraph.json(graph)}\n"
            )
          case _ => ()
        }
        val split         = planned.collect { case (q, Right((_, g))) => q -> g }
        val (code, lines) = diffTest(binary.get, "--compose", tsv, out, TpcdsData)
        val differs       = lines.filter(_.startsWith("DIFFERS ")).toList
        info(s"$profile: ${split.size} of ${tpcdsNames.size} split; " + coverage(split.map(_._2)))
        planned
          .collect { case (q, Left(reason)) => reason -> q }
          .groupMap(_._1)(_._2)
          .toList
          .sorted
          .foreach((reason, qs) => info(s"$profile: not split, $reason: ${qs.mkString(" ")}"))
        val determined = lines.collect {
          case l if l.contains(": same on its determined part") => l.takeWhile(_ != ':')
        }
        info(
          s"$profile: compared on their determined part: " +
            (if determined.isEmpty then "none" else determined.mkString(" "))
        )
        withClue(
          lines
            .filter(l => l.startsWith("DIFFERS") || l.startsWith("  "))
            .mkString("\n", "\n", "\n")
        ) {
          differs shouldBe empty
        }
        lines.last shouldBe s"stage_sql_diff: composed ${split.size}, differ 0"
        code shouldBe 0
        // As for the generated queries, on a run of all 99: most split, every exchange kind the
        // profile allows and both halves of an aggregate.
        if tpcdsNames == TpcdsSf1000.Queries then
          split.size should be >= tpcdsNames.size * 8 / 10
          val graphs = split.map(_._2)
          graphs.flatMap(_.exchanges.map(_.kind)).toSet shouldBe kinds
          graphs.flatMap(_.stages.flatMap(_.ops.map(_.mode))).toSet shouldBe OpMode.values.toSet
      }
  }

  Profiles.foreach { (profile, settings, cost, _) =>
    they should s"answer, the key ranges read and kept by every task, what each answers alone ($profile)" in
      withTpcdsFacts { (tsv, dir) =>
        val out    = Files.createDirectories(dir.resolve(s"$profile-ranged"))
        val names  = tpcdsNames ++ KeyRangeQueries.map(_._1)
        val ranged = rangedPlans(
          binary.get,
          names,
          dir,
          out,
          TpcdsData,
          settings,
          cost,
          tpcdsCatalog,
          TpcdsScale
        )
        val split         = writeGraphs(out, ranged)
        val (code, lines) = diffTest(binary.get, "--compose", tsv, out, TpcdsData)
        val differs       = lines.filter(_.startsWith("DIFFERS ")).toList
        val keeps         = split.flatMap(_._2.stages.flatMap(_.reads.flatMap(_.keep)))
        info(
          s"$profile ranged: ${split.size} of ${names.size} split, " +
            s"${ranged.count(_.asks.nonEmpty)} asked, ${ranged.map(_.ranges.size).sum} ranges read, " +
            s"${keeps.size} keeps; asked: " + ranged
              .filter(_.asks.nonEmpty)
              .map(_.name)
              .mkString(" ")
        )
        withClue(
          lines
            .filter(l => l.startsWith("DIFFERS") || l.startsWith("  "))
            .mkString("\n", "\n", "\n")
        ) {
          differs shouldBe empty
        }
        lines.last shouldBe s"stage_sql_diff: composed ${split.size}, differ 0"
        code shouldBe 0
        // The pass is only as good as what it keeps: ranges with bounds, and under the defaults the
        // asks each statement of KeyRangeQueries is there for.
        keeps.exists(_.lo.isDefined) shouldBe true
        // kr01 splits in every profile, its catalog_sales reads kept to no row.
        ranged.find(_.name == "kr01").map(_.outcome.isRight) shouldBe Some(true)
        keeps.exists(k => k.lo.isEmpty && k.hi.isEmpty) shouldBe true
        if profile == "default" then
          val byName = ranged.map(r => r.name -> r).toMap
          byName("kr07").asks shouldBe empty
          List("kr01", "kr02", "kr03", "kr04", "kr05", "kr06", "kr08")
            .filter(byName(_).asks.isEmpty) shouldBe empty
          byName("kr01").ranges.values.toList should contain(KeyRange.NoKeys)
          // kr01's read finds no key in a dimension scan that is there: DuckDB's statistics folded
          // no part of its plan to an empty result.
          PlanFacts.read(Files.readString(dir.resolve("kr01.facts"))) match
            case Right(FactsAnswer.Described(f)) =>
              f.operators.map(_.body) should not contain OpBody.EmptyResult
              f.operators.map(_.body).collect { case g: OpBody.Get => g.table } should contain(
                "date_dim"
              )
            case other => fail(s"kr01's facts: $other")
      }
  }

  behavior of "the generated queries over a data set unlike TPC's (EventsData)"

  they should "be the same for a seed, uniquely named, of every family" in {
    DifferentialQueries.generate(seed, count, EventsData.Queries) shouldBe eventsQueries
    eventsQueries.map(_.name).distinct.size shouldBe count + EventsData.Always.size
    eventsQueries.take(count).map(_.family).toSet shouldBe DifferentialQueries.Families.toSet
    all(eventsQueries.map(_.sql)) should not include "\n"
  }

  they should "all bind, each answering its facts" in withEventsFacts { (_, dir) =>
    val refused = eventsQueries.flatMap(q => refusal(dir, q.name).map(r => (q, r)))
    withClue(refused.map((q, r) => s"${q.name}: $r\n  ${q.sql}").mkString("\n", "\n", "\n")) {
      refused shouldBe empty
    }
  }

  for
    (layout, catalog)            <- EventsData.Layouts
    (profile, settings, cost, _) <- Profiles
  do
    they should s"answer, composed from the planner's stages, what each answers alone ($layout, $profile)" in
      withEventsFacts { (tsv, dir) =>
        val out     = Files.createDirectories(dir.resolve(s"$layout-$profile"))
        val planned = eventsQueries.map(q =>
          q -> plan(
            Files.readString(dir.resolve(s"${q.name}.facts")),
            settings,
            cost,
            catalog,
            EventsData.Scale
          )
        )
        planned.foreach {
          case (q, Right((hash, graph))) =>
            Files.writeString(
              out.resolve(s"${q.name}.graph"),
              s"hash $hash\ngraph ${StageGraph.json(graph)}\n"
            )
          case _ => ()
        }
        val split         = planned.collect { case (q, Right((_, g))) => q -> g }
        val (code, lines) = diffTest(binary.get, "--compose", tsv, out, eventsData(dir))
        info(
          s"$layout, $profile: ${split.size} of ${eventsQueries.size} split; " + coverage(
            split.map(_._2)
          )
        )
        planned
          .collect { case (q, Left(reason)) => reason -> q.name }
          .groupMap(_._1)(_._2)
          .toList
          .sorted
          .foreach((reason, qs) =>
            info(s"$layout, $profile: not split, $reason: ${qs.mkString(" ")}")
          )
        withClue(
          lines
            .filter(l => l.startsWith("DIFFERS") || l.startsWith("  "))
            .mkString("\n", "\n", "\n")
        ) {
          lines.filter(_.startsWith("DIFFERS ")) shouldBe empty
        }
        lines.last shouldBe s"stage_sql_diff: composed ${split.size}, differ 0"
        lines.filter(l => l.startsWith("FAIL: ") || l.endsWith(" failure(s)")) shouldBe empty
        code shouldBe 0
        // The gate is only as good as what it splits: three fifths of the queries, fewer than
        // over TPC-H, as in `clustered` half of events' files hold one user, so the range holding
        // it makes one task read half the table and the planner keeps more queries on one node (a
        // hash on the key cannot spread one key either): 66 % split at seed 2, 74 % at seed 1;
        // every fixed query where no cut is skewed (`arrival`) under `eager`; and both halves of
        // an aggregate.
        split.size should be >= eventsQueries.size * 3 / 5
        if profile == "eager" && layout == "arrival" then
          split.map(_._1.name) should contain allElementsOf EventsData.Always.map(_.name)
          // distinct1's count itself is split, not only the join under it: its partial half reads
          // a hash exchange at its own input and its final half a gather, as the writer requires.
          val distinct1 = split.collectFirst { case (q, g) if q.name == "distinct1" => g }
          withClue("distinct1's graph: " + distinct1.map(StageGraph.json)) {
            distinct1.exists(countDistinctSplit) shouldBe true
          }
        val graphs = split.map(_._2)
        graphs.flatMap(_.stages.flatMap(_.ops.map(_.mode))).toSet shouldBe OpMode.values.toSet
        graphs.flatMap(_.exchanges.map(_.kind)).toSet should contain(ExchangeKind.Hash)
      }

  they should "be compared in order, or for a tied one on its keys and the LIMIT that cuts it" in
    withTpcdsFacts { (_, dir) =>
      assume(
        Set("q09", "q59", "q73").subsetOf(tpcdsNames.toSet),
        "q09, q59 and q73 among the queries"
      )
      val tied = Map("q59" -> List(0, 1, 2), "q73" -> List(5, 0, 4))
      tpcdsOrder("q59", dir, tied) shouldBe "keys:0,1,2;limit:100"
      tpcdsOrder("q73", dir, tied) shouldBe "keys:5,0,4"
      tpcdsOrder("q59", dir, TpcdsTies) shouldBe "1"
      tpcdsOrder("q09", dir, TpcdsTies) shouldBe "0"
    }

  /** The queries file and their facts, written once per run by `--facts`. */
  private lazy val facts: Either[String, (Path, Path)] =
    binary.toRight("stage_sql_diff_test (a qod-node build with -DQOD_NODE_TESTS=ON)").flatMap {
      bin =>
        val dir = Files.createTempDirectory("qod-engine-diff").toRealPath()
        val tsv = dir.resolve("queries.tsv")
        Files.writeString(tsv, DifferentialQueries.tsv(queries))
        val (code, lines) = diffTest(bin, "--facts", tsv, dir, TpchData)
        code match
          case 0  => Right((tsv, dir))
          case 77 => Left("DuckDB's tpch extension")
          case _  =>
            throw new IllegalStateException(s"--facts exited $code:\n${lines.mkString("\n")}")
    }

  /** The TPC-DS queries file and their facts, written once per run by `--facts`; the file is then
    * written again with how `--compose` compares each query's answers ([[tpcdsOrder]]).
    */
  private lazy val tpcdsFacts: Either[String, (Path, Path)] =
    binary.toRight("stage_sql_diff_test (a qod-node build with -DQOD_NODE_TESTS=ON)").flatMap {
      bin =>
        val dir = Files.createTempDirectory("qod-engine-diff-tpcds").toRealPath()
        val tsv = dir.resolve("queries.tsv")
        Files.writeString(tsv, tpcdsQueriesTsv(tpcdsNames, _ => "0"))
        val (code, lines) = diffTest(bin, "--facts", tsv, dir, TpcdsData)
        code match
          case 0 =>
            Files.writeString(tsv, tpcdsQueriesTsv(tpcdsNames, q => tpcdsOrder(q, dir, TpcdsTies)))
            Right((tsv, dir))
          case 77 => Left("DuckDB's tpcds extension")
          case _  =>
            throw new IllegalStateException(s"--facts exited $code:\n${lines.mkString("\n")}")
    }

  /** The events queries file and their facts, written once per run by `--facts` over the data set
    * [[EventsData.Setup]] builds.
    */
  private lazy val eventsFacts: Either[String, (Path, Path)] =
    binary.toRight("stage_sql_diff_test (a qod-node build with -DQOD_NODE_TESTS=ON)").map { bin =>
      val dir = Files.createTempDirectory("qod-engine-diff-events").toRealPath()
      Files.writeString(dir.resolve("setup.sql"), EventsData.Setup)
      val tsv = dir.resolve("queries.tsv")
      Files.writeString(tsv, DifferentialQueries.tsv(eventsQueries))
      val (code, lines) = diffTest(bin, "--facts", tsv, dir, eventsData(dir))
      if code != 0 then
        throw new IllegalStateException(s"--facts exited $code:\n${lines.mkString("\n")}")
      (tsv, dir)
    }

  private def withEventsFacts(test: (Path, Path) => Any): Any =
    eventsFacts match
      case Left(missing)     => cancel(s"the differential test needs $missing")
      case Right((tsv, dir)) => test(tsv, dir)

  private def withFacts(test: (Path, Path) => Any): Any =
    facts match
      case Left(missing)     => cancel(s"the differential test needs $missing")
      case Right((tsv, dir)) => test(tsv, dir)

  private def withTpcdsFacts(test: (Path, Path) => Any): Any =
    tpcdsFacts match
      case Left(missing)     => cancel(s"the differential test needs $missing")
      case Right((tsv, dir)) => test(tsv, dir)

object EngineDifferentialSpec:

  /** The planner's settings and cost model per profile, and the exchange kinds its graphs hold. */
  val Profiles: List[(String, EngineSettings, CostModel, Set[ExchangeKind])] = List(
    ("default", EngineSettings.Default, CostModel(2.5), ExchangeKind.values.toSet),
    (
      "eager",
      EngineSettings.Default.copy(
        broadcastMaxBytes = 4096,
        targetPartitionBytes = 65536,
        smallTableBytes = 4096
      ),
      CostModel(1000000),
      Set(ExchangeKind.Hash, ExchangeKind.Gather, ExchangeKind.Range)
    )
  )

  /** Statements over TPC-DS that reach what the 99 do not of the key range read: a dimension filter
    * no row passes (kr01: the read finds no key, every task reading catalog_sales keeps `false`;
    * each of its values lies within its column's statistics, so DuckDB does not fold the
    * dimension's scan to an empty result, and only the two together match nothing; its UNION ALL
    * branch over store_sales, which no range covers, makes its plan split, as a plan whose only
    * fact is kept to no row runs in one task, which one node runs), a VARCHAR IN (kr02), an outer
    * join and an anti join on the fact's path (kr03, kr04), an aggregate on the key below the
    * restricting join (kr05), a dimension of two gets (kr06, q72's shape), a NOT IN, which must ask
    * nothing (kr07: a null-aware mark join restricts nothing), and the fact on the preserved side
    * of a RIGHT JOIN (kr08). None orders its answer: compared as multisets.
    */
  val KeyRangeQueries: List[(String, String)] = List(
    "kr01" -> ("SELECT cs_item_sk AS item, count(*) AS n FROM catalog_sales, date_dim " +
      "WHERE cs_sold_date_sk = d_date_sk AND d_year = 2000 AND d_date = DATE '1999-06-30' " +
      "GROUP BY cs_item_sk UNION ALL SELECT ss_item_sk, count(*) FROM store_sales " +
      "GROUP BY ss_item_sk"),
    "kr02" -> ("SELECT d_day_name, count(*) AS n, sum(cs_quantity) AS q FROM catalog_sales, date_dim " +
      "WHERE cs_sold_date_sk = d_date_sk AND d_day_name IN ('Monday', 'Friday') AND d_year = 2000 " +
      "GROUP BY d_day_name"),
    "kr03" -> ("SELECT count(*) AS n, count(cr_order_number) AS returned FROM catalog_sales " +
      "LEFT JOIN catalog_returns ON cs_order_number = cr_order_number AND cs_item_sk = cr_item_sk " +
      "JOIN date_dim ON cs_sold_date_sk = d_date_sk WHERE d_year = 2001 AND d_moy = 3"),
    "kr04" -> ("SELECT count(*) AS n FROM catalog_sales, date_dim WHERE cs_sold_date_sk = d_date_sk " +
      "AND d_year = 2000 AND d_qoy = 2 AND NOT EXISTS (SELECT 1 FROM catalog_returns " +
      "WHERE cr_order_number = cs_order_number AND cr_item_sk = cs_item_sk)"),
    "kr05" -> ("SELECT count(*) AS days, sum(s) AS total FROM (SELECT cs_sold_date_sk, " +
      "sum(cs_ext_sales_price) AS s FROM catalog_sales GROUP BY cs_sold_date_sk) t, date_dim " +
      "WHERE t.cs_sold_date_sk = d_date_sk AND d_year = 1999 AND d_moy IN (11, 12)"),
    "kr06" -> ("SELECT count(*) AS n, sum(inv_quantity_on_hand) AS q FROM inventory, date_dim d2, " +
      "date_dim d1 WHERE inv_date_sk = d2.d_date_sk AND d2.d_week_seq = d1.d_week_seq " +
      "AND d1.d_year = 1999 AND d1.d_dow = 1"),
    "kr07" -> ("SELECT count(*) AS n FROM catalog_sales WHERE cs_sold_date_sk NOT IN " +
      "(SELECT d_date_sk FROM date_dim WHERE d_year = 2000)"),
    "kr08" -> ("SELECT count(*) AS n, count(w_warehouse_sk) AS matched FROM warehouse " +
      "RIGHT JOIN catalog_sales ON w_warehouse_sk = cs_warehouse_sk JOIN date_dim " +
      "ON cs_sold_date_sk = d_date_sk WHERE d_year = 2002 AND d_moy = 7")
  )

  /** The TPC-DS queries file: [[tpcdsTsv]] of `names`, then [[KeyRangeQueries]] (order `0`). The
    * passes that plan only the 99 write no graph for them, so `--compose` skips them there.
    */
  def tpcdsQueriesTsv(names: List[String], order: String => String): String =
    tpcdsTsv(names, order) + KeyRangeQueries.map((n, sql) => s"$n\t0\t$sql\n").mkString

  /** The scale factor of the TPC-DS data set, the largest of 1, 0.3 and 0.1 at which its cases (the
    * facts and both profiles) run within five minutes; TPC-H stays at 0.01. [[TpcdsScale]] and
    * [[TpcdsKeys]] follow from it.
    */
  val TpcdsSf: String = "1"

  /** `stage_sql_diff_test`'s data set options: TPC-H (dbgen) at 0.01, TPC-DS (dsdgen) at
    * [[TpcdsSf]].
    */
  val TpchData: Seq[String]  = Nil
  val TpcdsData: Seq[String] = Seq("--data", "tpcds", "--scale", TpcdsSf)

  /** Whether `graph` splits an aggregate as a lone count of distinct values is split: run partial
    * in a stage that reads its input from a hash exchange at the aggregate itself, and final in a
    * stage that reads the partial counts from a gather there.
    */
  def countDistinctSplit(graph: StageGraph): Boolean =
    def fed(op: Int, mode: OpMode, kind: ExchangeKind): Boolean =
      graph.stages.exists(s =>
        s.ops.contains(StageOp(op, mode)) &&
          s.inputs.exists(i => i.op == op && graph.exchange(i.exchange).kind == kind)
      )
    graph.stages
      .flatMap(_.ops)
      .collect { case StageOp(op, OpMode.Partial) => op }
      .exists(op =>
        fed(op, OpMode.Partial, ExchangeKind.Hash) && fed(op, OpMode.Final, ExchangeKind.Gather)
      )

  /** `stage_sql_diff_test`'s data set options for [[EventsData]]: its setup file, in `dir`. */
  def eventsData(dir: Path): Seq[String] = Seq("--setup", dir.resolve("setup.sql").toString)

  /** What the estimates are multiplied by: SF0.01 to TPC-H's SF100, and [[TpcdsSf]] to TPC-DS's
    * SF1000 (the recording's, [[TpcdsSf1000.Sf]]).
    */
  val TpchScale: Long  = 10000L
  val TpcdsScale: Long = math.round(TpcdsSf1000.Sf / TpcdsSf.toDouble)

  /** Why the node gave `name` no plan: the facts call's error (`<name>.nofacts` in `dir`) or the
    * refusal its facts answer; None when it has facts.
    */
  def refusal(dir: Path, name: String): Option[String] =
    val error = dir.resolve(s"$name.nofacts")
    if Files.exists(error) then Some(Files.readString(error).trim)
    else
      parse(Files.readString(dir.resolve(s"$name.facts")))
        .fold(e => throw e, identity)
        .hcursor
        .get[String]("refusal")
        .toOption
        .filter(_.nonEmpty)

  /** Whether `line` is `--compose`'s DIFFERS line of `name` for stages that raised exactly `error`
    * where the query answered rows: what the router turns into a rerun on one node.
    */
  def reranOnOneNode(line: String, name: String, error: String): Boolean =
    line.startsWith(s"DIFFERS $name: the stages fail: $error, the query answers ")

  /** `stage_sql_diff_test`: `QOD_NODE_DIFF_TEST`, else beside the qod-node build. */
  lazy val binary: Option[Path] =
    sys.env
      .get("QOD_NODE_DIFF_TEST")
      .filter(_.nonEmpty)
      .map(Paths.get(_))
      .orElse(QodNodeTestBinary.path.map(_.resolveSibling("stage_sql_diff_test")))
      .filter(Files.isExecutable(_))

  /** Runs `bin` with `mode` over `tsv` and `dir` and the `data` options: its exit code and its
    * output lines.
    */
  def diffTest(
      bin: Path,
      mode: String,
      tsv: Path,
      dir: Path,
      data: Seq[String]
  ): (Int, Vector[String]) =
    val lines = Vector.newBuilder[String]
    val code  = Process(Seq(bin.toString, mode, tsv.toString, dir.toString) ++ data)
      .!(ProcessLogger(l => lines.synchronized(lines += l), l => lines.synchronized(lines += l)))
    (code, lines.result())

  /** A query's facts as qod-node answered them, the estimates multiplied by `scale` and the gets
    * read as DuckLake gets, as [[TpchStageGraphsSpec]] reads the 22: the facts' hash and the facts
    * as the planner reads them, or the refusal.
    */
  def scaled(text: String, scale: Long): Either[String, (String, Either[String, FactsAnswer])] =
    val doc = parse(text).fold(e => throw e, identity)
    doc.hcursor.get[String]("refusal").toOption.filter(_.nonEmpty) match
      case Some(code) => Left(code)
      case None       =>
        val hash  = doc.hcursor.get[String]("hash").fold(e => throw e, identity)
        val facts = doc.hcursor
          .downField("operators")
          .withFocus(_.mapArray(_.map { op =>
            val c        = op.hcursor
            val estimate = c.get[Long]("estimate").fold(e => throw e, identity)
            val out      = op.deepMerge(Json.obj("estimate" -> Json.fromLong(estimate * scale)))
            if c.get[String]("type").toOption.contains("get") then
              out.deepMerge(Json.obj("kind" -> Json.fromString("ducklake")))
            else out
          }))
          .top
          .get
        Right(hash -> PlanFacts.read(facts))

  /** A query's facts as qod-node answered them, planned on eight nodes over `catalog`: the facts'
    * hash and the graph, or the refusal or the planner's reason. The estimates are multiplied by
    * `scale` and the gets read as DuckLake gets, as [[TpchStageGraphsSpec]] reads the 22.
    */
  def plan(
      text: String,
      settings: EngineSettings,
      cost: CostModel,
      catalog: SplitCatalogReads,
      scale: Long
  ): Either[String, (String, StageGraph)] =
    scaled(text, scale).flatMap((hash, answer) =>
      EnginePlanner
        .plan(answer, catalog, "memory", 1L, 8, settings, cost)
        .outcome
        .map(p => (hash, p.graph))
    )

  /** A query planned in two steps: the asks of its key range read, the ranges the read answered and
    * the outcome (the facts' hash and the graph, or the reason).
    */
  final case class Ranged(
      name: String,
      asks: List[KeyAsk],
      ranges: Map[Int, KeyRange],
      outcome: Either[String, (String, StageGraph)]
  )

  /** The queries of `names` that have facts in `dir`, planned as the decider plans them: prepared
    * on eight nodes ([[EnginePlanner.prepareNamed]], the read naming the generated tables by their
    * bare names), every read run in one `--rows` call over `data` (its files in `out`), then
    * finished with the ranges each answered. A query with no facts file is `no_facts`.
    */
  def rangedPlans(
      bin: Path,
      names: List[String],
      dir: Path,
      out: Path,
      data: Seq[String],
      settings: EngineSettings,
      cost: CostModel,
      catalog: SplitCatalogReads,
      scale: Long
  ): List[Ranged] =
    val steps = names.map { q =>
      val facts = dir.resolve(s"$q.facts")
      q -> (
        if !Files.exists(facts) then Left("no_facts")
        else
          scaled(Files.readString(facts), scale).map((hash, answer) =>
            hash -> EnginePlanner.prepareNamed(
              answer,
              catalog,
              "memory",
              1L,
              8,
              settings,
              cost,
              KeyRangeSql.Naming.Plain
            )
          )
      )
    }
    val reads = steps.collect { case (q, Right((_, EngineStep.Measured(_, Some(sql))))) =>
      q -> sql
    }
    val rows = if reads.isEmpty then Map.empty else readRows(bin, reads, out, data)
    steps.map {
      case (q, Left(reason))                         => Ranged(q, Nil, Map.empty, Left(reason))
      case (q, Right((hash, EngineStep.Done(done)))) =>
        Ranged(q, Nil, Map.empty, done.outcome.map(p => (hash, p.graph)))
      case (q, Right((hash, EngineStep.Measured(p, _)))) =>
        val ranges = KeyRangeSql.read(rows.getOrElse(q, Nil), p.asks)
        Ranged(q, p.asks, ranges, EnginePlanner.finish(p, ranges).outcome.map(r => (hash, r.graph)))
    }

  /** Runs `reads` (name, read) in one `--rows` call over `data`, its files in `out`: each read's
    * rows as the decider reads them ([[cells]]). Every read must run: they are the planner's own
    * SQL over the generated tables, so a refusal is a bug of the renderer, and this throws naming
    * it.
    */
  def readRows(
      bin: Path,
      reads: List[(String, String)],
      out: Path,
      data: Seq[String]
  ): Map[String, List[List[EngineCell]]] =
    val tsv = out.resolve("reads.tsv")
    Files.writeString(tsv, reads.map((q, sql) => s"$q\t${sql.replace('\n', ' ')}\n").mkString)
    val (code, lines) = diffTest(bin, "--rows", tsv, out, data)
    val refused       = reads.map(_._1).filter(q => Files.exists(out.resolve(s"$q.rowserr")))
    if code != 0 || refused.nonEmpty then
      throw new IllegalStateException(
        s"--rows exited $code, refused: ${refused.mkString(" ")}\n${lines.mkString("\n")}" +
          refused.map(q => s"\n$q: " + Files.readString(out.resolve(s"$q.rowserr")).trim).mkString
      )
    reads.map { (q, _) =>
      q -> Files.readAllLines(out.resolve(s"$q.rows")).asScala.toList.filter(_.nonEmpty).map(cells)
    }.toMap

  /** One `--rows` line as the decider reads a row of the key range read: `\N` is NULL, the first
    * and the last cell (the ask's index and its count) numbers, any other cell text.
    */
  def cells(line: String): List[EngineCell] =
    val parts = line.split("\t", -1).toList
    parts.zipWithIndex.map {
      case ("\\N", _)                              => EngineCell.Null
      case (c, i) if i == 0 || i == parts.size - 1 => EngineCell.Num(c.toLong)
      case (c, _)                                  => EngineCell.Text(c)
    }

  /** Writes each split query's graph to `out` as `--compose` reads it: the split ones, by name. */
  def writeGraphs(out: Path, ranged: List[Ranged]): List[(String, StageGraph)] =
    ranged.collect { case Ranged(q, _, _, Right((hash, graph))) =>
      Files.writeString(out.resolve(s"$q.graph"), s"hash $hash\ngraph ${StageGraph.json(graph)}\n")
      q -> graph
    }

  /** What `graphs` cover: their stage, task and exchange counts by kind. */
  def coverage(graphs: List[StageGraph]): String =
    val kinds =
      graphs.flatMap(_.exchanges.map(_.kind.wire)).groupBy(identity).view.mapValues(_.size)
    s"stages ${graphs.map(_.stages.size).sum}, tasks ${graphs.map(_.taskCount).sum}, exchanges " +
      kinds.toList.sorted.map((k, n) => s"$k $n").mkString(", ")

  /** The TPC-DS queries whose answer at [[TpcdsSf]] is not unique, by the result columns their
    * ORDER BY keys are: none. Found by running each query alone at SF1 with its LIMIT raised by
    * 5000 and reading its rows on those keys (a key that is no result column is left out, which can
    * only find more ties): an answer is not unique when two of its rows tie on every key and differ
    * elsewhere, or when the run of rows tied with its last row goes on past its LIMIT and holds two
    * different rows, as which of them the LIMIT keeps is then not determined. q59's last rows tie
    * past its LIMIT, but the 49 rows of that run are identical, so its answer is unique. A query
    * listed here is compared on what it determines (as many rows, the same keys row by row, the
    * same rows within each run of tied keys, but a last run its LIMIT may cut); every other ordered
    * query in order, exactly.
    */
  val TpcdsTies: Map[String, List[Int]] = Map.empty

  /** How `--compose` compares a TPC-DS query's answers: `keys:<columns>` for one of `ties`,
    * followed by `;limit:<n>` when the LIMIT of its facts in `dir` keeps n rows ([[resultLimit]]);
    * `1` (in order) when its facts order the result ([[ordersResult]]); else `0` (as multisets).
    */
  def tpcdsOrder(name: String, dir: Path, ties: Map[String, List[Int]]): String =
    val path  = dir.resolve(s"$name.facts")
    val facts =
      if Files.exists(path) then
        PlanFacts.read(Files.readString(path)) match
          case Right(FactsAnswer.Described(f)) => Some(f)
          case _                               => None
      else None
    ties.get(name) match
      case Some(keys) =>
        keys.mkString("keys:", ",", "") + facts.flatMap(resultLimit).fold("")(n => s";limit:$n")
      case None => if facts.exists(ordersResult) then "1" else "0"

  /** Whether the result's rows come out of an order or a top-n, under nothing but projections,
    * limits and materialized CTEs (through their consumer, `children(1)`).
    */
  def ordersResult(facts: PlanFacts): Boolean =
    @annotation.tailrec
    def from(id: Int): Boolean =
      val op = facts.op(id)
      op.body match
        case OpBody.Order(_) | OpBody.TopN(_, _, _) => true
        case OpBody.Projection | OpBody.Limit(_, _) => from(op.children.head)
        case OpBody.MaterializedCte(_)              => from(op.children(1))
        case _                                      => false
    from(facts.root)

  /** How many rows the result keeps at most: the least of the limits and the top-n [[ordersResult]]
    * walks through, if any. An OFFSET could cut the first run of tied rows too, which `--compose`
    * does not read: refused.
    */
  def resultLimit(facts: PlanFacts): Option[Long] =
    @annotation.tailrec
    def from(id: Int, limit: Option[Long]): Option[Long] =
      val op = facts.op(id)
      op.body match
        case OpBody.TopN(_, n, offset) =>
          require(offset == 0, "a top-n with an OFFSET")
          (limit.toList :+ n).minOption
        case OpBody.Limit(n, offset) =>
          require(offset.forall(_ == 0), "a limit with an OFFSET")
          from(op.children.head, (limit.toList ++ n).minOption)
        case OpBody.Projection         => from(op.children.head, limit)
        case OpBody.MaterializedCte(_) => from(op.children(1), limit)
        case _                         => limit
    from(facts.root, None)

  /** The queries file of `names`: each TPC-DS text on one line, with its comparison `order`. */
  def tpcdsTsv(names: List[String], order: String => String): String =
    names.map(q => s"$q\t${order(q)}\t${oneLine(TpcdsSf1000.Texts(q))}\n").mkString

  /** A TPC-DS text on one line: each line without its `--` comment (q72 holds one), trimmed and
    * joined to the next by a blank, the final `;` left out.
    */
  def oneLine(text: String): String =
    text.linesIterator
      .map(withoutComment)
      .map(_.trim)
      .filter(_.nonEmpty)
      .mkString(" ")
      .stripSuffix(";")
      .trim

  /** `line` up to its first `--` outside a quoted string. */
  private def withoutComment(line: String): String =
    val quotes = line.scanLeft(0)((n, c) => if c == '\'' then n + 1 else n)
    line.indices
      .find(i => line.startsWith("--", i) && quotes(i) % 2 == 0)
      .fold(line)(line.substring(0, _))

  /** dsdgen's TPC-DS by scale factor (DuckDB v2.0.1's tpcds extension): the least and the greatest
    * key of each of the ten tables the SF1000 recording sorts by a key.
    */
  val TpcdsKeysBySf: Map[String, Map[String, (Long, Long)]] = Map(
    "1" -> Map(
      "store_sales"           -> (1L, 240000L),
      "store_returns"         -> (1L, 240000L),
      "catalog_sales"         -> (1L, 160000L),
      "catalog_returns"       -> (2L, 160000L),
      "web_sales"             -> (1L, 60000L),
      "web_returns"           -> (1L, 59997L),
      "inventory"             -> (2450815L, 2452635L),
      "customer"              -> (1L, 100000L),
      "customer_address"      -> (1L, 50000L),
      "customer_demographics" -> (1L, 1920800L)
    )
  )

  /** The key ranges at [[TpcdsSf]]: a scale factor [[TpcdsKeysBySf]] does not hold fails here, as
    * the cuts would otherwise land on another data set's keys.
    */
  lazy val TpcdsKeys: Map[String, (Long, Long)] =
    require(
      TpcdsKeysBySf.contains(TpcdsSf),
      s"no TPC-DS key ranges at scale factor $TpcdsSf: add dsdgen's to TpcdsKeysBySf"
    )
    TpcdsKeysBySf(TpcdsSf)

  /** The catalog the TPC-DS queries plan over: the SF1000 recording's tables, files and statistics
    * ([[TpcdsSf1000]], schema `by_key`, read as `main`), but each sorted table's key, whose files'
    * ranges are moved linearly from its SF1000 range onto its [[TpcdsSf]] one ([[TpcdsKeys]]), so
    * that the cuts land on the local data's keys and split real work, as [[TpchStageGraphsSpec]]'s
    * catalog does for TPC-H.
    */
  lazy val tpcdsCatalog: RecordedCatalog =
    val record = RecordedCatalog.read(
      Files.readString(TpcdsSf1000.Dir.resolve("by_key").resolve("catalog.json"))
    )
    new RecordedCatalog(record.copy(tables = record.tables.map(atSf)))

  private def atSf(t: RecordedCatalog.RecordedTable): RecordedCatalog.RecordedTable =
    val keys = (for
      range  <- TpcdsKeys.get(t.name).toList
      sorted <- t.sortExpressions
      column <- t.columns.find(_.name == sorted.stripPrefix("\"").stripSuffix("\""))
    yield column.id -> range).toMap
    t.copy(
      schema = "main",
      columnStats =
        t.columnStats.map((id, stats) => id -> keys.get(id).fold(stats)(moved(stats, _)))
    )

  /** `stats` with every bound moved linearly from the stats' own range onto `to`. */
  private def moved(stats: List[FileStat], to: (Long, Long)): List[FileStat] =
    val values                = stats.flatMap(s => s.min.toList ++ s.max.toList).map(_.toLong)
    val (low, top)            = (values.min, values.max)
    val (lo, hi)              = to
    def at(v: String): String =
      (lo + (v.toLong - low) * (hi - lo) / math.max(top - low, 1L)).toString
    stats.map(s => s.copy(min = s.min.map(at), max = s.max.map(at)))
