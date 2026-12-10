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
  * of a catalog with TPC-H SF100's sizes and SF0.01's key ranges, eight nodes) under three
  * profiles: the defaults, `eager`, which splits whatever the planner can cut, into small
  * partitions and with no broadcast past 4 KiB, and `shared`, which runs every share the facts
  * offer ([[ShareChoice.All]]), so that each cover and compensation is rendered and run whatever
  * the cost model would choose.
  *
  * The 99 TPC-DS queries ([[TpcdsSf1000]]'s texts) run the same way over dsdgen's scale factor
  * [[TpcdsSf]], where each answers rows (27 answer none at 0.01): planned from their facts there,
  * the estimates times [[TpcdsScale]], over [[tpcdsCatalog]] (the SF1000 recording's sizes,
  * [[TpcdsSf]]'s key ranges). A query whose facts the node refuses (or that the planner keeps on
  * one node) is listed with its reason, not failed. An ordered query is compared in order, but for
  * the ones in [[TpcdsTies]], compared on what they determine.
  *
  * The ten families of [[DifferentialQueries.Families]] are generated over [[EventsData]] too, a
  * data set unlike TPC's (a hot key, NULL keys, UUID and case-sensitive VARCHAR join keys, a `NOT
  * IN` list holding a NULL), built by `--setup` and planned over each of its two layouts
  * ([[EventsData.Layouts]]: files in key order, and in arrival order, where no join key cuts),
  * under each profile; the `shared` family draws none there, and under `shared` the share rules
  * hold for whatever the events' facts offer, [[EventsData.Shared]]'s pinned shares among them.
  *
  * The `fulljoin` family ([[DifferentialQueries.FullJoinCount]] queries, over TPC-H and over the
  * events alike) full-joins grouped subqueries and partitions or groups on their merged keys; over
  * TPC-H, [[DifferentialQueries.Merged]]'s facts must hold a merged column, and under `eager` each
  * one's window over it must run where its full join runs, in a stage of more than one task;
  * [[DifferentialQueries.MergedNot]]'s facts must hold none.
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

  ShareFailureCases.foreach { (label, c, n) =>
    "the share failures" should s"count $n for $label" in
      withClue(shareFailures(List(c)).mkString("\n", "\n", "\n"))(
        shareFailures(List(c)).size shouldBe n
      )
  }

  "the generated queries" should "be the same for a seed, uniquely named, of every family" in {
    DifferentialQueries.generate(seed, count) shouldBe queries
    queries.map(_.name).distinct.size shouldBe
      count + DifferentialQueries.SharedCount + DifferentialQueries.FullJoinCount +
      DifferentialQueries.Always.size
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
      // Each Shared query's facts offer its shares, each with its consumers; each SharedNot
      // query's none.
      DifferentialQueries.Shared.foreach((q, consumers) =>
        withClue(q.name)(shareConsumers(dir, q.name) shouldBe consumers)
      )
      DifferentialQueries.SharedNot.foreach((q, why) =>
        withClue(s"${q.name}: $why")(shareConsumers(dir, q.name) shouldBe Nil)
      )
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
          case (q, Planned(Right((hash, graph)), _, _)) =>
            Files.writeString(
              out.resolve(s"${q.name}.graph"),
              s"hash $hash\ngraph ${StageGraph.json(graph)}\n"
            )
          case _ => ()
        }
        val split         = planned.collect { case (q, Planned(Right((_, g)), _, _)) => q -> g }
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
        // Each Merged query's facts hold a merged column, each MergedNot query's none.
        def mergesOf(name: String): Int =
          parse(Files.readString(dir.resolve(s"$name.facts")))
            .fold(e => throw e, identity)
            .hcursor
            .downField("columns")
            .values
            .fold(0)(_.count(_.hcursor.downField("merge").succeeded))
        DifferentialQueries.Merged.foreach(q => withClue(q.name)(mergesOf(q.name) should be > 0))
        DifferentialQueries.MergedNot.foreach((q, why) =>
          withClue(s"${q.name}: $why")(mergesOf(q.name) shouldBe 0)
        )
        // Under the eager profile every Merged query splits, and the operator over its merged
        // column runs in a stage of more than one task that also runs its full join: its last
        // window, or the aggregate grouping on the merged column whole (fj3, whose GROUP BY reads
        // it and which has no window). It is kept where the join placed its rows, which is the
        // path the answers then check (rehashed on the merged column, it would be spread too, in a
        // stage of its own). Each query must hold such an operator, so the check is never vacuous.
        if profile == "eager" then
          val graphs = split.map((q, g) => q.name -> g).toMap
          DifferentialQueries.Merged.foreach { q =>
            val facts = PlanFacts.read(Files.readString(dir.resolve(s"${q.name}.facts"))) match
              case Right(FactsAnswer.Described(f)) => f
              case other                           => fail(s"${q.name}: $other")
            val g               = graphs.getOrElse(q.name, fail(s"${q.name} not split under eager"))
            def full(o: FactOp) = o.body match
              case OpBody.Join("full", _, _, _) => true
              case _                            => false
            val fullJoins               = facts.operators.filter(full).map(_.id).toSet
            def merged(c: Int): Boolean =
              facts.column(c).merge.nonEmpty || facts.column(c).from.exists(merged)
            def groupsOnMerge(o: FactOp) = o.body match
              case OpBody.Aggregate(groups, _, _, _) =>
                groups.exists(_.key match
                  case FactKey.Col(c, None) => merged(c)
                  case _                    => false)
              case _ => false
            val grouped = GroupedOnMerge(q.name)
            val what    = if grouped then "aggregate" else "window"
            val over    =
              if grouped then facts.operators.filter(groupsOnMerge).lastOption
              else facts.operators.filter(_.body.isInstanceOf[OpBody.Window]).lastOption
            withClue(s"${q.name}: no $what over the merged column: ")(over should not be empty)
            over.foreach { o =>
              // A window runs whole; so must the aggregate, never split into partial and final.
              val stages           = g.stages.filter(_.ops.contains(StageOp(o.id, OpMode.Whole)))
              def joined(s: Stage) = s.ops.exists(o => fullJoins(o.op))
              def told(s: Stage)   =
                val join = if joined(s) then ", its full join" else ""
                s"stage ${s.id} (${s.tasks} tasks$join)"
              info(s"eager: ${q.name} $what ${o.id} in " + stages.map(told).mkString(", "))
              withClue(s"${q.name} $what ${o.id}: ")(
                stages.exists(s => s.tasks > 1 && joined(s)) shouldBe true
              )
            }
          }
        // How many of the fulljoin family split: the generated queries, and the named ones.
        val named              = DifferentialQueries.Always.map(_.name).toSet
        val (fixed, generated) =
          queries.filter(_.family == "fulljoin").map(_.name).partition(named)
        def splitOf(names: List[String]) = split.count((q, _) => names.contains(q.name))
        val whole                        = planned.collect {
          case (q, Planned(Left(r), _, _)) if fixed.contains(q.name) => s"${q.name} $r"
        }
        info(
          s"$profile: ${splitOf(generated)} of ${generated.size} generated fulljoin queries " +
            s"split, ${splitOf(fixed)} of ${fixed.size} named; named not split: " +
            (if whole.isEmpty then "none" else whole.mkString(", "))
        )
        // Under share-all, each Shared query's graph runs every share its facts offer and its
        // answer is the query's own; the generated shared family keeps the share rule
        // ([[sharesRun]]), and no query loses to its shares a split the default choice keeps.
        if profile == "shared" then
          val graphs = split.map((q, g) => q.name -> g).toMap
          DifferentialQueries.Shared.foreach((q, consumers) =>
            withClue(q.name) {
              graphs.get(q.name).map(_.shared.size) shouldBe Some(consumers.size)
              lines.exists(_.startsWith(s"${q.name}: same, ")) shouldBe true
            }
          )
          val cases = planned.map((q, p) =>
            val facts     = Files.readString(dir.resolve(s"${q.name}.facts"))
            val byDefault =
              plan(facts, defaultChoice(settings), cost, TpchStageGraphsSpec.catalog, TpchScale)
            ShareCase(q.name, sharesOffered(dir, q.name), p, byDefault)
          )
          // sh12's count of distinct values reads a compensation: how it ran, under share-all and
          // under the default choice, is told, not asserted (DifferentialQueries.Shared says why).
          def countRun(p: Option[Planned]) = p.map(_.outcome) match
            case Some(Right((_, g))) =>
              (if g.shared.isEmpty then "no share" else "shared") + ", the count " +
                (if countDistinctSplit(g) then "split" else "whole")
            case Some(Left(r)) => s"not split, $r"
            case None          => "not planned"
          val sh12 = cases.find(_.name == "sh12")
          info(
            s"shared: sh12 ${countRun(sh12.map(_.planned))}; the default choice " +
              countRun(sh12.map(_.byDefault))
          )
          val generated = queries.filter(_.family == "shared").map(_.name).toSet
          sharesRun("shared, generated", cases.filter(c => generated(c.name)), floor = true)
          sharesRefused("shared", cases)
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
          .collect { case (q, planning) if rollups.contains(q.name) => (q.name, planning.outcome) }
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
        val out = Files.createDirectories(dir.resolve(profile))
        def planOf(q: String, s: EngineSettings): Planned =
          val facts = dir.resolve(s"$q.facts")
          if Files.exists(facts) then
            plan(Files.readString(facts), s, cost, tpcdsCatalog, TpcdsScale)
          else
            val reason = "no_facts " + Files.readString(dir.resolve(s"$q.nofacts")).trim
            Planned(Left(reason), None, None)
        val planned = tpcdsNames.map(q => q -> planOf(q, settings))
        planned.foreach {
          case (q, Planned(Right((hash, graph)), _, _)) =>
            Files.writeString(
              out.resolve(s"$q.graph"),
              s"hash $hash\ngraph ${StageGraph.json(graph)}\n"
            )
          case _ => ()
        }
        val split         = planned.collect { case (q, Planned(Right((_, g)), _, _)) => q -> g }
        val (code, lines) = diffTest(binary.get, "--compose", tsv, out, TpcdsData)
        val differs       = lines.filter(_.startsWith("DIFFERS ")).toList
        info(s"$profile: ${split.size} of ${tpcdsNames.size} split; " + coverage(split.map(_._2)))
        planned
          .collect { case (q, Planned(Left(reason), _, _)) => reason -> q }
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
        // Under share-all, the share rules ([[sharesRun]], [[sharesRefused]]); `differs shouldBe
        // empty` above covers the answers.
        if profile == "shared" then
          val cases = planned.map((q, p) =>
            ShareCase(q, sharesOffered(dir, q), p, planOf(q, defaultChoice(settings)))
          )
          sharesRun("shared", cases, floor = tpcdsNames == TpcdsSf1000.Queries)
          sharesRefused("shared", cases)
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
        // Under share-all, the share rules ([[sharesRun]], [[sharesRefused]]), ranges and shares
        // together being the decider's path.
        if profile == "shared" then
          val cases =
            ranged.map(r => ShareCase(r.name, sharesOffered(dir, r.name), r.planned, r.byDefault))
          sharesRun("shared ranged", cases, floor = tpcdsNames == TpcdsSf1000.Queries)
          sharesRefused("shared ranged", cases)
          val narrowedRefused =
            ranged.flatMap(r => r.planned.rangedRefusal.map(w => s"${r.name} $w"))
          info(
            "shared ranged: answered with no range, the narrowed plan refused: " +
              (if narrowedRefused.isEmpty then "none" else narrowedRefused.mkString(", "))
          )
        // The pass is only as good as what it keeps: ranges with bounds, and under the defaults the
        // asks each statement of KeyRangeQueries is there for.
        keeps.exists(_.lo.isDefined) shouldBe true
        // kr01 splits in every profile, its catalog_sales reads kept to no row.
        ranged.find(_.name == "kr01").map(_.planned.outcome.isRight) shouldBe Some(true)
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
    eventsQueries.map(_.name).distinct.size shouldBe
      count + DifferentialQueries.FullJoinCount + EventsData.Always.size
    eventsQueries.take(count).map(_.family).toSet shouldBe DifferentialQueries.Families.toSet
    all(eventsQueries.map(_.sql)) should not include "\n"
  }

  they should "all bind, each answering its facts" in withEventsFacts { (_, dir) =>
    val refused = eventsQueries.flatMap(q => refusal(dir, q.name).map(r => (q, r)))
    withClue(refused.map((q, r) => s"${q.name}: $r\n  ${q.sql}").mkString("\n", "\n", "\n")) {
      refused shouldBe empty
    }
    // Each EventsData.Shared query's facts offer its shares, each with its consumers.
    EventsData.Shared.foreach((q, consumers) =>
      withClue(q.name)(shareConsumers(dir, q.name) shouldBe consumers)
    )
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
          case (q, Planned(Right((hash, graph)), _, _)) =>
            Files.writeString(
              out.resolve(s"${q.name}.graph"),
              s"hash $hash\ngraph ${StageGraph.json(graph)}\n"
            )
          case _ => ()
        }
        val split         = planned.collect { case (q, Planned(Right((_, g)), _, _)) => q -> g }
        val (code, lines) = diffTest(binary.get, "--compose", tsv, out, eventsData(dir))
        info(
          s"$layout, $profile: ${split.size} of ${eventsQueries.size} split; " + coverage(
            split.map(_._2)
          )
        )
        planned
          .collect { case (q, Planned(Left(reason), _, _)) => reason -> q.name }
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
        // Under share-all, the share rules ([[sharesRun]], [[sharesRefused]]) over every query, as
        // over TPC-DS: the events draw no shared family, so a share is whatever their facts offer
        // (no floor); and each EventsData.Shared query's graph runs every share its facts offer and
        // its answer is the query's own.
        if profile == "shared" then
          val byName = split.map((q, g) => q.name -> g).toMap
          EventsData.Shared.foreach((q, consumers) =>
            withClue(s"$layout: ${q.name}") {
              byName.get(q.name).map(_.shared.size) shouldBe Some(consumers.size)
              lines.exists(_.startsWith(s"${q.name}: same, ")) shouldBe true
            }
          )
          val cases = planned.map((q, p) =>
            val facts     = Files.readString(dir.resolve(s"${q.name}.facts"))
            val byDefault = plan(facts, defaultChoice(settings), cost, catalog, EventsData.Scale)
            ShareCase(q.name, sharesOffered(dir, q.name), p, byDefault)
          )
          sharesRun(s"$layout, shared", cases, floor = false)
          sharesRefused(s"$layout, shared", cases)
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

  /** The share rule of the `shared` profile (every share the facts offer, [[ShareChoice.All]]) over
    * `cases`: each query whose facts offer a share and whose planning splits runs a share, unless
    * the plan running its shares was refused [[ToleratedSharedRefusal]] (its covers can cost more
    * than one node: a cover reads every row any part reads), in which case the planner answers the
    * plan with no share (`EnginePlanner.finishWith`); with `floor`, at least one runs a share. Says
    * who ran a share and who split without one.
    */
  private def sharesRun(what: String, cases: List[ShareCase], floor: Boolean) =
    val split = cases.collect {
      case ShareCase(q, offered, Planned(Right((_, g)), refusal, _), _) if offered > 0 =>
        (q, g, refusal)
    }
    val ran     = split.collect { case (q, g, _) if g.shared.nonEmpty => q }
    val cheaper = split.collect {
      case (q, g, r) if g.shared.isEmpty && r.contains(ToleratedSharedRefusal) => q
    }
    val unshared = split.collect {
      case (q, g, r) if g.shared.isEmpty && !r.contains(ToleratedSharedRefusal) => q
    }
    def names(qs: List[String]) = if qs.isEmpty then "none" else qs.mkString(" ")
    info(
      s"$what: ${split.size} split queries offer a share; ran one: ${names(ran)}; split without " +
        s"it, $ToleratedSharedRefusal: ${names(cheaper)}"
    )
    withClue(s"$what: split without the shares their facts offer, no refusal of them: ") {
      unshared shouldBe empty
    }
    if floor then withClue(s"$what: no query ran a share: ")(ran should not be empty)

  /** Under the `shared` profile, `cases` hold no share failure ([[shareFailures]], which says what
    * is tolerated and what it does not catch). Says which queries offering a share answer no plan,
    * and what the default choice answers for them.
    */
  private def sharesRefused(what: String, cases: List[ShareCase]) =
    val unplanned = cases.collect {
      case ShareCase(q, offered, Planned(Left(r), _, _), byDefault) if offered > 0 =>
        s"$q $r (default choice: ${byDefault.outcome.fold(identity, _ => "splits")})"
    }
    info(
      s"$what: offer a share and answer no plan: " +
        (if unplanned.isEmpty then "none" else unplanned.mkString(", "))
    )
    withClue(s"$what: a share failure: ")(shareFailures(cases) shouldBe empty)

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

  /** The [[DifferentialQueries.Merged]] queries whose operator over the merged column is an
    * aggregate grouping on it (their GROUP BY reads it, and they have no window); every other one's
    * is its last window.
    */
  val GroupedOnMerge: Set[String] = Set("fj3")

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
    ),
    (
      "shared",
      EngineSettings.Default.copy(shareChoice = ShareChoice.All),
      CostModel(2.5),
      ExchangeKind.values.toSet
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

  /** How many shares the facts of `name` (`<name>.facts` in `dir`) offer, none when it has no facts
    * file.
    */
  def sharesOffered(dir: Path, name: String): Int =
    if Files.exists(dir.resolve(s"$name.facts")) then shareConsumers(dir, name).size else 0

  /** How many consumers each share the facts of `name` (`<name>.facts` in `dir`) offer has, by
    * share id; none for facts that offer no share or refuse.
    */
  def shareConsumers(dir: Path, name: String): List[Int] =
    parse(Files.readString(dir.resolve(s"$name.facts")))
      .fold(e => throw e, identity)
      .hcursor
      .downField("shares")
      .values
      .fold(List.empty[(Int, Int)])(_.toList.map { share =>
        val c = share.hcursor
        c.get[Int]("id").fold(e => throw e, identity) ->
          c.downField("consumers").values.fold(0)(_.size)
      })
      .sortBy(_._1)
      .map(_._2)

  /** The one refusal of a plan running shares the `shared` profile tolerates: the planner's
    * `one_node_cheaper` ([[EnginePlanner.judge]]).
    */
  val ToleratedSharedRefusal: String = "one_node_cheaper"

  /** A query's planning as the differential test reads it: the facts' hash and the graph, or the
    * refusal or the planner's reason; when the answer is the plan with no share because the plan
    * running the chosen shares was refused, that refusal ([[EnginePlanning.sharedRefusal]]); when
    * the answer is the plan with no key range because the narrowed plan was refused, that refusal
    * ([[EnginePlanning.rangedRefusal]]).
    */
  final case class Planned(
      outcome: Either[String, (String, StageGraph)],
      sharedRefusal: Option[String],
      rangedRefusal: Option[String]
  )

  object Planned:
    /** `planning`, its graph beside the facts' `hash`. */
    def of(hash: String, planning: EnginePlanning): Planned =
      Planned(
        planning.outcome.map(p => (hash, p.graph)),
        planning.sharedRefusal,
        planning.rangedRefusal
      )

  /** A query under the `shared` profile: its name, how many shares its facts offer, its planning,
    * and the planning of the same facts under [[defaultChoice]] of the profile's settings, with the
    * profile's cost model.
    */
  final case class ShareCase(name: String, offered: Int, planned: Planned, byDefault: Planned)

  /** The share failures of `cases` (share-all plannings beside the default choice's), each named.
    * The one refusal tolerated is [[ToleratedSharedRefusal]], wherever it shows. A failure is:
    *   - a `sharedRefusal` other than it: the plan running the shares was refused, the plan with no
    *     share answering;
    *   - for a query whose facts offer a share, an answer of no plan, `Left(r)` with `r` other than
    *     it, where the default choice's planning answers anything but the same `Left(r)`. Under
    *     share-all such an `r` is the failure of the search with no share, which the default choice
    *     answers identically (`Sharing.choose`), or of the search over every share (a failure of
    *     the whole choice), or the refusal of the plan running the shares when the plan with no
    *     share is refused too (`EnginePlanner.finishWith` then answers the former's reason with no
    *     `sharedRefusal`); only the first is not a share's;
    *   - for a query whose facts offer a share, a `rangedRefusal` `r` other than it (the narrowed
    *     plan refused, the plan with no key range answering, `EnginePlanner.finish`), where the
    *     default choice's planning carries anything but the same `r`.
    *
    * Not caught: a default choice that runs shares refused for the same reason while its plan with
    * no share is refused too answers that `Left(r)` with no `sharedRefusal`, as share-all does, so
    * the two read alike. Telling them apart needs `finishWith` to report the refusal of the plan
    * running shares in every case.
    */
  def shareFailures(cases: List[ShareCase]): List[String] =
    def other(r: String) = r != ToleratedSharedRefusal
    cases.flatMap { c =>
      val shared = c.planned.sharedRefusal.filter(other).map(r => s"${c.name}: shares refused, $r")
      val offers = c.offered > 0
      val whole  = c.planned.outcome.left.toOption
        .filter(r => offers && other(r) && !c.byDefault.outcome.left.toOption.contains(r))
        .map(r =>
          s"${c.name}: no plan, $r, the default choice " +
            c.byDefault.outcome.fold(d => s"answering $d", _ => "splitting")
        )
      val narrowed = c.planned.rangedRefusal
        .filter(r => offers && other(r) && !c.byDefault.rangedRefusal.contains(r))
        .map(r =>
          s"${c.name}: no key range, $r, the default choice's narrowed plan " +
            c.byDefault.rangedRefusal.fold("not refused")(d => s"refused $d")
        )
      shared.toList ++ whole ++ narrowed
    }

  /** Hand-built [[ShareCase]]s, each with how many failures [[shareFailures]] finds in it. */
  val ShareFailureCases: List[(String, ShareCase, Int)] =
    def refused(r: String)            = Planned(Left(r), None, None)
    val cheaper                       = refused(ToleratedSharedRefusal)
    def at(r: String, ranged: String) = refused(r).copy(rangedRefusal = Some(ranged))
    List(
      (
        "no plan, the shared plan's refusal (case b)",
        ShareCase("b", 1, refused("invalid_graph"), cheaper),
        1
      ),
      (
        "the plan with no share, the shared plan refused",
        ShareCase("s", 1, cheaper.copy(sharedRefusal = Some("invalid_graph")), cheaper),
        1
      ),
      (
        "no key range, the narrowed shared plan's refusal (case c)",
        ShareCase(
          "c",
          1,
          at(ToleratedSharedRefusal, "invalid_graph"),
          at(ToleratedSharedRefusal, ToleratedSharedRefusal)
        ),
        1
      ),
      ("the tolerated refusal", ShareCase("t", 1, cheaper, refused("invalid_graph")), 0),
      ("no share offered", ShareCase("o", 0, refused("invalid_graph"), cheaper), 0),
      (
        "the default choice's own refusal",
        ShareCase("d", 1, refused("no_plan"), refused("no_plan")),
        0
      )
    )

  /** `settings` with the default share choice ([[EngineSettings.Default]]'s), all else kept. */
  def defaultChoice(settings: EngineSettings): EngineSettings =
    settings.copy(shareChoice = EngineSettings.Default.shareChoice)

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

  /** A query's facts as qod-node answered them, planned on eight nodes over `catalog`
    * ([[Planned]]). The estimates are multiplied by `scale` and the gets read as DuckLake gets, as
    * [[TpchStageGraphsSpec]] reads the 22.
    */
  def plan(
      text: String,
      settings: EngineSettings,
      cost: CostModel,
      catalog: SplitCatalogReads,
      scale: Long
  ): Planned =
    scaled(text, scale) match
      case Left(code)            => Planned(Left(code), None, None)
      case Right((hash, answer)) =>
        Planned.of(hash, EnginePlanner.plan(answer, catalog, "memory", 1L, 8, settings, cost))

  /** A query planned in two steps: the asks of its key range read, the ranges the read answered,
    * its planning, and the planning of the same step and ranges under [[defaultChoice]] of the
    * settings (the planning itself when they already hold it).
    */
  final case class Ranged(
      name: String,
      asks: List[KeyAsk],
      ranges: Map[Int, KeyRange],
      planned: Planned,
      byDefault: Planned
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
    // The share choice is read only when the plan is searched (EnginePlanner.finish), so a step
    // the planner answered at once answers the same under the default choice, and a measured step
    // asks the same reads.
    val byDefault = defaultChoice(settings)
    steps.map {
      case (q, Left(reason)) =>
        val planned = Planned(Left(reason), None, None)
        Ranged(q, Nil, Map.empty, planned, planned)
      case (q, Right((hash, EngineStep.Done(d)))) =>
        val planned = Planned.of(hash, d)
        Ranged(q, Nil, Map.empty, planned, planned)
      case (q, Right((hash, EngineStep.Measured(p, _)))) =>
        val ranges  = KeyRangeSql.read(rows.getOrElse(q, Nil), p.asks)
        val planned = Planned.of(hash, EnginePlanner.finish(p, ranges))
        val other   =
          if byDefault == settings then planned
          else Planned.of(hash, EnginePlanner.finish(p.copy(settings = byDefault), ranges))
        Ranged(q, p.asks, ranges, planned, other)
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
    ranged.collect { case Ranged(q, _, _, Planned(Right((hash, graph)), _, _), _) =>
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
