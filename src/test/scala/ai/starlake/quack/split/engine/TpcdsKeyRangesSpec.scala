package ai.starlake.quack.split.engine

import ai.starlake.quack.edge.adapter.{EngineCell, SystemRows}
import ai.starlake.quack.split.{Cutting, FileSpan, SplitDecision}
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path}
import java.security.MessageDigest
import java.util.HexFormat
import java.util.concurrent.ConcurrentHashMap
import java.util.regex.Pattern
import scala.collection.mutable
import scala.jdk.CollectionConverters.*

/** The split decision over the 99 TPC-DS queries recorded at scale factor 1000 ([[TpcdsSf1000]],
  * schema `by_key`), as [[TpcdsLakePlanSpec]] plans them, but with every key range read the planner
  * asks answered from `key-ranges.tsv` ([[WriteTpcdsKeyRanges]]). Every answer is pinned in
  * `outcomes-ranges.txt` and, on the benchmark's eight nodes under the defaults, every stage graph
  * in `graphs-ranges/<query>.json`; `QOD_UPDATE_RECORDINGS=1` writes them instead. A read the
  * fixture does not hold fails the spec: the planner's read moved, so rerun the writer. The targets
  * of the key ranges are also checked here: q17's `catalog_sales` and q72's `inventory` read a
  * range on their date key and every task keeps it, and every narrowed read of `catalog_sales`,
  * `catalog_returns` and `inventory` that the default graphs cut is cut evenly (its slowest range
  * at most twice the median, or no range holding more files than an even split gives it). How each
  * of them is read (q17's narrowed `catalog_sales` by one task, q72's narrowed `inventory` whole by
  * every task) is pinned by its graph.
  */
class TpcdsKeyRangesSpec extends AnyFlatSpec with Matchers:
  import TpchLakePlans.*
  import TpcdsKeyRangesSpec.*

  private val updating = sys.env.get("QOD_UPDATE_RECORDINGS").contains("1")

  private lazy val known = rowsByHash(Files.readString(File))
  private val stale      = ConcurrentHashMap.newKeySet[String]()

  /** A read's rows from the fixture; a read it does not hold is recorded as stale and fails. */
  private def answered(sql: String): SystemRows =
    val hash = sha256(sql)
    known.get(hash) match
      case Some(rows) => SystemRows.Answered(rows)
      case None       =>
        stale.add(hash)
        SystemRows.Failed

  private def noStale(): Unit =
    withClue("reads key-ranges.tsv does not hold: rerun WriteTpcdsKeyRanges and review the diff: ") {
      stale.asScala.toList.sorted shouldBe empty
    }

  private lazy val lines: List[String] =
    outcomes(
      TpcdsKeyRangesSpec.Dir,
      "sf1000 by_key",
      Use,
      Sf1000Nodes,
      TpcdsSf1000.Queries,
      TpcdsSf1000.Texts,
      answered
    )

  private lazy val graphs: Map[String, SplitDecision] =
    val (_, split, engine) = Profiles.find(_._1 == "default").get
    TpcdsSf1000.Queries.map { q =>
      q -> decide(
        catalog,
        facts(q),
        q,
        Use,
        split,
        engine,
        BenchmarkNodes,
        TpcdsSf1000.Texts.get(q),
        answered
      )._1
    }.toMap

  private def pin(file: Path, text: String): Unit =
    if updating then
      Files.createDirectories(file.getParent)
      Files.writeString(file, text)
    withClue(s"$file moved: rerun with QOD_UPDATE_RECORDINGS=1 and review the diff\n") {
      Files.readString(file) shouldBe text
    }

  /** The facts and the first step of `q` as the decider takes them under the defaults on the
    * benchmark's eight idle nodes.
    */
  private def prepared(q: String): (Prepared, String) =
    val (_, split, engine) = Profiles.find(_._1 == "default").get
    EnginePlanner.prepare(
      PlanFacts.read(facts(q)),
      catalog,
      "lake",
      catalog.currentSnapshot().get,
      BenchmarkNodes,
      EngineSettings.of(engine, split),
      CostModel(split.defaultSecPerGib)
    ) match
      case EngineStep.Measured(p, Some(sql)) => (p, sql)
      case other                             => fail(s"$q asks no key range read: $other")

  private def tableOf(facts: PlanFacts, op: Int): String =
    facts.op(op).body match
      case g: OpBody.Get => g.table
      case _             => ""

  /** How many of the narrowed kept files of `leaf` each range of `cut` opens, by range; None when a
    * file opens in more than one range (two neighbouring files sharing their edge value, a bound at
    * that value), where a count per range is not defined.
    */
  private def filesByRange(p: Prepared, leaf: Leaf, cut: LeafCut): Option[Vector[Int]] =
    val stats  = p.catalog.columnStats(leaf.tableId, List(cut.column.id), leaf.kept)
    val spans  = FileSpan.of(leaf.kept, stats.getOrElse(cut.column.id, Nil), cut.splitType)
    val ranges = Cutting.ranges(cut.bounds)
    val opened = spans.map(s => ranges.indices.filter(i => ranges(i).touches(s)))
    Option.when(opened.forall(_.size == 1))(
      ranges.indices.map(i => opened.count(_.contains(i))).toVector
    )

  "the split decision over TPC-DS with the key ranges read" should "answer every query as pinned" in {
    val text = lines.mkString("", "\n", "\n")
    noStale()
    pin(TpcdsKeyRangesSpec.Dir.resolve("outcomes-ranges.txt"), text)
  }

  it should "choose the pinned stage graph for every query on eight nodes by default" in {
    // Every graph decided before any is pinned, so a read the fixture does not hold fails as stale
    // and no graph planned without its range is written.
    val shown = TpcdsSf1000.Queries.map(q => q -> TpcdsLakePlanSpec.graph(graphs(q)))
    noStale()
    shown.foreach((q, graph) =>
      pin(TpcdsKeyRangesSpec.Dir.resolve("graphs-ranges").resolve(s"$q.json"), graph)
    )
  }

  it should "ask q17's catalog_sales and q72's inventory a range on their date key, kept by every task" in
    List("q17" -> ("catalog_sales", "cs_sold_date_sk"), "q72" -> ("inventory", "inv_date_sk"))
      .foreach { case (q, (table, column)) =>
        val (p, sql) = prepared(q)
        // The target's own ask: its range has bounds, and every read of the table keeps exactly
        // them on that column (another ask's range, or a keep to no row, does not count).
        val i =
          p.asks.indexWhere(a => tableOf(p.facts, a.fact) == table && a.factColumn.name == column)
        withClue(
          s"$q asks ${p.asks.map(a => s"${tableOf(p.facts, a.fact)}.${a.factColumn.name}")}: "
        ) {
          i should be >= 0
        }
        val ranges = KeyRangeSql.read(
          known.getOrElse(sha256(sql), fail(s"$q's read is not in the fixture")),
          p.asks
        )
        val (lo, hi) = ranges.get(i) match
          case Some(KeyRange.Within(lo, hi)) => (lo, hi)
          case other => fail(s"$q's ask $i on $table.$column read $other, not a range with bounds")
        val d = graphs(q)
        d.decision shouldBe SplitDecision.Split
        val reads = d.plan.get.plan.graph.stages
          .flatMap(_.reads)
          .filter(r => tableOf(p.facts, r.op) == table)
        reads should not be empty
        val keep = KeepSpec(column, p.asks(i).splitType.duckdb, Some(lo.text), Some(hi.text))
        all(reads.map(_.keep)) shouldBe List(keep)
      }

  it should "cut evenly every narrowed read of catalog_sales, catalog_returns and inventory: its slowest range at most twice the median, or no range holding more files than an even split of its files gives it" in {
    // Every read of those tables that keeps a key range and is cut, in the graphs the defaults
    // split on eight nodes, against the narrowed leaves' cut it reads by. It passes when the bytes
    // of its slowest range are at most twice the median range's (strictly, no tolerance), or else
    // when no range opens more of the narrowed fact's kept files than an even split of those files
    // over the ranges gives it, ceil(files / ranges): whole files cut no finer (q91's narrowed
    // catalog_returns, 11 files over 8 ranges, two files against one, 2.0018 times the median).
    // The files are counted from the narrowed leaves, the kept files each range opens, only for a
    // read past twice the median; one whose kept files open in several ranges has no count per
    // range, and fails. The median is the upper middle of an even count, `sorted(size / 2)`: the
    // fifth smallest of eight ranges. A read the planner keeps whole (q17's narrowed catalog_sales
    // in one task, q72's narrowed inventory in every task) has no ranges and is pinned by its
    // graph. Reads of each of the three tables must be judged, and how many: 35 today, 31 of
    // catalog_sales, 3 of catalog_returns (q77, q81, q91) and 1 of inventory (q39), so a re-pin
    // that loses a table's keeps or cuts fails here instead of passing it vacuously. q22's
    // narrowed plan runs in one task once its rollup's partials are priced at their expected rows
    // ([[CostModel.partialRows]]), so it is refused and q22 reads inventory with no range.
    val cut = for
      q <- TpcdsSf1000.Queries
      d = graphs(q)
      if d.decision == SplitDecision.Split
      kept = d.plan.get.plan.graph.stages
        .flatMap(_.reads)
        .filter(r => r.keep.nonEmpty && r.cut.isDefined)
      if kept.nonEmpty
      (p, sql) = prepared(q)
      rows     = known.getOrElse(sha256(sql), fail(s"$q's read is not in the fixture"))
      leaves   = EnginePlanner.narrowedLeaves(p, KeyRangeSql.read(rows, p.asks))
      r <- kept
      table = tableOf(p.facts, r.op)
      if FactTables.contains(table)
      leafCut = leaves.cuts
        .getOrElse(r.op, Nil)
        .find(_.spec == r.cut.get)
        .getOrElse(fail(s"$q: no narrowed cut of op ${r.op} matches its read's cut"))
    yield (q, table, p, leaves.byOp(r.op), leafCut)
    val byTable = cut.groupMapReduce(_._2)(_ => 1)(_ + _).toList.sorted
    withClue(s"reads judged by table: ${byTable.map((t, n) => s"$t $n").mkString(", ")}: ") {
      cut.map(_._2).toSet shouldBe FactTables
      cut.size shouldBe 35
    }
    cut.foreach { (q, table, p, leaf, leafCut) =>
      val bytes  = leafCut.rangeBytes
      val sorted = bytes.sorted
      val median = sorted(sorted.size / 2)
      val ratio  = sorted.last.toDouble / math.max(median, 1L)
      info(f"$q $table max/median $ratio%.4f")
      if sorted.last > 2 * median then
        val files  = leaf.kept.size
        val even   = (files + bytes.size - 1) / bytes.size
        val counts = filesByRange(p, leaf, leafCut)
        val shown  =
          counts.fold("not defined (a kept file opens in several ranges)")(_.mkString(","))
        info(s"$q $table files per range $shown, $files files over ${bytes.size} ranges")
        withClue(
          f"$q $table: slowest range $ratio%.4f times the median (bytes by range " +
            s"${bytes.mkString(",")}), files per range $shown, an even split of $files files " +
            s"over ${bytes.size} ranges gives at most $even: "
        ) {
          counts.exists(_.max <= even) shouldBe true
        }
    }
  }

object TpcdsKeyRangesSpec:

  val Dir: Path  = TpcdsSf1000.Dir.resolve("by_key")
  val Use        = "USE lake.by_key"
  val File: Path = Dir.resolve("key-ranges.tsv")

  /** The fact tables whose narrowed reads the key ranges must cut evenly. */
  val FactTables: Set[String] = Set("catalog_sales", "catalog_returns", "inventory")

  /** The TPC-DS tables the specification sizes the same at every scale factor: a key range read
    * over these alone answers at scale factor 1 what it answers at 1000 ([[WriteTpcdsKeyRanges]]
    * checks their row counts against the recording's).
    */
  val FixedTables: List[String] = List(
    "date_dim",
    "time_dim",
    "household_demographics",
    "customer_demographics",
    "income_band",
    "ship_mode"
  )

  lazy val record: RecordedCatalog.Record =
    RecordedCatalog.read(Files.readString(Dir.resolve("catalog.json")))
  lazy val catalog: RecordedCatalog = new RecordedCatalog(record)

  def facts(q: String): String = Files.readString(Dir.resolve(s"$q.facts"))

  def sha256(text: String): String =
    HexFormat
      .of()
      .formatHex(MessageDigest.getInstance("SHA-256").digest(text.getBytes(StandardCharsets.UTF_8)))

  /** The fixture: each known read's rows by its hash, as the decider reads them (a read of no fixed
    * ask: no row).
    */
  def rowsByHash(text: String): Map[String, List[List[EngineCell]]] =
    text.linesIterator
      .filter(_.nonEmpty)
      .map(_.split("\t", -1).toList)
      .toList
      .map {
        case List(_, hash, "-", "-", "-", "-") => hash -> None
        case List(_, hash, ask, lo, hi, n)     =>
          hash -> Some(EngineDifferentialSpec.cells(List(ask, lo, hi, n).mkString("\t")))
        case other =>
          throw new IllegalArgumentException(s"a key-ranges.tsv line of 6 fields: ${other.size}")
      }
      .groupMap(_._1)(_._2)
      .view
      .mapValues(_.flatten)
      .toMap

  /** A pinned table reference as [[KeyRangeSql]] writes it: the table's name is group 1. */
  private val Pinned =
    "\"(?:[^\"]|\"\")*\"\\.\"(?:[^\"]|\"\")*\"\\.(\"(?:[^\"]|\"\")*\") AS (t[0-9]+) AT \\(VERSION => [0-9]+\\)".r

  /** `sql` with every pinned table named by its bare name, as the generated data names it. */
  def plain(sql: String): String = Pinned.replaceAllIn(
    sql,
    m => java.util.regex.Matcher.quoteReplacement(s"${m.group(1)} AS ${m.group(2)}")
  )

  /** The selects of a pinned read whose every table is one of [[FixedTables]], each with its bare
    * names ([[plain]]), its `ask` index kept.
    */
  def fixedSelects(sql: String): List[String] =
    sql
      .split(Pattern.quote(KeyRangeSql.Union))
      .toList
      .filter { select =>
        val tables = Pinned
          .findAllMatchIn(select)
          .map(_.group(1).drop(1).dropRight(1).replace("\"\"", "\""))
          .toList
        tables.nonEmpty && tables.forall(FixedTables.contains)
      }
      .map(plain)

  /** Every read the planner asks over the recording, with the first query asking it, in the order
    * the spec decides: the outcomes' pool sizes, queries and profiles (the default graphs on eight
    * nodes are among them).
    */
  def askedReads(): List[(String, String)] =
    val seen = mutable.LinkedHashMap.empty[String, String]
    for
      nodes              <- TpchLakePlans.Sf1000Nodes
      q                  <- TpcdsSf1000.Queries
      (_, split, engine) <- TpchLakePlans.Profiles
    do
      TpchLakePlans.decide(
        catalog,
        facts(q),
        q,
        Use,
        split,
        engine,
        nodes,
        TpcdsSf1000.Texts.get(q),
        sql => {
          seen.getOrElseUpdate(sql, q)
          SystemRows.Failed
        }
      )
    seen.toList.map((sql, q) => q -> sql)

/** Writes `key-ranges.tsv`: every read the planner asks over the TPC-DS SF1000 recording
  * ([[TpcdsKeyRangesSpec.askedReads]]), its selects over [[TpcdsKeyRangesSpec.FixedTables]] run by
  * `stage_sql_diff_test --rows` over dsdgen's scale factor 1, after checking that each of those
  * tables holds there the rows the recording counts. Needs `stage_sql_diff_test`
  * (`QOD_NODE_DIFF_TEST`, or beside `QOD_NODE_BIN`) and DuckDB's `tpcds` extension.
  */
object WriteTpcdsKeyRanges:
  import TpcdsKeyRangesSpec.*

  def main(args: Array[String]): Unit =
    val bin = EngineDifferentialSpec.binary.getOrElse(
      sys.error(
        "no stage_sql_diff_test: build qod-node with -DQOD_NODE_TESTS=ON, set QOD_NODE_DIFF_TEST"
      )
    )
    val asked = askedReads()
    val named = asked.zipWithIndex.map { case ((q, sql), i) =>
      (q, sql, s"r$i", fixedSelects(sql))
    }
    val counts =
      FixedTables.map(t => s"count_$t" -> s"SELECT count(*) FROM ${KeyRangeSql.ident(t)}")
    val reads = named.collect {
      case (_, _, name, selects) if selects.nonEmpty =>
        name -> selects.mkString(KeyRangeSql.Union)
    } ++ counts
    val out  = Files.createTempDirectory("qod-tpcds-key-ranges").toRealPath()
    val rows =
      try EngineDifferentialSpec.readRows(bin, reads, out, Seq("--data", "tpcds", "--scale", "1"))
      finally deleteTree(out)
    val recorded =
      record.tables.filter(_.schema == "by_key").map(t => t.name -> t.stats.recordCount).toMap
    FixedTables.foreach { t =>
      val sf1 = rows(s"count_$t") match
        case List(List(EngineCell.Num(n))) => n
        case other                         => sys.error(s"count of $t: $other")
      require(
        recorded.get(t).contains(sf1),
        s"$t holds $sf1 rows at SF1 and ${recorded.get(t)} in the SF1000 recording: not a fixed-size table"
      )
    }
    def shown(c: EngineCell): String = c match
      case EngineCell.Null     => "\\N"
      case EngineCell.Num(n)   => n.toString
      case EngineCell.Text(s)  => s
      case EngineCell.Other(t) => sys.error(s"a cell of type $t")
    val lines = named.flatMap { (q, sql, name, selects) =>
      val hash = sha256(sql)
      if selects.isEmpty then List(s"$q\t$hash\t-\t-\t-\t-")
      else rows(name).map(row => (q :: hash :: row.map(shown)).mkString("\t"))
    }
    Files.writeString(File, lines.mkString("", "\n", "\n"))
    println(s"wrote ${lines.size} lines for ${asked.size} reads to $File")

  /** Removes `dir` and everything under it. */
  private def deleteTree(dir: Path): Unit =
    val paths = Files.walk(dir)
    try paths.sorted(java.util.Comparator.reverseOrder()).forEach(p => Files.delete(p))
    finally paths.close()
