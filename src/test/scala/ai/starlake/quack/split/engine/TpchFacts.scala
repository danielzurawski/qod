package ai.starlake.quack.split.engine

import io.circe.Json
import io.circe.parser.parse

import java.nio.file.{Files, Path, Paths}
import scala.jdk.CollectionConverters.*

/** The 22 TPC-H plan facts goldens of qod-node (`native/qod-node/tests/golden/plan-facts`) as the
  * planner reads them: each `op` and `col` line put back in a document of [[PlanFacts.Version]]
  * offering no share (the goldens print none), every get made a DuckLake get of the catalog
  * `memory` (the goldens ran over an in-memory DuckDB) that no row policy covers (the goldens leave
  * out "rowFiltered", as the facts' hash does), and each operator's estimate read from
  * `qNN.estimates` times `scale` (the goldens are SF0.01: `scale` multiplies every estimate, a
  * uniform stand-in for SF100's sizes, not SF100's cardinalities, as nation and region do not
  * grow).
  */
object TpchFacts:
  val Dir: Path = Paths.get("native/qod-node/tests/golden/plan-facts")

  val Names: List[String] = (1 to 22).toList.map(i => f"q$i%02d")

  def load(name: String, scale: Long = 1L): PlanFacts =
    PlanFacts.read(document(name, scale)) match
      case Right(FactsAnswer.Described(facts)) => facts
      case other                               => throw new IllegalStateException(s"$name: $other")

  def document(name: String, scale: Long): Json =
    val estimates = Files
      .readAllLines(Dir.resolve(s"$name.estimates"))
      .asScala
      .filter(_.nonEmpty)
      .map { line =>
        val Array(id, estimate) = line.split(' ')
        id.toInt -> estimate.toLong * scale
      }
      .toMap
    val lines                    = Files.readAllLines(Dir.resolve(s"$name.facts")).asScala.toList
    def json(text: String): Json = parse(text).fold(e => throw e, identity)
    def field(key: String): Json =
      lines.collectFirst { case l if l.startsWith(key + " ") => json(l.drop(key.length + 1)) }.get
    val operators = lines.collect { case l if l.startsWith("op ") => json(l.drop(3)) }.map { op =>
      val id           = op.hcursor.get[Int]("id").fold(e => throw e, identity)
      val kind         = op.hcursor.get[String]("type").toOption
      val withEstimate = op.deepMerge(Json.obj("estimate" -> Json.fromLong(estimates(id))))
      if kind.contains("get") then
        withEstimate.deepMerge(
          Json.obj("kind" -> Json.fromString("ducklake"), "rowFiltered" -> Json.fromBoolean(false))
        )
      else withEstimate
    }
    val columns = lines.collect { case l if l.startsWith("col ") => json(l.drop(4)) }
    Json.obj(
      "v"         -> Json.fromInt(PlanFacts.Version),
      "refusal"   -> field("refusal"),
      "root"      -> field("root"),
      "operators" -> Json.arr(operators*),
      "columns"   -> Json.arr(columns*),
      "schema"    -> field("schema"),
      "result"    -> field("result"),
      "hash"      -> Json.fromString(""),
      "shares"    -> Json.arr()
    )
