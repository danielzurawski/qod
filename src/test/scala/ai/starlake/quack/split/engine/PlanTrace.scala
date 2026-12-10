package ai.starlake.quack.split.engine

import ai.starlake.quack.split.ShapeStats

/** The planner trace (tests only): for each operator of a planned statement, in id order, every
  * alternative the search kept (its distribution, its predicted seconds through its own stage, the
  * seconds of the stages it closed, its work and replicated GiB, and the top of its plan), then the
  * chosen plan with each exchange's kind, keys, partitions and priced GiB. Operator ids and types,
  * estimates, column ids and costs only: no value from a catalog, so a trace of a recording never
  * prints a data path.
  */
object PlanTrace:

  private def f(x: Double): String = "%.3f".formatLocal(java.util.Locale.ROOT, x)

  private def gib(b: Double): String = f(b / ShapeStats.Gib)

  private def cols(cs: Iterable[Int]): String = cs.toList.sorted.map(c => s"#$c").mkString(",")

  def placement(p: Placement): String =
    p match
      case Placement.Hash(keys) =>
        keys
          .map(k =>
            s"{${cols(k.cols)}${k.merges.toList.sorted.map((a, b) => s" #$a|#$b").mkString}}:${k.typeName}"
          )
          .mkString("hash[", " ", "]")
      case Placement.Range(family, cs) => s"range$family{${cols(cs)}}"
      case Placement.Opaque            => "opaque"

  def dist(d: Dist): String =
    d match
      case Dist.Single       => "single"
      case Dist.Replicated   => "replicated"
      case Dist.Spread(t, p) => s"spread($t, ${placement(p)})"

  /** An exchange hashed on a strict subset of its operator's keys ([[PNode.Move]]) is marked. */
  private def subset(flagged: Boolean): String = if flagged then " subset" else ""

  private def keys(ks: List[ExchangeKey]): String =
    ks.map(k => s"#${k.col}:${k.typeName}").mkString(",")

  private def top(plan: PNode): String =
    plan match
      case PNode.Op(op, mode, _) => s"${mode.wire} op $op"
      case PNode.Read(get, cut)  => s"read op $get${cut.fold("")(c => s" cut ${c.tasks}")}"
      case m: PNode.Move => s"${m.kind.wire}(${keys(m.keys)}) p=${m.partitions}${subset(m.subset)}"
      case r: PNode.CteRead =>
        s"cte_read op ${r.ref} ${r.kind.wire}(${keys(r.keys)})${subset(r.subset)}"

  private def tree(plan: PNode, depth: Int): List[String] =
    val pad = "  " * depth
    plan match
      case PNode.Op(op, mode, children) =>
        s"$pad${mode.wire} op $op" :: children.flatMap(tree(_, depth + 1))
      case PNode.Read(get, cut) =>
        List(s"${pad}read op $get${cut.fold("")(c => s" cut tasks=${c.tasks}")}")
      case m: PNode.Move =>
        val line = s"$pad${m.kind.wire} keys=${keys(m.keys)} partitions=${m.partitions} " +
          s"from_tasks=${m.tasks} gib=${gib(m.bytes)}${subset(m.subset)}"
        line :: tree(m.below, depth + 1)
      case r: PNode.CteRead =>
        List(
          s"${pad}cte_read op ${r.ref} cte ${r.cteId} ${r.kind.wire} keys=${keys(r.keys)}" +
            subset(r.subset)
        )

  /** The trace of `shared`'s search over `facts`. */
  def render(facts: PlanFacts, shared: Shared): String =
    val search = shared.search
    val ops    = facts.operators.toList.map { o =>
      val head =
        s"op ${o.id} ${o.body.toString.takeWhile(_ != '(')} est=${o.estimate} " +
          s"children=${o.children.mkString(",")} out=${cols(o.output)}"
      val alts = search.alternativesOf(o.id).sortBy(search.total).map { a =>
        s"  ${dist(a.dist)} total=${f(search.total(a))} closed=${f(a.closedSec)} " +
          s"work=${gib(a.work)} rep=${gib(a.replicated)} top=${top(a.plan)}"
      }
      (head :: alts).mkString("\n")
    }
    val chosen =
      s"chosen shares=${shared.shared.toList.sorted.mkString(",")} total=${f(shared.seconds)}" ::
        tree(shared.best.plan, 1)
    val ctes = shared.ctes.toList.sortBy(_._1).flatMap { (cteId, d) =>
      s"cte $cteId tasks=${d.tasks} total=${f(d.seconds)}" :: tree(d.alt.plan, 1)
    }
    (ops ++ chosen ++ ctes).mkString("", "\n", "\n")
