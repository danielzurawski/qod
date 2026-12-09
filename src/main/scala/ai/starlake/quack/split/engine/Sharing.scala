package ai.starlake.quack.split.engine

import scala.annotation.tailrec

/** Which shares the planner runs: by cost (Roy et al.'s greedy choice), or every one the facts
  * offer (tests only: no configuration names it).
  */
enum ShareChoice:
  case ByCost, All

/** A planned statement: the shares it runs, the search that priced it, its best plan and the CTE
  * definitions that plan reads.
  */
final case class Shared(shared: Set[Int], search: Search, best: Alt, ctes: Map[Int, CteDef]):
  def seconds: Double = search.total(best)

/** Which of the facts' shares a statement runs (Roy, Seshadri, Sudarshan and Bhobe, SIGMOD 2000:
  * the greedy choice by benefit): from none, add each round the share whose sharing lowers the
  * predicted seconds most, the lower id on a tie, until none lowers them. At most n(n+1)/2 + 1
  * searches for n shares.
  */
object Sharing:

  /** The shares `facts` runs, each set priced by the search `searchOf` builds for it. A set whose
    * search finds no plan is not taken; the empty set's failure is the statement's.
    */
  def choose(
      facts: PlanFacts,
      choice: ShareChoice,
      searchOf: Set[Int] => Search
  ): Either[String, Shared] =
    def planned(s: Set[Int]): Either[String, Shared] =
      val search = searchOf(s)
      search.run().map((best, ctes) => Shared(s, search, best, ctes))
    val ids = facts.shares.map(_.id)
    choice match
      case ShareChoice.All    => planned(ids.toSet)
      case ShareChoice.ByCost =>
        @tailrec
        def grow(current: Shared): Shared =
          val better = ids
            .filterNot(current.shared)
            .flatMap(id => planned(current.shared + id).toOption.map(id -> _))
            .filter(_._2.seconds < current.seconds)
            .minByOption((id, p) => (p.seconds, id))
          better match
            case Some((_, next)) => grow(next)
            case None            => current
        planned(Set.empty).map(grow)
