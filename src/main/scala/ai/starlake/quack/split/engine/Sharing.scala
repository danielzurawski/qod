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

/** What [[Sharing.choose]] answers: the plan it chose, and `unshared`, the plan running no share,
  * which the planner judges in its place when the chosen plan is refused (the same plan when the
  * choice runs no share).
  */
final case class Choice(chosen: Shared, unshared: Shared)

/** Which of the facts' shares a statement runs (Roy, Seshadri, Sudarshan and Bhobe, SIGMOD 2000:
  * the greedy choice by benefit): from none, add each round the share whose sharing lowers the
  * predicted seconds most, the lower id on a tie, until none lowers them. At most n(n+1)/2 + 1
  * searches for n shares. The plan running no share is priced first whatever the choice, and
  * answered beside the chosen one.
  */
object Sharing:

  /** The shares `facts` runs, each set priced by the search `searchOf` builds for it, and the plan
    * running none. A set whose search finds no plan is not taken by cost; the empty set's failure
    * is the statement's, and so, under [[ShareChoice.All]], is the failure of every share's set.
    */
  def choose(
      facts: PlanFacts,
      choice: ShareChoice,
      searchOf: Set[Int] => Search
  ): Either[String, Choice] =
    def planned(s: Set[Int]): Either[String, Shared] =
      val search = searchOf(s)
      search.run().map((best, ctes) => Shared(s, search, best, ctes))
    val ids = facts.shares.map(_.id)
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
    planned(Set.empty).flatMap { none =>
      choice match
        case ShareChoice.ByCost              => Right(Choice(grow(none), none))
        case ShareChoice.All if ids.nonEmpty => planned(ids.toSet).map(Choice(_, none))
        case ShareChoice.All                 => Right(Choice(none, none))
    }
