package ai.starlake.quack.split

/** A column a big table may be cut on: its type, the table's files (after the query's filters) seen
  * through it, and why it is a candidate.
  */
final case class Candidate(
    column: CatalogColumn,
    splitType: SplitType,
    files: List[FileSpan],
    partition: Boolean,
    sortKey: Boolean,
    groupKey: Boolean
)

/** The column a big table is cut on, its bounds and score, and the rung that chose it. */
final case class CutChoice(
    column: CatalogColumn,
    splitType: SplitType,
    files: List[FileSpan],
    bounds: Vector[Bound],
    score: Double,
    reason: String
):
  def fragments: Int = bounds.size + 1

object ColumnChoice:

  /** Candidates scored per statement (spec: at most 10). */
  val MaxCandidates = 10

  /** The split column, by the spec's rungs, among the candidates that cut well into at most `n`
    * fragments: a group key scoring at most twice the best, a partition column, a sort key, else
    * the best score. When none does, the same into at most n - 1, down to 2: the range holding the
    * NULLs opens every file that may hold one, so a column each of whose files may hold a NULL cuts
    * well only into few fragments: it scores (2N - 1) / N^2 on an even cut, which the default
    * maxOverlap of 1.5 admits only at N = 2. The chosen cut's `fragments` is what the writer gets.
    * None when no candidate cuts well at any N.
    */
  def choose(candidates: List[Candidate], n: Int, maxOverlap: Double): Option[CutChoice] =
    // Each candidate's files sorted once, for every N tried.
    val sorted = candidates.take(MaxCandidates).map(c => c -> Cutting.sortedKnown(c.files))
    (n to 2 by -1).iterator
      .map(chooseAt(sorted, _, maxOverlap))
      .collectFirst { case Some(cut) => cut }

  private def chooseAt(
      candidates: List[(Candidate, Cutting.Known)],
      n: Int,
      maxOverlap: Double
  ): Option[CutChoice] =
    val well = candidates.flatMap { (c, known) =>
      val bounds = Cutting.cutSorted(known, n)
      val score  = Cutting.score(c.files, bounds)
      Option.when(bounds.nonEmpty && Cutting.cutsWell(score, bounds.size + 1, maxOverlap))(
        (c, CutChoice(c.column, c.splitType, c.files, bounds, score, ""))
      )
    }
    if well.isEmpty then None
    else
      val best = well.map(_._2.score).min
      def first(reason: String)(p: ((Candidate, CutChoice)) => Boolean): Option[CutChoice] =
        well.find(p).map(_._2.copy(reason = reason))
      first("group_key")((c, cut) => c.groupKey && cut.score <= 2 * best)
        .orElse(first("partition")((c, _) => c.partition))
        .orElse(first("sort_key")((c, _) => c.sortKey))
        .orElse(Some(well.minBy(_._2.score)._2.copy(reason = "best")))
