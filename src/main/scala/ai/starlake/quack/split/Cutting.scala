package ai.starlake.quack.split

/** A boundary between two ranges of a cut: its order key and the text DuckLake wrote for it, which
  * the writer casts back to the column's type exactly.
  */
final case class Bound(key: BigDecimal, text: String)

/** One data file seen through one column: its bytes and, when its statistics are exact and
  * readable, the least and greatest value it holds. Without them it may hold any value.
  * `mayHoldNulls` is false only when its statistics count no NULL in the column.
  */
final case class FileSpan(
    fileId: Long,
    sizeBytes: Long,
    lo: Option[Bound],
    hi: Option[Bound],
    mayHoldNulls: Boolean
):
  def known: Boolean = lo.isDefined && hi.isDefined

object FileSpan:

  /** Each file through one column: known when its statistics are exact and both read as keys; free
    * of NULLs only when they count none (an unknown count, or no statistics, may hide some).
    */
  def of(files: List[DataFileInfo], stats: List[FileStat], splitType: SplitType): List[FileSpan] =
    val byFile = stats.map(s => s.fileId -> s).toMap
    files.map { f =>
      val stat   = byFile.get(f.id)
      val bounds = stat.filter(_.exact).flatMap { s =>
        for
          least    <- s.min
          greatest <- s.max
          lk       <- splitType.key(least)
          gk       <- splitType.key(greatest)
        yield (Bound(lk, least), Bound(gk, greatest))
      }
      val nulls = !stat.exists(_.nullCount.contains(0L))
      FileSpan(f.id, f.sizeBytes, bounds.map(_._1), bounds.map(_._2), mayHoldNulls = nulls)
    }

/** lo <= x < hi (an absent bound is open), and the NULLs when `nulls`. */
final case class CutRange(lo: Option[Bound], hi: Option[Bound], nulls: Boolean):

  /** Whether the file may hold a value of this range: the range holding the NULLs reads `x < hi OR
    * x IS NULL`, so it opens every file that may hold a NULL.
    */
  def touches(file: FileSpan): Boolean =
    val values = (file.lo, file.hi) match
      case (Some(least), Some(greatest)) =>
        lo.forall(_.key <= greatest.key) && hi.forall(h => least.key < h.key)
      case _ => true
    (nulls && file.mayHoldNulls) || values

object Cutting:

  /** Bounds cutting the known files' bytes into `n` shares: the files sorted by their least value,
    * a bound at the next file's least value each time the bytes so far reach the next share. Bounds
    * strictly increase and exceed the least value of all, so there are fewer than n - 1 when the
    * values run out, and none when every file starts at the same value.
    */
  def cut(files: List[FileSpan], n: Int): Vector[Bound] = cutSorted(sortedKnown(files), n)

  /** The files [[cut]] cuts: the known ones, sorted by their least value. */
  private[split] opaque type Known = List[FileSpan]

  /** The known files of a column sorted, once for every N its caller cuts them into. */
  private[split] def sortedKnown(files: List[FileSpan]): Known =
    files.filter(_.known).sortBy(_.lo.get.key)

  /** [[cut]] of the files [[sortedKnown]] kept. */
  private[split] def cutSorted(known: Known, n: Int): Vector[Bound] =
    if n < 2 || known.size < 2 then Vector.empty
    else
      val total = BigDecimal(known.map(_.sizeBytes).sum)
      val first = known.head.lo.get.key
      known
        .zip(known.tail)
        .foldLeft((0L, Vector.empty[Bound])) { case ((bytes, bounds), (file, next)) =>
          val reached = bytes + file.sizeBytes
          val bound   = next.lo.get
          val due     = bounds.size < n - 1 && BigDecimal(reached) * n >= total * (bounds.size + 1)
          val rises   = bound.key > first && bounds.lastOption.forall(_.key < bound.key)
          (reached, if due && rises then bounds :+ bound else bounds)
        }
        ._2

  /** The ranges the bounds make, the first without lo and holding the NULLs, the last without hi.
    */
  def ranges(bounds: Vector[Bound]): Vector[CutRange] =
    val edges = None +: bounds.map(Some(_)) :+ None
    edges.zip(edges.tail).zipWithIndex.map { case ((lo, hi), i) =>
      CutRange(lo, hi, nulls = i == 0)
    }

  /** The average share of the files a range opens: about 1/N is ideal, 1 reads everything. A file
    * with unknown values opens in every range.
    */
  def score(files: List[FileSpan], bounds: Vector[Bound]): Double =
    if files.isEmpty then 1.0
    else
      val rs = ranges(bounds)
      rs.map(r => files.count(r.touches).toDouble / files.size).sum / rs.size

  /** A column cuts well when its fragments together open at most `maxOverlap` times the files one
    * node would: a score of at most maxOverlap / fragments.
    */
  def cutsWell(score: Double, fragments: Int, maxOverlap: Double): Boolean =
    fragments >= 2 && score <= maxOverlap / fragments

  /** The bytes of the files a range opens. */
  def bytesIn(files: List[FileSpan], range: CutRange): Long =
    files.filter(range.touches).map(_.sizeBytes).sum
