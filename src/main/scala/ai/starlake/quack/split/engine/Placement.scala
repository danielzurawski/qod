package ai.starlake.quack.split.engine

/** One hashed key of a hash placement: every column `c` of `cols` gives the row's partition, as
  * `hash(CAST(c AS typeName))` (after a join on a cast pair, the columns may hold values equal only
  * once cast).
  */
final case class HashKey(cols: Set[Int], typeName: String)

/** What decides which task holds a row of a spread subtree. */
enum Placement:
  /** A hash of keys, the partitions being the tasks. */
  case Hash(keys: List[HashKey])

  /** A range cut of family `family` (one set of bounds shared by the leaves cut with it), on the
    * value every column of `cols` holds.
    */
  case Range(family: Int, cols: Set[Int])

  /** Each row in one task, by nothing the planner can name. */
  case Opaque

/** Where a subtree's rows are: all in one task, all in every task, or spread over `tasks` tasks. */
enum Dist:
  case Single
  case Replicated
  case Spread(tasks: Int, placement: Placement)

/** An equality key pair of a join, each side one column (possibly cast), both hashed as `hashType`.
  * A cast, when present, targets `hashType` (qod-node writes a key as `col` plus `cast` only for
  * one cast of a column, whose type is the comparison's, and DuckDB binds both sides of a
  * comparison to one type).
  */
final case class KeyPair(
    left: Int,
    leftCast: Option[String],
    right: Int,
    rightCast: Option[String],
    hashType: String
):
  /** Neither side is cast: the two columns hold the same value in every row the join keeps. */
  def plain: Boolean = leftCast.isEmpty && rightCast.isEmpty

object Placement:

  /** A hash type the planner partitions on: no collation, which `hash()` would not apply. */
  def hashable(typeName: String): Boolean =
    !typeName.toUpperCase(java.util.Locale.ROOT).contains("COLLATE")

  /** `p` with its columns restricted to `output`, after adding each `(from, to)` pair whose `from`
    * holds the value (a projection's or an aggregate's bare column references). A key left with no
    * column, or a range with none, makes the placement opaque.
    */
  def carry(p: Placement, output: Set[Int], edges: Iterable[(Int, Int)]): Placement =
    def through(cols: Set[Int]): Set[Int] =
      (cols ++ edges.collect { case (from, to) if cols(from) => to }).filter(output)
    p match
      case Hash(keys) =>
        val carried = keys.map(k => k.copy(cols = through(k.cols)))
        if carried.exists(_.cols.isEmpty) then Opaque else Hash(carried)
      case Range(family, cols) =>
        val carried = through(cols)
        if carried.isEmpty then Opaque else Range(family, carried)
      case Opaque => Opaque

  /** `p` with every plain pair's other side added (an inner join's pairs hold equal values). A
    * hashed key widens only through pairs compared as the type it is hashed as: values equal as
    * another type may differ once cast to the key's (-0.0 = 0.0 as DOUBLE, not as VARCHAR). Applies
    * only to an inner join's output: an outer join's NULL-extended side does not hold equal values.
    */
  def joined(p: Placement, pairs: List[KeyPair]): Placement =
    def widen(cols: Set[Int], through: KeyPair => Boolean): Set[Int] =
      pairs.filter(pair => pair.plain && through(pair)).foldLeft(cols) { (acc, pair) =>
        if acc(pair.left) || acc(pair.right) then acc + pair.left + pair.right else acc
      }
    p match
      case Hash(keys) =>
        Hash(keys.map(k => k.copy(cols = widen(k.cols, _.hashType == k.typeName))))
      case Range(family, cols) => Range(family, widen(cols, _ => true))
      case Opaque              => Opaque

  /** Whether rows of `left` and `right` meet in the same task for a join on `pairs`: two hash
    * placements whose i-th keys are both sides of one pair hashed alike, or two range placements of
    * one family on both sides of one plain pair. A hash placement needs a nonempty key list. Equal
    * task counts are the caller's to check.
    */
  def colocated(left: Placement, right: Placement, pairs: List[KeyPair]): Boolean =
    (left, right) match
      case (Hash(lk), Hash(rk)) =>
        lk.nonEmpty && lk.size == rk.size && lk.zip(rk).forall { (l, r) =>
          l.typeName == r.typeName && pairs.exists { pair =>
            pair.hashType == l.typeName && l.cols(pair.left) && r.cols(pair.right)
          }
        }
      case (Range(lf, lc), Range(rf, rc)) =>
        lf == rf && pairs.exists(pair => pair.plain && lc(pair.left) && rc(pair.right))
      case _ => false

  /** The keys `side` (a hash placement) is hashed on, as pairs of this join, if each of its keys is
    * one side of a pair hashed alike: the other side then matches by hashing those pairs' other
    * columns. A hash placement needs a nonempty key list. `leftSide` says which side of the pairs
    * `side` is.
    */
  def matchingPairs(
      side: Placement,
      pairs: List[KeyPair],
      leftSide: Boolean
  ): Option[List[KeyPair]] =
    side match
      case Hash(keys) =>
        val matched = keys.map { k =>
          pairs.find(p => p.hashType == k.typeName && k.cols(if leftSide then p.left else p.right))
        }
        Option.when(keys.nonEmpty && matched.forall(_.isDefined))(matched.flatten)
      case _ => None
