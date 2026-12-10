package ai.starlake.quack.split.engine

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

/** Where rows are, as operators carry it: through bare column copies, across an inner join's equal
  * columns, and when two inputs meet in one task.
  */
class PlacementSpec extends AnyFlatSpec with Matchers:
  import Placement.*

  "Placement.carry" should "follow bare copies and drop columns the output leaves" in:
    carry(Hash(List(HashKey(Set(1), "BIGINT"))), Set(5), List(1 -> 5)) shouldBe
      Hash(List(HashKey(Set(5), "BIGINT")))
    carry(Range(0, Set(1, 2)), Set(2), Nil) shouldBe Range(0, Set(2))

  it should "lose a hash placement when any one of its keys loses all its columns" in:
    carry(
      Hash(List(HashKey(Set(1), "BIGINT"), HashKey(Set(2), "BIGINT"))),
      Set(1),
      Nil
    ) shouldBe Opaque

  it should "add only the edges that start from a held column" in:
    carry(
      Hash(List(HashKey(Set(1), "BIGINT"))),
      Set(5, 6),
      List(1 -> 5, 2 -> 6)
    ) shouldBe Hash(List(HashKey(Set(5), "BIGINT")))
    carry(Range(3, Set(1)), Set(5, 6), List(1 -> 5, 2 -> 6)) shouldBe Range(3, Set(5))

  it should "leave an opaque placement opaque" in:
    carry(Opaque, Set(1), List(1 -> 2)) shouldBe Opaque

  it should "lose a placement whose key leaves the output" in:
    carry(Hash(List(HashKey(Set(1), "BIGINT"))), Set(2), Nil) shouldBe Opaque
    carry(Range(0, Set(1)), Set(2), Nil) shouldBe Opaque

  it should "name a merged key by the column merging its pair, in either order" in:
    val merged = Hash(List(HashKey(Set.empty, "BIGINT", Set((1, 7)))))
    carry(merged, Set(9), Nil, List(9 -> (7, 1))) shouldBe Hash(List(HashKey(Set(9), "BIGINT")))
    carry(merged, Set(9), Nil, List(9 -> (1, 7))) shouldBe Hash(List(HashKey(Set(9), "BIGINT")))

  it should "keep a merge both of whose columns the output keeps, and lose a key left with neither column nor merge" in:
    val merged = Hash(List(HashKey(Set.empty, "BIGINT", Set((1, 7)))))
    carry(merged, Set(1, 7, 8), Nil) shouldBe merged
    carry(merged, Set(3, 4), List(1 -> 3, 7 -> 4)) shouldBe
      Hash(List(HashKey(Set.empty, "BIGINT", Set((3, 4)))))
    carry(merged, Set(1), Nil) shouldBe Opaque
    carry(merged, Set(9), Nil, List(9 -> (1, 8))) shouldBe Opaque

  "Placement.joined" should "add the other side of a plain pair, not of a cast one" in:
    val plain = KeyPair(1, None, 7, None, "BIGINT")
    val cast  = KeyPair(2, Some("BIGINT"), 8, None, "BIGINT")
    joined(Range(0, Set(1, 2)), List(plain, cast)) shouldBe Range(0, Set(1, 2, 7))

  it should "add the other side of a plain pair only when the placement holds one of its columns" in:
    val pairs = List(KeyPair(1, None, 7, None, "BIGINT"), KeyPair(3, None, 9, None, "BIGINT"))
    joined(Range(0, Set(1)), pairs) shouldBe Range(0, Set(1, 7))
    joined(Range(0, Set(7)), pairs) shouldBe Range(0, Set(1, 7))
    joined(Hash(List(HashKey(Set(1), "BIGINT"))), pairs) shouldBe
      Hash(List(HashKey(Set(1, 7), "BIGINT")))
    joined(Hash(List(HashKey(Set(7), "BIGINT"))), pairs) shouldBe
      Hash(List(HashKey(Set(1, 7), "BIGINT")))
    joined(Opaque, pairs) shouldBe Opaque
    joined(
      Hash(List(HashKey(Set(1), "BIGINT"), HashKey(Set(9), "BIGINT"))),
      pairs
    ) shouldBe Hash(List(HashKey(Set(1, 7), "BIGINT"), HashKey(Set(3, 9), "BIGINT")))

  it should "add nothing across a pair cast on its right side" in:
    joined(Range(0, Set(1)), List(KeyPair(1, None, 7, Some("BIGINT"), "BIGINT"))) shouldBe
      Range(0, Set(1))

  it should "widen a hashed key only through a pair compared as the type it is hashed as" in:
    // d = d2 as DOUBLE holds -0.0 beside 0.0: rows hashed on CAST(d AS VARCHAR) are not hashed on
    // CAST(d2 AS VARCHAR).
    val doubles = List(KeyPair(1, None, 7, None, "DOUBLE"))
    joined(Hash(List(HashKey(Set(1), "VARCHAR"))), doubles) shouldBe
      Hash(List(HashKey(Set(1), "VARCHAR")))
    joined(Hash(List(HashKey(Set(1), "DOUBLE"))), doubles) shouldBe
      Hash(List(HashKey(Set(1, 7), "DOUBLE")))
    // A range holds raw values, which a plain pair shares whatever its type.
    joined(Range(0, Set(1)), doubles) shouldBe Range(0, Set(1, 7))

  "Placement.fullJoined" should "place a full join's output by its pairs merged, never by either side's column" in:
    val pair = KeyPair(1, None, 7, None, "BIGINT")
    fullJoined(
      Hash(List(HashKey(Set(1), "BIGINT"))),
      Hash(List(HashKey(Set(7), "BIGINT"))),
      List(pair)
    ) shouldBe Hash(List(HashKey(Set.empty, "BIGINT", Set((1, 7)))))
    fullJoined(
      Hash(List(HashKey(Set(7), "BIGINT"))),
      Hash(List(HashKey(Set(1), "BIGINT"))),
      List(KeyPair(7, None, 1, None, "BIGINT"))
    ) shouldBe Hash(List(HashKey(Set.empty, "BIGINT", Set((1, 7)))))

  it should "be opaque over a cast pair, a pair hashed as another type, keys no pair joins, or ranges" in:
    val left  = Hash(List(HashKey(Set(1), "BIGINT")))
    val right = Hash(List(HashKey(Set(7), "BIGINT")))
    fullJoined(left, right, List(KeyPair(1, Some("BIGINT"), 7, None, "BIGINT"))) shouldBe Opaque
    fullJoined(left, right, List(KeyPair(1, None, 7, None, "VARCHAR"))) shouldBe Opaque
    fullJoined(left, right, List(KeyPair(2, None, 7, None, "BIGINT"))) shouldBe Opaque
    fullJoined(
      Range(0, Set(1)),
      Range(0, Set(7)),
      List(KeyPair(1, None, 7, None, "BIGINT"))
    ) shouldBe
      Opaque

  it should "be opaque over inputs that are not co-located, whatever pair their keys hold" in:
    val pair = KeyPair(1, None, 7, None, "BIGINT")
    // The right key holds the pair's column, hashed as another type: its rows sit elsewhere.
    fullJoined(
      Hash(List(HashKey(Set(1), "BIGINT"))),
      Hash(List(HashKey(Set(7), "VARCHAR"))),
      List(pair)
    ) shouldBe Opaque
    // Key lists of different sizes, or empty.
    fullJoined(
      Hash(List(HashKey(Set(1), "BIGINT"))),
      Hash(List(HashKey(Set(7), "BIGINT"), HashKey(Set(8), "BIGINT"))),
      List(pair)
    ) shouldBe Opaque
    fullJoined(Hash(Nil), Hash(Nil), List(pair)) shouldBe Opaque

  "KeyPair.plain" should "hold only when neither side is cast" in:
    KeyPair(1, None, 7, None, "BIGINT").plain shouldBe true
    KeyPair(1, Some("BIGINT"), 7, None, "BIGINT").plain shouldBe false
    KeyPair(1, None, 7, Some("BIGINT"), "BIGINT").plain shouldBe false
    KeyPair(1, Some("BIGINT"), 7, Some("BIGINT"), "BIGINT").plain shouldBe false

  "Placement.colocated" should "match hash keys pair by pair, hashed alike" in:
    val pairs = List(KeyPair(1, None, 7, None, "BIGINT"))
    colocated(
      Hash(List(HashKey(Set(1), "BIGINT"))),
      Hash(List(HashKey(Set(7), "BIGINT"))),
      pairs
    ) shouldBe true
    colocated(
      Hash(List(HashKey(Set(1), "BIGINT"))),
      Hash(List(HashKey(Set(7), "VARCHAR"))),
      pairs
    ) shouldBe false
    colocated(
      Hash(List(HashKey(Set(1), "BIGINT"))),
      Hash(List(HashKey(Set(9), "BIGINT"))),
      pairs
    ) shouldBe false

  it should "not meet when the key lists differ in size" in:
    val pairs = List(KeyPair(1, None, 7, None, "BIGINT"), KeyPair(2, None, 8, None, "BIGINT"))
    val two   = Hash(List(HashKey(Set(1), "BIGINT"), HashKey(Set(2), "BIGINT")))
    val one   = Hash(List(HashKey(Set(7), "BIGINT")))
    colocated(two, one, pairs) shouldBe false
    colocated(
      Hash(List(HashKey(Set(1), "BIGINT"))),
      Hash(List(HashKey(Set(7), "BIGINT"), HashKey(Set(8), "BIGINT"))),
      pairs
    ) shouldBe false

  it should "not meet when only some positions match a pair" in:
    val pairs = List(KeyPair(1, None, 7, None, "BIGINT"), KeyPair(2, None, 8, None, "BIGINT"))
    colocated(
      Hash(List(HashKey(Set(1), "BIGINT"), HashKey(Set(2), "BIGINT"))),
      Hash(List(HashKey(Set(7), "BIGINT"), HashKey(Set(9), "BIGINT"))),
      pairs
    ) shouldBe false

  it should "not meet ranges unless each side holds its own column of the pair" in:
    val pairs = List(KeyPair(1, None, 7, None, "BIGINT"))
    colocated(Range(3, Set(1)), Range(3, Set(9)), pairs) shouldBe false
    colocated(Range(3, Set(9)), Range(3, Set(7)), pairs) shouldBe false
    colocated(Range(3, Set(7)), Range(3, Set(1)), pairs) shouldBe false

  it should "not meet when the pair compares as another type than the keys hash" in:
    val pairs = List(KeyPair(1, Some("DOUBLE"), 7, Some("DOUBLE"), "DOUBLE"))
    colocated(
      Hash(List(HashKey(Set(1), "BIGINT"))),
      Hash(List(HashKey(Set(7), "BIGINT"))),
      pairs
    ) shouldBe false

  it should "not meet when the keys are in another order on the two sides" in:
    val pairs = List(KeyPair(1, None, 7, None, "BIGINT"), KeyPair(2, None, 8, None, "BIGINT"))
    val left  = Hash(List(HashKey(Set(1), "BIGINT"), HashKey(Set(2), "BIGINT")))
    colocated(
      left,
      Hash(List(HashKey(Set(7), "BIGINT"), HashKey(Set(8), "BIGINT"))),
      pairs
    ) shouldBe
      true
    colocated(
      left,
      Hash(List(HashKey(Set(8), "BIGINT"), HashKey(Set(7), "BIGINT"))),
      pairs
    ) shouldBe
      false

  it should "not meet when the pair is the other way round" in:
    colocated(
      Hash(List(HashKey(Set(7), "BIGINT"))),
      Hash(List(HashKey(Set(1), "BIGINT"))),
      List(KeyPair(1, None, 7, None, "BIGINT"))
    ) shouldBe false

  it should "not meet a hash against a range, in either order" in:
    val pairs = List(KeyPair(1, None, 7, None, "BIGINT"))
    val hash  = Hash(List(HashKey(Set(1), "BIGINT")))
    colocated(hash, Range(0, Set(7)), pairs) shouldBe false
    colocated(Range(0, Set(1)), Hash(List(HashKey(Set(7), "BIGINT"))), pairs) shouldBe false

  it should "never meet on an empty key list" in:
    colocated(Hash(Nil), Hash(Nil), List(KeyPair(1, None, 7, None, "BIGINT"))) shouldBe false
    colocated(Hash(Nil), Hash(Nil), Nil) shouldBe false

  it should "match ranges of one family on a plain pair only" in:
    colocated(
      Range(3, Set(1)),
      Range(3, Set(7)),
      List(KeyPair(1, None, 7, None, "BIGINT"))
    ) shouldBe true
    colocated(
      Range(3, Set(1)),
      Range(3, Set(7)),
      List(KeyPair(1, None, 7, Some("HUGEINT"), "HUGEINT"))
    ) shouldBe false
    colocated(
      Range(3, Set(1)),
      Range(4, Set(7)),
      List(KeyPair(1, None, 7, None, "BIGINT"))
    ) shouldBe false
    colocated(
      Range(3, Set(1)),
      Range(3, Set(7)),
      List(KeyPair(1, Some("HUGEINT"), 7, None, "HUGEINT"))
    ) shouldBe
      false
    colocated(Opaque, Opaque, List(KeyPair(1, None, 7, None, "BIGINT"))) shouldBe false

  it should "never meet rows on a merged key alone" in:
    val merged = Hash(List(HashKey(Set.empty, "BIGINT", Set((1, 7)))))
    colocated(
      merged,
      Hash(List(HashKey(Set(9), "BIGINT"))),
      List(KeyPair(1, None, 9, None, "BIGINT"))
    ) shouldBe
      false
    matchingPairs(merged, List(KeyPair(1, None, 9, None, "BIGINT")), leftSide = true) shouldBe None

  "Placement.matchingPairs" should "find the pairs a hash placement's keys are one side of" in:
    val pairs = List(KeyPair(1, None, 7, None, "BIGINT"), KeyPair(2, None, 8, None, "BIGINT"))
    matchingPairs(Hash(List(HashKey(Set(2), "BIGINT"))), pairs, leftSide = true) shouldBe Some(
      List(pairs(1))
    )
    matchingPairs(Hash(List(HashKey(Set(8), "BIGINT"))), pairs, leftSide = false) shouldBe Some(
      List(pairs(1))
    )
    matchingPairs(Hash(List(HashKey(Set(3), "BIGINT"))), pairs, leftSide = true) shouldBe None

  it should "find nothing when a key's pair is hashed as another type" in:
    val pairs = List(KeyPair(1, Some("DOUBLE"), 7, Some("DOUBLE"), "DOUBLE"))
    matchingPairs(Hash(List(HashKey(Set(1), "BIGINT"))), pairs, leftSide = true) shouldBe None

  it should "find nothing when any one key matches no pair" in:
    val pairs = List(KeyPair(1, None, 7, None, "BIGINT"))
    matchingPairs(
      Hash(List(HashKey(Set(1), "BIGINT"), HashKey(Set(3), "BIGINT"))),
      pairs,
      leftSide = true
    ) shouldBe None

  it should "find nothing when a key is on the other side of the pair" in:
    val pairs = List(KeyPair(1, None, 7, None, "BIGINT"))
    matchingPairs(Hash(List(HashKey(Set(7), "BIGINT"))), pairs, leftSide = true) shouldBe None
    matchingPairs(Hash(List(HashKey(Set(1), "BIGINT"))), pairs, leftSide = false) shouldBe None

  it should "answer the pairs in the order of the placement's keys" in:
    val pairs = List(KeyPair(1, None, 7, None, "BIGINT"), KeyPair(2, None, 8, None, "BIGINT"))
    matchingPairs(
      Hash(List(HashKey(Set(2), "BIGINT"), HashKey(Set(1), "BIGINT"))),
      pairs,
      leftSide = true
    ) shouldBe Some(List(pairs(1), pairs(0)))

  it should "find nothing for a range or an opaque placement" in:
    val pairs = List(KeyPair(1, None, 7, None, "BIGINT"))
    matchingPairs(Range(0, Set(1)), pairs, leftSide = true) shouldBe None
    matchingPairs(Opaque, pairs, leftSide = true) shouldBe None

  it should "find nothing for a hash placement with no keys" in:
    matchingPairs(
      Hash(Nil),
      List(KeyPair(1, None, 7, None, "BIGINT")),
      leftSide = true
    ) shouldBe None

  "Placement.hashable" should "refuse a collated type" in:
    hashable("VARCHAR") shouldBe true
    hashable("VARCHAR COLLATE NOCASE") shouldBe false
    hashable("varchar collate nocase") shouldBe false
