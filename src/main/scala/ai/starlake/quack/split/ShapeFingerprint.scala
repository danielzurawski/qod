package ai.starlake.quack.split

import ai.starlake.sql.{IdentifierFold, SqlLexer}
import ai.starlake.sql.SqlLexer.Kind

import java.nio.charset.StandardCharsets
import java.security.MessageDigest
import java.util.HexFormat
import scala.collection.mutable.ArrayBuffer

/** A statement's shape (spec: "Deciding: one node or several"): its tokens as the manager's own
  * lexer reads them ([[SqlLexer]], DuckDB's tokenizer ported), comments and spaces dropped, every
  * literal a placeholder and every list of them one, so `IN (1, 2, 3)` and a 1,000-value `IN` list,
  * or a dashboard that only changes its date filter, share a shape. The split decision learns a
  * rate per shape, and statement history keeps it on every row.
  *
  *   - A string (plain, dollar-quoted or prefixed) and a number holding a digit read `?`; a quoted
  *     identifier stays as written, quotes and case kept; a word folds as DuckDB folds an
  *     identifier ([[IdentifierFold]]); anything else stays.
  *   - A `-` or `+` before a number is dropped where it can only be a sign: at the start, after `(`
  *     or `,`, or after an operator (`x = -5` reads as `x = 5`); an operator ending with one (`=-`)
  *     loses it. `x - 5` keeps its `-`, so it and `x + 5` stay two shapes.
  *   - `? , ?` reads `?` and `( ? ) , ( ? )` reads `( ? )` wherever they appear: IN lists, VALUES
  *     rows, and a function's constant arguments too (`substr(c, 1, 3)` and `substr(c, 1)` share a
  *     shape, which costs a shared rate, never an answer).
  *   - Trailing `;` are dropped.
  *
  * The shape is the first 128 bits of a SHA-256 over the tokens, each length-prefixed, as 32
  * lowercase hex digits. A text past [[MaxSqlLength]] (the routing parser's bound) or holding no
  * token has none.
  */
object ShapeFingerprint:

  val MaxSqlLength: Int = 100000

  private val Placeholder = "?"
  private val ListPair    = List("?", ",", "?")
  private val TuplePair   = List("(", "?", ")", ",", "(", "?", ")")

  def of(sql: String): Option[String] =
    if sql == null || sql.length > MaxSqlLength then None
    else
      val view   = SqlLexer.engineView(sql)
      val tokens = SqlLexer.tokens(sql).filterNot(_.isTrivia).map { t =>
        t.kind -> normalized(t.kind, view.substring(t.start, t.end))
      }
      val out                          = ArrayBuffer.empty[String]
      var last: Option[(Kind, String)] = None
      tokens.indices.foreach { i =>
        val (kind, text) = tokens(i)
        val beforeValue  =
          kind == Kind.Operator && tokens.lift(i + 1).contains(Kind.Number -> Placeholder)
        val kept =
          if !beforeValue then Some(text)
          else if text == "-" || text == "+" then Option.unless(signPosition(last))(text)
          else if text.endsWith("-") || text.endsWith("+") then Some(text.dropRight(1))
          else Some(text)
        kept.foreach { k =>
          append(out, k)
          last = Some(kind -> k)
        }
      }
      while out.nonEmpty && out.last == ";" do out.remove(out.length - 1)
      Option.when(out.nonEmpty)(digest(out))

  private def normalized(kind: Kind, text: String): String = kind match
    case Kind.Literal if text.startsWith("\"") || text.startsWith("`") => text
    case Kind.Literal                                                  => Placeholder
    case Kind.Number if text.exists(c => c >= '0' && c <= '9')         => Placeholder
    case Kind.Word                                                     => IdentifierFold.fold(text)
    case _                                                             => text

  /** Whether a `-` or `+` after `previous` (the last token kept) can only be a number's sign. */
  private def signPosition(previous: Option[(Kind, String)]): Boolean = previous match
    case None                     => true
    case Some((Kind.Operator, _)) => true
    case Some((_, "(" | ","))     => true
    case _                        => false

  /** Appends `token`, then collapses lists of placeholders at the end, as often as they appear. */
  private def append(out: ArrayBuffer[String], token: String): Unit =
    out += token
    var collapsing = true
    while collapsing do
      if endsWith(out, ListPair) then out.remove(out.length - 2, 2)
      else if endsWith(out, TuplePair) then out.remove(out.length - 4, 4)
      else collapsing = false

  private def endsWith(out: ArrayBuffer[String], tail: List[String]): Boolean =
    out.length >= tail.length && out.takeRight(tail.length).sameElements(tail)

  private def digest(tokens: Iterable[String]): String =
    val md = MessageDigest.getInstance("SHA-256")
    tokens.foreach(t => md.update(s"${t.length}:$t".getBytes(StandardCharsets.UTF_8)))
    HexFormat.of().formatHex(md.digest(), 0, 16)
