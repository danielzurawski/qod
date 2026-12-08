package ai.starlake.quack.split

import java.time.{LocalDate, LocalDateTime, ZoneOffset}
import scala.util.Try

/** A column type a split may cut on: integers, decimals, dates and timestamps, whose DuckLake
  * statistics are exact and order as the values do (floats and text are never cut: NaN ordering and
  * collations). `ducklake` is DuckLake's name of the type, `duckdb` the one the writer casts the
  * bounds to, spelled as DuckDB writes it, which is the text the stage writer renders (it reads
  * another spelling of the type too). A statistic is kept as DuckLake wrote it, which the writer
  * casts back exactly; `key` only orders it.
  */
final case class SplitType(ducklake: String, duckdb: String, kind: SplitType.Kind):

  /** The statistic as an ordered number, None for one this type does not read (infinity, a date
    * outside years 0000 to 9999, a timestamptz without an offset, anything malformed): the planner
    * then reads the file as possibly holding any value.
    */
  def key(text: String): Option[BigDecimal] =
    kind match
      case SplitType.Kind.Integral =>
        Option.when(SplitType.IntegralText.matches(text))(BigDecimal(text))
      case SplitType.Kind.Decimal =>
        Option.when(SplitType.DecimalText.matches(text))(BigDecimal(text))
      case SplitType.Kind.Date =>
        if SplitType.DateText.matches(text) then
          Try(BigDecimal(LocalDate.parse(text).toEpochDay)).toOption
        else None
      case SplitType.Kind.Timestamp =>
        text match
          case SplitType.TimestampText(day, time, fraction) =>
            SplitType.seconds(day, time, fraction, ZoneOffset.UTC)
          case _ => None
      case SplitType.Kind.TimestampTz =>
        text match
          case SplitType.TimestampTzText(day, time, fraction, hours, minutes) =>
            Try {
              val h = hours.toInt
              val m = Option(minutes).map(_.toInt).getOrElse(0)
              ZoneOffset.ofHoursMinutes(h, if hours.startsWith("-") then -m else m)
            }.toOption.flatMap(SplitType.seconds(day, time, fraction, _))
          case _ => None

object SplitType:

  enum Kind:
    case Integral, Decimal, Date, Timestamp, TimestampTz

  private val Integers = Map(
    "int8"   -> "TINYINT",
    "int16"  -> "SMALLINT",
    "int32"  -> "INTEGER",
    "int64"  -> "BIGINT",
    "uint8"  -> "UTINYINT",
    "uint16" -> "USMALLINT",
    "uint32" -> "UINTEGER",
    "uint64" -> "UBIGINT"
  )

  private val DecimalType = """decimal\((\d+),\s*(\d+)\)""".r

  private val IntegralText    = """-?\d+""".r
  private val DecimalText     = """-?\d+(\.\d+)?""".r
  private val DateText        = """\d{4}-\d{2}-\d{2}""".r
  private val TimestampText   = """(\d{4}-\d{2}-\d{2})[ T](\d{2}:\d{2}:\d{2})(\.\d{1,9})?""".r
  private val TimestampTzText =
    """(\d{4}-\d{2}-\d{2})[ T](\d{2}:\d{2}:\d{2})(\.\d{1,9})?([+-]\d{2})(?::?(\d{2}))?""".r

  /** The split type of a DuckLake column type, None when it is not a candidate. */
  def of(ducklakeType: String): Option[SplitType] =
    val t = ducklakeType.trim.toLowerCase(java.util.Locale.ROOT)
    Integers.get(t).map(SplitType(t, _, Kind.Integral)).orElse {
      t match
        case DecimalType(p, s) => Some(SplitType(t, s"DECIMAL($p,$s)", Kind.Decimal))
        case "date"            => Some(SplitType(t, "DATE", Kind.Date))
        case "timestamp"       => Some(SplitType(t, "TIMESTAMP", Kind.Timestamp))
        case "timestamptz"     => Some(SplitType(t, "TIMESTAMP WITH TIME ZONE", Kind.TimestampTz))
        case _                 => None
    }

  private def seconds(
      day: String,
      time: String,
      fraction: String,
      offset: ZoneOffset
  ): Option[BigDecimal] =
    Try {
      val local   = LocalDateTime.parse(s"${day}T$time${Option(fraction).getOrElse("")}")
      val instant = local.toInstant(offset)
      BigDecimal(instant.getEpochSecond) + BigDecimal(instant.getNano) / BigDecimal(1000000000)
    }.toOption
