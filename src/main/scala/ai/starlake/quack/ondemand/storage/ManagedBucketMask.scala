package ai.starlake.quack.ondemand.storage

import ai.starlake.quack.ManagedObjectStoreConfig
import io.circe.{Json, JsonObject, Printer}

import java.util.regex.{Matcher, Pattern}

/** What a caller who is not a superuser reads in place of the operator's managed bucket:
  * `s3://<display>/`, the tenant-db prefix after it kept. Two forms, both pure and idempotent, both
  * [[Noop]] when managed storage is off:
  *
  *   - [[mask]], the strict form, for structured values and query results (anything a tenant may
  *     send back or act on): only the managed bucket together with its own endpoint. That is an
  *     object-store URL (`s3://`, `s3a://`, `s3n://`, `r2://`, `gcs://`, `gs://` + bucket), a
  *     path-style URL on the managed endpoint (`<endpoint>/<bucket>`, with or without a scheme), or
  *     a virtual-hosted one (`<bucket>.<endpoint host>`). The AWS hosts count as the endpoint only
  *     when the managed store is on AWS. A bare host is never rewritten, nor a path-style URL on
  *     another host: those can be a tenant's own.
  *   - [[maskError]], the broad form, for error text only (nobody edits and re-saves it): the
  *     strict spellings, plus a path-style URL on any host, the endpoint host alone (the bare host
  *     of a `host:port` endpoint too, unless it is a loopback host), `arn:aws:s3:::<bucket>`, the
  *     S3 XML `<BucketName>` and `<Resource>`, a quoted bucket name, a host-relative
  *     `/<bucket>/<managed prefix>`, URL-encoded URLs and a presigned URL's `X-Amz-Credential`.
  *
  * The bucket matches whole: `s3://<bucket>-x/` or `s3://my-<bucket>/` is another bucket, a
  * tenant's own, and stays. Both forms first check, without a regex, that the text can hold the
  * location at all, and return the text itself when it cannot.
  *
  * Neither form confirms a guess. Both take `said`, what the caller itself wrote (its statement,
  * its request): a match whose whole token (the run of text around it up to a blank, a quote, a
  * bracket, a comma or a semicolon, without the `...` DuckDB cuts an excerpt with) appears in
  * `said` is left as it is, so the echo of a correct guess reads exactly like the echo of a wrong
  * one. What the system wrote around it (a data file's URL, an endpoint) is still masked: its token
  * is not the caller's.
  */
final class ManagedBucketMask private (
    bucket: String,
    endpoint: Option[String],
    val display: String
):
  import ManagedBucketMask.*

  /** Whether this mask changes nothing (managed storage off). */
  def isNoop: Boolean = bucket.isEmpty

  private val replacement = Matcher.quoteReplacement(s"s3://$display")
  private val shownName   = Matcher.quoteReplacement(display)

  /** Characters of a bucket or host name a match must not be followed by: the name would go on. */
  private val nameEnd = "(?![A-Za-z0-9_-]|\\.[A-Za-z0-9])"

  /** Characters a match must not be preceded by: the name would have started earlier. */
  private val nameStart = "(?<![A-Za-z0-9._-])"

  private val awsHost = "s3(?:[.-][A-Za-z0-9-]+)*\\.amazonaws\\.com(?::[0-9]+)?"

  /** The endpoint's host without its port, lower case. */
  private val bareHost: Option[String] =
    endpoint.map(h => hostPart(h).toLowerCase(java.util.Locale.ROOT)).filter(_.nonEmpty)

  /** The hosts the managed bucket is reached at, as a regex alternation: the configured endpoint
    * (any port when it names none), and the AWS hosts when the store is on AWS.
    */
  private val hosts: String =
    val onAws   = endpoint.forall(isAwsHost)
    val ownHost = endpoint.filterNot(_ => endpoint.exists(isAwsHost)).map { h =>
      Pattern.quote(h) + (if h.contains(':') then "" else "(?::[0-9]+)?")
    }
    (ownHost.toList ++ Option.when(onAws)(awsHost)).mkString("(?:", "|", ")")

  private def compile(regex: String): Pattern = Pattern.compile(regex)

  /** The strict rules: the bucket with its own endpoint. */
  private val strictRules: List[(Pattern, String)] =
    if isNoop then Nil
    else
      val b = Pattern.quote(bucket)
      List(
        // s3://<bucket>, any object-store scheme.
        compile(s"(?i)(?<![A-Za-z0-9])(?:s3|s3a|s3n|r2|gcs|gs)://$b$nameEnd") -> replacement,
        // Virtual-hosted: <scheme>://<bucket>.<endpoint host> (scheme optional).
        compile(s"(?i)(?:https?://|$nameStart)$b\\.$hosts$nameEnd") -> replacement,
        // Path style on the endpoint: <scheme>://<endpoint>/<bucket> (scheme optional).
        compile(s"(?i)(?:https?://|$nameStart)$hosts/$b$nameEnd") -> replacement
      )

  /** The rules only error text gets, after the strict ones. */
  private val broadRules: List[(Pattern, String)] =
    if isNoop then Nil
    else
      val b = Pattern.quote(bucket)
      List(
        // Path style on any host.
        compile(s"(?i)https?://[A-Za-z0-9.-]+(?::[0-9]+)?/$b$nameEnd") -> replacement,
        // URL-encoded: s3%3A%2F%2F<bucket>, http%3A%2F%2F<host>%2F<bucket>.
        compile(s"(?i)(?<![A-Za-z0-9])(?:s3|s3a|s3n|r2|gcs|gs)%3A%2F%2F$b$nameEnd") ->
          Matcher.quoteReplacement(s"s3%3A%2F%2F$display"),
        compile(s"(?i)https?%3A%2F%2F[A-Za-z0-9.-]+(?:%3A[0-9]+)?%2F$b$nameEnd") ->
          Matcher.quoteReplacement(s"s3%3A%2F%2F$display"),
        // arn:aws:s3:::<bucket> (and the other AWS partitions).
        compile(s"(?i)(arn:aws[A-Za-z-]*:s3:::)$b$nameEnd") -> ("$1" + shownName),
        // <BucketName>bucket</BucketName>, and any element holding just the name.
        compile(s"(?i)(?<=>)$b(?=<)") -> shownName,
        // A quoted bucket name: bucket 'qod-managed' does not exist.
        compile(s"(?i)(?<=['\"])$b(?=['\"])") -> shownName,
        // <Resource>/<bucket>...</Resource>.
        compile(s"(?i)(?<=<Resource>)/$b$nameEnd") -> Matcher.quoteReplacement(s"/$display"),
        // A host-relative path into a managed prefix: '/<bucket>/<tenant>_<db>-<id8>...'.
        compile(s"(?i)(?<=['\"\\s(>=])/$b(?=/[A-Za-z0-9_]+-[0-9a-f]{8})") ->
          Matcher.quoteReplacement(s"/$display"),
        // A presigned URL's credential names the access key id.
        compile("(?i)(X-Amz-Credential=)[^&\\s'\"<]*") -> "$1withheld"
      )

  /** The endpoint alone, in error text: `host[:port]` as configured, and the bare host of a
    * `host:port` endpoint unless it is a loopback host (a local node on `127.0.0.1` is another
    * service); never a shared public cloud host.
    */
  private val hostAlone: List[(Pattern, String)] =
    if isNoop then Nil
    else
      endpoint.toList.filterNot(isSharedPublicHost).flatMap { h =>
        val bare     = hostPart(h)
        val withPort =
          compile(s"(?i)$nameStart${Pattern.quote(h)}$nameEnd(?!:[0-9])") -> shownName
        val alone = Option.when(h.contains(':') && !isLoopback(bare))(
          compile(s"(?i)$nameStart${Pattern.quote(bare)}$nameEnd(?!:[0-9])") -> shownName
        )
        withPort :: alone.toList
      }

  private def applyAll(text: String, rules: List[(Pattern, String)], said: String): String =
    rules.foldLeft(text) { (t, r) =>
      val m     = r._1.matcher(t)
      val shown = new java.lang.StringBuilder
      var found = false
      while m.find() do
        found = true
        if writtenBy(t, m.start, m.end, said) then
          m.appendReplacement(shown, Matcher.quoteReplacement(m.group()))
        else m.appendReplacement(shown, r._2)
      if !found then t else m.appendTail(shown).toString
    }

  /** Whether the token of `text` around `[start, end)` appears in `said`, ignoring case. */
  private def writtenBy(text: String, start: Int, end: Int, said: String): Boolean =
    said.nonEmpty && {
      var from = start
      while from > 0 && !isTokenEnd(text.charAt(from - 1)) do from -= 1
      var to = end
      while to < text.length && !isTokenEnd(text.charAt(to)) do to += 1
      var token = text.substring(from, to)
      while token.startsWith("...") do token = token.drop(3)
      while token.endsWith("...") do token = token.dropRight(3)
      token.nonEmpty && containsIgnoreCase(said, token)
    }

  /** Whether `text` can hold the managed bucket: a plain, case-insensitive search, no regex. */
  private def holdsBucket(text: String): Boolean = containsIgnoreCase(text, bucket)

  /** Whether `text` can hold anything [[maskError]] rewrites. */
  private def holdsAny(text: String): Boolean =
    holdsBucket(text) || bareHost.exists(containsIgnoreCase(text, _)) ||
      containsIgnoreCase(text, "x-amz-credential")

  /** `text` with every strict spelling of the managed location rewritten but those the caller wrote
    * (`said`); `text` itself when there is none (or managed storage is off). For structured values.
    */
  def mask(text: String, said: String = ""): String =
    if isNoop || text == null || text.isEmpty || !holdsBucket(text) then text
    else
      val shown = applyAll(text, strictRules, said)
      if shown == text then text else shown

  /** `text` with every spelling of the managed location rewritten, the broad rules included, but
    * those the caller wrote (`said`: its statement or request); `text` itself when there is none.
    * For error text only.
    */
  def maskError(text: String, said: String = ""): String =
    if isNoop || text == null || text.isEmpty || !holdsAny(text) then text
    else
      val shown =
        applyAll(applyAll(applyAll(text, strictRules, said), broadRules, said), hostAlone, said)
      if shown == text then text else shown

  /** A response body as a caller who is not a superuser reads it, `said` what its request sent. An
    * error body (`error`) is error text throughout. Any other JSON body goes through [[maskJson]];
    * a text body that is no JSON is masked strictly. `body` itself when nothing changes.
    */
  def maskBody(body: String, error: Boolean, said: String = ""): String =
    if isNoop || body == null || body.isEmpty then body
    else if error then maskError(body, said)
    else if !holdsAny(body) then body
    else
      io.circe.parser.parse(body) match
        case Right(json) =>
          val shown = maskJson(json, said)
          if shown == json then body else Printer.noSpaces.print(shown)
        case Left(_) => mask(body, said)

  /** `json` as a caller who is not a superuser reads it, `said` what its request sent. Left as they
    * are: what a caller wrote ([[CallerTextKeys]]: a statement's SQL, an initSql), which also
    * counts as written by the caller for the error fields beside it, and query results
    * ([[ResultKeys]] holding rows or cells, no objects): a tenant's own data. Error fields
    * ([[ErrorKeys]]) are masked broadly, every other string and key strictly.
    */
  def maskJson(json: Json, said: String = ""): Json = walk(json, None, said)

  private def walk(json: Json, key: Option[String], said: String): Json =
    json.fold(
      json,
      _ => json,
      _ => json,
      s => {
        val shown =
          if key.exists(ErrorKeys.contains) then maskError(s, said) else mask(s, said)
        if shown eq s then json else Json.fromString(shown)
      },
      values =>
        if key.exists(ResultKeys.contains) && values.forall(!_.isObject) then json
        else Json.fromValues(values.map(walk(_, key, said))),
      obj =>
        val written = obj.toIterable.collect {
          case (k, v) if CallerTextKeys.contains(k) => v.asString.getOrElse("")
        }
        val local = (said :: written.toList).filter(_.nonEmpty).mkString("\n")
        Json.fromJsonObject(
          JsonObject.fromIterable(obj.toIterable.map { (k, v) =>
            val shown =
              if CallerTextKeys.contains(k) && v.isString then v else walk(v, Some(k), local)
            mask(k, local) -> shown
          })
        )
    )

  private val displayUrl =
    compile(s"(?i)(?<![A-Za-z0-9])s3://${Pattern.quote(display)}$nameEnd")

  /** Whether `text` names the display bucket as a location (`s3://<display>`). */
  def namesDisplay(text: String): Boolean =
    text != null && containsIgnoreCase(text, display) && displayUrl.matcher(text).find()

  /** The value to store for `field` when a writer who is not a superuser sends `sent` where the row
    * holds `stored`: `stored` itself when `sent` is how it was shown ([[mask]]), else `sent`. Left,
    * the refusal, when that value newly names the display bucket: it would store a location that is
    * no bucket of the tenant's.
    */
  def writtenBack(field: String, sent: String, stored: Option[String]): Either[String, String] =
    if isNoop || sent == null then Right(sent)
    else
      val kept = stored.filter(s => s != null && mask(s) == sent).getOrElse(sent)
      if namesDisplay(kept) && !stored.exists(namesDisplay) then
        Left(
          s"$field names s3://$display, the name a managed location is shown under, not a bucket " +
            "of yours; send the value back exactly as it was shown, or name your own bucket"
        )
      else Right(kept)

object ManagedBucketMask:

  /** The bucket name a tenant reads when the operator sets none. */
  val DefaultDisplayBucket: String = "managed-storage"

  /** The JSON fields whose value is error text, masked with [[ManagedBucketMask.maskError]]. */
  val ErrorKeys: Set[String] = Set(
    "error",
    "errors",
    "message",
    "statusDetail",
    "reason",
    "detail",
    "cause",
    "lastError",
    "errorMessage"
  )

  /** The JSON fields whose value is text a caller wrote: a statement's SQL (statement history, the
    * running statements), an initSql. Left as they are ([[ManagedBucketMask.maskJson]]).
    */
  val CallerTextKeys: Set[String] = Set("sql", "initSql")

  /** The JSON fields that hold query results: a preview's and `run_sql`'s rows, an Iceberg diff
    * row's values. Left as they are when they hold no object ([[ManagedBucketMask.maskJson]]).
    */
  val ResultKeys: Set[String] = Set("rows", "values")

  /** Whether `c` ends a token [[ManagedBucketMask]] compares with what the caller wrote. */
  private def isTokenEnd(c: Char): Boolean =
    Character.isWhitespace(c) || "'\"`()[]{},;<>".indexOf(c) >= 0

  /** The mask that changes nothing: managed storage off. */
  val Noop: ManagedBucketMask = new ManagedBucketMask("", None, DefaultDisplayBucket)

  /** The mask of `bucket` reached at `endpoint` (a URL or a bare `host[:port]`, empty for AWS's
    * default), shown as `display`. An empty bucket is [[Noop]].
    */
  def apply(bucket: String, endpoint: String, display: String): ManagedBucketMask =
    val b = Option(bucket).map(_.trim).getOrElse("")
    if b.isEmpty then Noop
    else
      val shown = Option(display).map(_.trim).filter(_.nonEmpty).getOrElse(DefaultDisplayBucket)
      new ManagedBucketMask(b, hostOf(endpoint), shown)

  /** The mask of the manager's managed store: [[Noop]] when the block is absent or switched off. */
  def of(cfg: Option[ManagedObjectStoreConfig]): ManagedBucketMask =
    cfg.filter(_.enabled).fold(Noop)(c => apply(c.bucket, c.endpoint, c.displayBucket))

  /** Why `name` cannot be the display bucket, None when it can: it must be an S3 bucket name (3 to
    * 63 lowercase letters, digits, dots and hyphens, starting and ending with a letter or a digit,
    * no `..`, not an IP address), so that it reads as one and is safe inside any JSON or SQL text.
    */
  def displayBucketError(name: String): Option[String] =
    val n   = Option(name).getOrElse("")
    val why =
      if n.length < 3 || n.length > 63 then Some("it must be 3 to 63 characters long")
      else if !n.matches("[a-z0-9][a-z0-9.-]*[a-z0-9]") then
        Some(
          "it may hold only lowercase letters, digits, dots and hyphens, and must start and end " +
            "with a letter or a digit"
        )
      else if n.contains("..") then Some("it may not hold two dots in a row")
      else if n.matches("[0-9]+\\.[0-9]+\\.[0-9]+\\.[0-9]+") then
        Some("it may not be an IP address")
      else None
    why.map(w => s"managedObjectStore.displayBucket '$n' is no S3 bucket name: $w")

  /** `host[:port]` of an endpoint written as a URL or bare; None when empty. */
  private[storage] def hostOf(endpoint: String): Option[String] =
    Option(endpoint)
      .map(_.trim)
      .map(_.replaceFirst("(?i)^[a-z][a-z0-9+.-]*://", ""))
      .map(_.takeWhile(c => c != '/' && c != '?' && c != '#'))
      .map(e => e.substring(e.lastIndexOf('@') + 1))
      .filter(_.nonEmpty)

  /** The host of `host[:port]`. */
  private def hostPart(hostPort: String): String = hostPort.takeWhile(_ != ':')

  private def isAwsHost(hostPort: String): Boolean =
    val h = hostPart(hostPort).toLowerCase(java.util.Locale.ROOT)
    h.endsWith(".amazonaws.com") || h == "amazonaws.com"

  /** A host every cloud customer shares, which says nothing of where the operator keeps data. */
  private[storage] def isSharedPublicHost(host: String): Boolean =
    val h = hostPart(host).toLowerCase(java.util.Locale.ROOT)
    isAwsHost(host) || h.endsWith(".googleapis.com")

  private def isLoopback(host: String): Boolean =
    val h = host.toLowerCase(java.util.Locale.ROOT)
    h == "localhost" || h.startsWith("127.") || h == "0.0.0.0" || h == "[::1]"

  /** Whether `text` holds `needle`, ignoring case, by a plain scan. */
  private[storage] def containsIgnoreCase(text: String, needle: String): Boolean =
    if needle.isEmpty then true
    else if text.contains(needle) then true
    else
      val n    = needle.length
      val last = text.length - n
      var i    = 0
      var hit  = false
      while !hit && i <= last do
        hit = text.regionMatches(true, i, needle, 0, n)
        i += 1
      hit
