package ai.starlake.quack.ondemand.storage

import ai.starlake.quack.ManagedObjectStoreConfig
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

class ManagedBucketMaskSpec extends AnyFlatSpec with Matchers:

  private val pathStyle =
    ManagedBucketMask("qod-managed", "http://127.0.0.1:19000", "managed-storage")

  private val noScheme = ManagedBucketMask("qod-managed", "127.0.0.1:19000", "managed-storage")

  private val r2 = ManagedBucketMask(
    "acme-root",
    "https://0123abcd.r2.cloudflarestorage.com",
    "managed-storage"
  )

  private val aws = ManagedBucketMask("acme-root", "", "managed-storage")

  /** Managed storage on a shared provider host with no port, as Wasabi, B2 or DO Spaces are. */
  private val wasabi = ManagedBucketMask("qod-managed", "s3.wasabisys.com", "managed-storage")

  /** A generic bucket name, as an operator may choose. */
  private val generic = ManagedBucketMask("data", "minio.internal:9000", "managed-storage")

  "ManagedBucketMask.mask" should "rewrite an s3 URL to the display bucket, keeping the prefix" in:
    pathStyle.mask("s3://qod-managed/acme_sales-0123abcd/") shouldBe
      "s3://managed-storage/acme_sales-0123abcd/"
    pathStyle.mask("data at s3://qod-managed/acme_sales-0123abcd/main/t/f.parquet, gone") shouldBe
      "data at s3://managed-storage/acme_sales-0123abcd/main/t/f.parquet, gone"

  it should "rewrite every object-store scheme to s3://<display>" in:
    for scheme <- List("s3", "S3", "s3a", "s3n", "r2", "gcs", "gs") do
      withClue(scheme) {
        pathStyle.mask(s"$scheme://qod-managed/p/x") shouldBe "s3://managed-storage/p/x"
      }

  it should "rewrite the bare bucket URL with or without a trailing slash" in:
    pathStyle.mask("s3://qod-managed") shouldBe "s3://managed-storage"
    pathStyle.mask("s3://qod-managed/") shouldBe "s3://managed-storage/"
    pathStyle.mask("'s3://qod-managed'.") shouldBe "'s3://managed-storage'."

  it should "rewrite a path-style URL on the managed endpoint, with its scheme or without" in:
    pathStyle.mask(
      "HTTP GET error on 'http://127.0.0.1:19000/qod-managed/acme_sales-0123abcd/f.parquet'"
    ) shouldBe "HTTP GET error on 's3://managed-storage/acme_sales-0123abcd/f.parquet'"
    pathStyle.mask("https://127.0.0.1:19000/qod-managed/p/") shouldBe "s3://managed-storage/p/"
    noScheme.mask("http://127.0.0.1:19000/qod-managed/p/") shouldBe "s3://managed-storage/p/"
    noScheme.mask("at 127.0.0.1:19000/qod-managed/p/") shouldBe "at s3://managed-storage/p/"
    wasabi.mask("https://s3.wasabisys.com/qod-managed/p/f") shouldBe "s3://managed-storage/p/f"
    wasabi.mask("https://s3.wasabisys.com:443/qod-managed/p/f") shouldBe
      "s3://managed-storage/p/f"

  it should "rewrite a path-style URL on the default AWS hosts" in:
    aws.mask("https://s3.amazonaws.com/acme-root/p/f") shouldBe "s3://managed-storage/p/f"
    aws.mask("https://s3.eu-west-3.amazonaws.com/acme-root/p/f") shouldBe
      "s3://managed-storage/p/f"

  it should "rewrite a virtual-hosted URL" in:
    r2.mask("GET https://acme-root.0123abcd.r2.cloudflarestorage.com/p/f.parquet failed") shouldBe
      "GET s3://managed-storage/p/f.parquet failed"
    aws.mask("https://acme-root.s3.us-east-1.amazonaws.com/p/f") shouldBe
      "s3://managed-storage/p/f"
    aws.mask("http://acme-root.s3.amazonaws.com/p/f") shouldBe "s3://managed-storage/p/f"
    pathStyle.mask("http://qod-managed.127.0.0.1:19000/p/") shouldBe "s3://managed-storage/p/"
    wasabi.mask("https://qod-managed.s3.wasabisys.com/p/") shouldBe "s3://managed-storage/p/"

  it should "never rewrite the endpoint host alone" in:
    pathStyle.mask("Could not establish connection to 127.0.0.1:19000") shouldBe
      "Could not establish connection to 127.0.0.1:19000"
    r2.mask("host 0123abcd.r2.cloudflarestorage.com unreachable") shouldBe
      "host 0123abcd.r2.cloudflarestorage.com unreachable"

  it should "leave a tenant's own bucket and endpoint on the managed provider unchanged" in:
    // A tenant admin's BYO database on her own Wasabi bucket, as the list response carries it.
    val own = List(
      """{"s3_endpoint":"s3.wasabisys.com","s3_region":"eu-central-1","s3_url_style":"path"}""",
      "CREATE SECRET own (TYPE s3, KEY_ID 'k', SECRET 's', ENDPOINT 's3.wasabisys.com')",
      "s3://alice-lake/acme_sales/",
      "https://s3.wasabisys.com/alice-lake/acme_sales/f.parquet",
      "https://alice-lake.s3.wasabisys.com/acme_sales/f.parquet"
    )
    for t <- own do withClue(t)(wasabi.mask(t) shouldBe t)

  it should "leave a path-style URL on another host alone, even with the managed bucket's name" in:
    val tenantData = List(
      "ATTACH 'https://example.com/data/f.duckdb' AS src",
      "https://raw.githubusercontent.com/data/repo/x.csv",
      "http://minio.internal:9001/data/p/x" // the managed host, another port: another service
    )
    for t <- tenantData do withClue(t)(generic.mask(t) shouldBe t)
    pathStyle.mask("https://example.com/qod-managed/x") shouldBe "https://example.com/qod-managed/x"

  it should "leave a shared public cloud host alone" in:
    val onAws = ManagedBucketMask("acme-root", "https://s3.amazonaws.com", "managed-storage")
    onAws.mask("https://s3.amazonaws.com/tenant-own/p") shouldBe
      "https://s3.amazonaws.com/tenant-own/p"
    onAws.mask("https://s3.amazonaws.com/acme-root/p") shouldBe "s3://managed-storage/p"

  it should "leave AWS hosts alone when the managed endpoint is another provider" in:
    pathStyle.mask("https://s3.amazonaws.com/qod-managed/p") shouldBe
      "https://s3.amazonaws.com/qod-managed/p"

  it should "never touch a bucket whose name merely contains the managed one" in:
    val samples = List(
      "s3://qod-managed-tenant/p/",
      "s3://my-qod-managed/p/",
      "s3://qod-managed.backup/p/",
      "s3://qod-managed2/p",
      "s3://qod-managed_x/p",
      "https://qod-managed-tenant.s3.amazonaws.com/p/",
      "https://my-qod-managed.s3.amazonaws.com/p/",
      "the qod-managed bucket",   // a bare word is no location
      "s3://other/qod-managed/p", // the managed name as a key inside another bucket
      "http://127.0.0.1:19000/qod-managed-tenant/p/" // another bucket on the managed endpoint
    )
    for s <- samples do withClue(s)(pathStyle.mask(s) shouldBe s)

  it should "rewrite every occurrence in one text" in:
    pathStyle.mask(
      "copy s3://qod-managed/a/ to s3://qod-managed/b/ via http://127.0.0.1:19000/qod-managed/c"
    ) shouldBe
      "copy s3://managed-storage/a/ to s3://managed-storage/b/ via s3://managed-storage/c"

  it should "return the same instance when the text cannot hold the bucket" in:
    val text = "nothing of the managed location here, only 127.0.0.1:19000"
    pathStyle.mask(text) should be theSameInstanceAs text

  it should "be idempotent" in:
    val texts = List(
      "s3://qod-managed/p/",
      "http://127.0.0.1:19000/qod-managed/p/ and 127.0.0.1:19000",
      "https://acme-root.0123abcd.r2.cloudflarestorage.com/p",
      "nothing here"
    )
    for m <- List(pathStyle, r2, aws); t <- texts do
      withClue(t)(m.mask(m.mask(t)) shouldBe m.mask(t))

  it should "be idempotent when the display name extends the bucket name" in:
    val m    = ManagedBucketMask("managed", "", "managed-storage")
    val once = m.mask("s3://managed/p/")
    once shouldBe "s3://managed-storage/p/"
    m.mask(once) shouldBe once

  it should "handle null and empty text" in:
    pathStyle.mask("") shouldBe ""
    pathStyle.mask(null) shouldBe null

  // ---- the broad form: error text only -----------------------------------------------------------

  /** The texts DuckDB 2.0.1's httpfs answered against MinIO (path style, 127.0.0.1:19000). */
  private val liveTexts = List(
    "HTTP Error: HTTP HEAD error checking 's3://qod-managed/probe_missing-0123abcd/main/t/nope.parquet' (HTTP 404 Not Found)",
    "HTTP Error: HTTP GET error reading 's3://qod-managed/probe_mask-0123abcd/lake/main/t/ducklake-01a231d8-f172-7ac2-b120-c157830fbc1f.parquet' (HTTP 404 Not Found)\n\nNoSuchKey: The specified key does not exist.",
    "HTTP Error: HTTP GET error reading 's3://qod-managed/probe_mask-0123abcd/x.parquet' (HTTP 403 Forbidden)\n\nSignatureDoesNotMatch: The request signature we calculated does not match the signature you provided. Check your key and signing method.",
    "HTTP Error: HTTP GET error reading 's3://qod-managed/probe_mask-0123abcd/x.parquet' (HTTP 403 Forbidden)\n\nInvalidAccessKeyId: The Access Key Id you provided does not exist in our records.",
    "HTTP Error: HTTP PUT error uploading to 's3://qod-managed/probe_mask-0123abcd/y.parquet' (HTTP 403 Forbidden)",
    "HTTP Error: HTTP GET error listing 's3://qod-managed/probe_mask-0123abcd/' (HTTP 403 Forbidden)",
    "HTTP Error: HTTP GET error on 'http://127.0.0.1:19000/qod-managed/probe_mask-0123abcd/x.parquet' (HTTP 403 Forbidden)",
    "IO Error: Could not resolve hostname error for HTTP HEAD to 'http://qod-managed.127.0.0.1:19000/probe_mask-0123abcd/x.parquet'",
    "IO Error: Could not connect to server error for HTTP HEAD to 'http://127.0.0.1:19000/qod-managed/probe_mask-0123abcd/x.parquet'",
    // The raw S3 error bodies MinIO answered to the same requests.
    """<?xml version="1.0" encoding="UTF-8"?><Error><Code>NoSuchKey</Code><Message>The specified key does not exist.</Message><Key>probe_mask-0123abcd/gone.parquet</Key><BucketName>qod-managed</BucketName><Resource>/qod-managed/probe_mask-0123abcd/gone.parquet</Resource><RequestId>18ED2520F946E171</RequestId></Error>""",
    """<Error><Code>AccessDenied</Code><Message>Access Denied.</Message><BucketName>qod-managed</BucketName><Resource>/qod-managed</Resource></Error>"""
  )

  "ManagedBucketMask.maskError" should "leave no trace of the bucket or endpoint in httpfs's real texts" in:
    for t <- liveTexts do
      val shown = pathStyle.maskError(t)
      withClue(shown) {
        shown should not include "qod-managed"
        shown should not include "127.0.0.1:19000"
        shown should include("managed-storage")
      }
    pathStyle.maskError(liveTexts.head) shouldBe
      "HTTP Error: HTTP HEAD error checking 's3://managed-storage/probe_missing-0123abcd/main/t/nope.parquet' (HTTP 404 Not Found)"

  it should "rewrite a path-style URL on any host and the endpoint alone" in:
    pathStyle.maskError("connect to http://127.0.0.1:19999/qod-managed/p/x failed") shouldBe
      "connect to s3://managed-storage/p/x failed"
    pathStyle.maskError("Could not establish connection to 127.0.0.1:19000") shouldBe
      "Could not establish connection to managed-storage"
    pathStyle.maskError("connect to http://127.0.0.1:19000/ refused") shouldBe
      "connect to http://managed-storage/ refused"
    r2.maskError("host 0123abcd.r2.cloudflarestorage.com unreachable") shouldBe
      "host managed-storage unreachable"
    wasabi.maskError("connect to s3.wasabisys.com timed out") shouldBe
      "connect to managed-storage timed out"

  it should "rewrite the host of a host:port endpoint alone, unless it is a loopback host" in:
    generic.maskError("Could not establish connection to minio.internal port 9000") shouldBe
      "Could not establish connection to managed-storage port 9000"
    pathStyle.maskError("node at 127.0.0.1:21900") shouldBe "node at 127.0.0.1:21900"
    pathStyle.maskError("""{"host":"127.0.0.1","port":21900}""") shouldBe
      """{"host":"127.0.0.1","port":21900}"""

  it should "rewrite an ARN, the S3 XML elements, a quoted bucket and a host-relative path" in:
    pathStyle.maskError("not authorized on arn:aws:s3:::qod-managed/acme/*") shouldBe
      "not authorized on arn:aws:s3:::managed-storage/acme/*"
    pathStyle.maskError("<BucketName>qod-managed</BucketName>") shouldBe
      "<BucketName>managed-storage</BucketName>"
    pathStyle.maskError("<Resource>/qod-managed/acme/x.parquet</Resource>") shouldBe
      "<Resource>/managed-storage/acme/x.parquet</Resource>"
    pathStyle.maskError("bucket 'qod-managed' does not exist") shouldBe
      "bucket 'managed-storage' does not exist"
    pathStyle.maskError("""bucket "qod-managed" missing""") shouldBe
      """bucket "managed-storage" missing"""
    pathStyle.maskError("HTTP GET error on '/qod-managed/acme_sales-0123abcd/x.parquet'") shouldBe
      "HTTP GET error on '/managed-storage/acme_sales-0123abcd/x.parquet'"

  it should "rewrite URL-encoded spellings" in:
    pathStyle.maskError("u=s3%3A%2F%2Fqod-managed%2Facme%2Fx") shouldBe
      "u=s3%3A%2F%2Fmanaged-storage%2Facme%2Fx"
    pathStyle.maskError("u=http%3A%2F%2F127.0.0.1%3A19000%2Fqod-managed%2Facme") shouldBe
      "u=s3%3A%2F%2Fmanaged-storage%2Facme"

  it should "withhold a presigned URL's credential" in:
    val shown = pathStyle.maskError(
      "GET http://127.0.0.1:19000/qod-managed/p/x?X-Amz-Credential=qodcheck%2F20261201%2Fus-east-1%2Fs3&X-Amz-Date=1"
    )
    shown should not include "qodcheck"
    shown should include("X-Amz-Date=1")

  it should "leave a local path and a bare word alone" in:
    generic.maskError("IO Error: No files found that match the pattern '/data/in/x.csv'") shouldBe
      "IO Error: No files found that match the pattern '/data/in/x.csv'"
    pathStyle.maskError("the qod-managed bucket") shouldBe "the qod-managed bucket"

  it should "be idempotent" in:
    for t <- liveTexts do
      withClue(t)(pathStyle.maskError(pathStyle.maskError(t)) shouldBe pathStyle.maskError(t))

  // ---- bodies ----------------------------------------------------------------------------------

  "ManagedBucketMask.maskBody" should "mask error fields broadly and every other value strictly" in:
    val body =
      """{"items":[{"dataPath":"s3://qod-managed/acme_x-0123abcd/","sql":"SELECT 's3://qod-managed/a/' AS u, 'https://example.com/qod-managed/b' AS v","error":"IO Error: Could not connect to server error for HTTP HEAD to 'http://127.0.0.1:19999/qod-managed/p/x' at 127.0.0.1:19000"}]}"""
    wasabiOrPath(body) shouldBe
      """{"items":[{"dataPath":"s3://managed-storage/acme_x-0123abcd/","sql":"SELECT 's3://qod-managed/a/' AS u, 'https://example.com/qod-managed/b' AS v","error":"IO Error: Could not connect to server error for HTTP HEAD to 's3://managed-storage/p/x' at managed-storage"}]}"""

  private def wasabiOrPath(body: String) = pathStyle.maskBody(body, error = false)

  it should "mask a whole error body broadly" in:
    pathStyle.maskBody(
      """{"error":"internal","detail":"at 127.0.0.1:19000"}""",
      error = true
    ) shouldBe
      """{"error":"internal","detail":"at managed-storage"}"""

  it should "return the body itself when nothing names the managed location" in:
    val body = """{"s3_endpoint":"s3.wasabisys.com","dataPath":"s3://alice-lake/x/"}"""
    wasabi.maskBody(body, error = false) should be theSameInstanceAs body

  it should "mask a text body that is no JSON strictly" in:
    pathStyle.maskBody("see s3://qod-managed/p/ on 127.0.0.1:19000", error = false) shouldBe
      "see s3://managed-storage/p/ on 127.0.0.1:19000"

  // ---- writes ----------------------------------------------------------------------------------

  "ManagedBucketMask.writtenBack" should "keep the stored value when the masked one comes back" in:
    pathStyle.writtenBack(
      "dataPath",
      "s3://managed-storage/acme_sales-0123abcd/",
      Some("s3://qod-managed/acme_sales-0123abcd/")
    ) shouldBe Right("s3://qod-managed/acme_sales-0123abcd/")

  it should "take a value that names no display bucket as sent" in:
    pathStyle.writtenBack("initSql", "SET threads = 2", Some("SET threads = 4")) shouldBe
      Right("SET threads = 2")
    wasabi.writtenBack("s3_endpoint", "s3.wasabisys.com", Some("s3.wasabisys.com")) shouldBe
      Right("s3.wasabisys.com")

  it should "refuse a value that newly introduces the display bucket" in:
    val refused = pathStyle.writtenBack(
      "initSql",
      "SELECT * FROM 's3://managed-storage/acme_sales-0123abcd/x.parquet'; SET threads = 2",
      Some("SELECT * FROM 's3://qod-managed/acme_sales-0123abcd/x.parquet'")
    )
    refused.isLeft shouldBe true
    refused.left.toOption.get should include("initSql")
    refused.left.toOption.get should include("s3://managed-storage")
    pathStyle.writtenBack("dataPath", "s3://managed-storage/x/", None).isLeft shouldBe true

  it should "accept the display bucket where the stored value already names it" in:
    pathStyle.writtenBack(
      "dataPath",
      "s3://managed-storage/x/",
      Some("s3://managed-storage/x/")
    ) shouldBe
      Right("s3://managed-storage/x/")

  it should "accept anything when managed storage is off" in:
    ManagedBucketMask.Noop.writtenBack("dataPath", "s3://managed-storage/x/", None) shouldBe
      Right("s3://managed-storage/x/")

  // ---- configuration ---------------------------------------------------------------------------

  "ManagedBucketMask.Noop" should "change nothing" in:
    ManagedBucketMask.Noop.mask("s3://qod-managed/p/ at 127.0.0.1:19000") shouldBe
      "s3://qod-managed/p/ at 127.0.0.1:19000"
    ManagedBucketMask.Noop.maskError("s3://qod-managed/p/ at 127.0.0.1:19000") shouldBe
      "s3://qod-managed/p/ at 127.0.0.1:19000"
    ManagedBucketMask.Noop.isNoop shouldBe true
    pathStyle.isNoop shouldBe false

  "ManagedBucketMask.of" should "be a no-op when managed storage is off or absent" in:
    ManagedBucketMask.of(None).isNoop shouldBe true
    val off = ManagedObjectStoreConfig(enabled = false, bucket = "qod-managed")
    ManagedBucketMask.of(Some(off)).mask("s3://qod-managed/p/") shouldBe "s3://qod-managed/p/"

  it should "mask with the configured display bucket when managed storage is on" in:
    val on = ManagedObjectStoreConfig(
      enabled = true,
      bucket = "qod-managed",
      endpoint = "http://127.0.0.1:19000"
    )
    ManagedBucketMask.of(Some(on)).mask("s3://qod-managed/p/") shouldBe "s3://managed-storage/p/"
    ManagedBucketMask
      .of(Some(on.copy(displayBucket = "lake")))
      .mask("http://127.0.0.1:19000/qod-managed/p/") shouldBe "s3://lake/p/"

  "ManagedBucketMask.displayBucketError" should "take an S3 bucket name and refuse anything else" in:
    for ok <- List("managed-storage", "lake", "my.lake-01", "abc") do
      withClue(ok)(ManagedBucketMask.displayBucketError(ok) shouldBe None)
    for bad <- List(
        "",
        "ab",
        "Managed",
        "managed_storage",
        "-lake",
        "lake-",
        "a\"b",
        "a/b",
        "a..b",
        "192.168.1.1",
        "x" * 64
      )
    do withClue(bad)(ManagedBucketMask.displayBucketError(bad).isDefined shouldBe true)

  // ---- what the caller wrote -------------------------------------------------------------------

  /** A statement naming `guess`, and DuckDB's error for it: the literal quoted in the message and
    * the statement echoed after `LINE 1:`.
    */
  private def echoed(guess: String): (String, String) =
    val sql = s"SELECT CAST('$guess' AS INT)"
    (
      sql,
      s"Conversion Error: Could not convert string '$guess' to INT32\n\nLINE 1: $sql\n        ^"
    )

  /** Pairs of a guess at the managed location and a wrong one, spelled alike. */
  private val guesses = List(
    "s3://qod-managed/x"                   -> "s3://not-it-at/x",
    "S3://QOD-MANAGED/x"                   -> "S3://NOT-IT-AT/x",
    "qod-managed"                          -> "not-it-at",
    "http://127.0.0.1:19000/qod-managed/x" -> "http://127.0.0.1:19000/not-it-at/x",
    "127.0.0.1:19000/qod-managed"          -> "127.0.0.1:19000/not-it-at",
    "http://qod-managed.127.0.0.1:19000/x" -> "http://not-it-at.127.0.0.1:19000/x",
    "arn:aws:s3:::qod-managed"             -> "arn:aws:s3:::not-it-at",
    "s3%3A%2F%2Fqod-managed%2Fx"           -> "s3%3A%2F%2Fnot-it-at%2Fx",
    "<BucketName>qod-managed</BucketName>" -> "<BucketName>not-it-at</BucketName>",
    "https://10.1.2.3:9000/qod-managed/x"  -> "https://10.1.2.3:9000/not-it-at/x"
  )

  "ManagedBucketMask.maskError" should "answer a correct guess exactly like a wrong one" in:
    for (right, wrong) <- guesses; mask <- List(pathStyle, noScheme) do
      val (rightSql, rightErr) = echoed(right)
      val (wrongSql, wrongErr) = echoed(wrong)
      withClue(right) {
        mask.maskError(rightErr, rightSql) shouldBe rightErr
        mask.maskError(wrongErr, wrongSql) shouldBe wrongErr
      }

  it should "answer a guess at a generic bucket or its endpoint host exactly like a wrong one" in:
    for (right, wrong) <- List(
        "data"                            -> "date",
        "minio.internal"                  -> "minio.external",
        "minio.internal:9000"             -> "minio.external:9000",
        "http://minio.internal:9000/data" -> "http://minio.internal:9000/date"
      )
    do
      val (rightSql, rightErr) = echoed(right)
      val (wrongSql, wrongErr) = echoed(wrong)
      withClue(right) {
        generic.maskError(rightErr, rightSql) shouldBe rightErr
        generic.maskError(wrongErr, wrongSql) shouldBe wrongErr
      }

  it should "leave a guess DuckDB cut short in its LINE 1 excerpt" in:
    val sql     = "SELECT " + "1 + " * 30 + "CAST('s3://qod-managed/" + "a" * 120 + "' AS INT)"
    val at      = sql.indexOf("s3://qod-managed/") - 40
    val excerpt = "..." + sql.substring(at, at + 90) + "..."
    val err     = s"Conversion Error: bad\n\nLINE 1: $excerpt"
    pathStyle.maskError(err, sql) shouldBe err

  it should "still mask what the system wrote beside what the caller wrote" in:
    def answer(guess: String, system: String): (String, String) =
      val sql = s"SELECT * FROM read_parquet('$guess')"
      (sql, s"IO Error: HTTP GET error reading '$system' (HTTP 404)\n\nLINE 1: $sql")
    val system = "s3://qod-managed/acme_x-0123abcd/main/t/ducklake-1.parquet"
    val shown  = "s3://managed-storage/acme_x-0123abcd/main/t/ducklake-1.parquet"
    for guess <- List("s3://qod-managed/x", "s3://not-it-at/x", "s3://qod-managed") do
      val (sql, err) = answer(guess, system)
      withClue(guess)(pathStyle.maskError(err, sql) shouldBe answer(guess, shown)._2)

  it should "mask everything with no statement, as before" in:
    val (_, err) = echoed("s3://qod-managed/x")
    pathStyle.maskError(err, "") shouldBe err.replace("s3://qod-managed/", "s3://managed-storage/")

  "ManagedBucketMask.maskBody" should "leave query results and the caller's SQL and initSql as they are" in:
    for guess <- List("s3://qod-managed/x", "s3://not-it-at/x") do
      val (sql, err) = echoed(guess)
      val esc        = err.replace("\n", "\\n")
      val bodies     = List(
        s"""{"columns":[{"name":"u","dataType":"VARCHAR"}],"rows":[["$guess"],[null]],"truncated":false}""",
        s"""{"changes":[{"change":"insert","values":["$guess",1]}]}""",
        s"""{"statements":[{"sql":"$sql","status":"permanent","error":"$esc"}]}""",
        s"""{"initSql":"-- $guess"}"""
      )
      for body <- bodies do withClue(body)(pathStyle.maskBody(body, error = false) shouldBe body)

  it should "mask a history error the entry's statement did not write" in:
    val body =
      """{"statements":[{"sql":"SELECT * FROM t","error":"IO Error: HTTP GET error on 'http://127.0.0.1:19000/qod-managed/acme_x-0123abcd/f.parquet'"}]}"""
    pathStyle.maskBody(body, error = false) shouldBe
      """{"statements":[{"sql":"SELECT * FROM t","error":"IO Error: HTTP GET error on 's3://managed-storage/acme_x-0123abcd/f.parquet'"}]}"""

  it should "leave in an error answer what the request itself sent" in:
    for guess <- List("s3://qod-managed/x/", "s3://not-it-at/x/") do
      val request = s"""{"tenant":"acme","name":"sales","dataPath":"$guess"}"""
      val body = s"""{"error":"invalid","message":"dataPath '$guess' is outside your locations"}"""
      withClue(guess) {
        pathStyle.maskBody(body, error = true, said = request) shouldBe body
        pathStyle.maskBody(body, error = false, said = request) shouldBe body
      }
