package ai.starlake.quack.ondemand

import ai.starlake.quack.ondemand.storage.ManagedBucketMask
import cats.effect.IO
import cats.effect.unsafe.implicits.global
import org.http4s.{Charset, Headers, MediaType, Method, Response, Status}
import org.http4s.headers.`Content-Type`
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.nio.charset.StandardCharsets

/** The REST body rewrite for a caller who is not a superuser
  * (`ManagerServer.withManagedBucketMasked`): which answers it touches, and how.
  */
class ManagerServerBucketMaskedSpec extends AnyFlatSpec with Matchers:

  private val mask = ManagedBucketMask("qod-managed", "http://127.0.0.1:19000", "managed-storage")

  private def rewrite(
      bytes: Array[Byte],
      contentType: Option[`Content-Type`],
      status: Status = Status.Ok,
      method: Method = Method.GET,
      said: String = ""
  ): Response[IO] =
    val resp = Response[IO](status)
      .withBodyStream(fs2.Stream.emits(bytes).covary[IO])
      .withHeaders(Headers(contentType.toList))
    ManagerServer.withManagedBucketMasked(mask, method, said)(resp).unsafeRunSync()

  private def bytesOf(r: Response[IO]): Array[Byte] = r.body.compile.to(Array).unsafeRunSync()

  private val json  = Some(`Content-Type`(MediaType.application.json))
  private val named =
    """{"dataPath":"s3://qod-managed/acme_x-0123abcd/","error":"at 127.0.0.1:19000"}"""

  "The body rewrite" should "mask a JSON answer: strict values, broad error fields" in {
    val out = rewrite(named.getBytes(StandardCharsets.UTF_8), json)
    new String(bytesOf(out), StandardCharsets.UTF_8) shouldBe
      """{"dataPath":"s3://managed-storage/acme_x-0123abcd/","error":"at managed-storage"}"""
  }

  it should "leave a non-textual body byte for byte" in {
    val raw = ("PAR1" + named).getBytes(StandardCharsets.UTF_8) ++ Array[Byte](0, -1, 7)
    val out = rewrite(raw, Some(`Content-Type`(MediaType.application.`octet-stream`)))
    bytesOf(out) shouldBe raw
  }

  it should "leave a body with no Content-Type byte for byte" in {
    val raw = named.getBytes(StandardCharsets.UTF_8)
    bytesOf(rewrite(raw, None)) shouldBe raw
  }

  it should "leave an event stream and a HEAD answer alone" in {
    val raw = s"data: $named\n\n".getBytes(StandardCharsets.UTF_8)
    bytesOf(rewrite(raw, Some(`Content-Type`(MediaType.`text/event-stream`)))) shouldBe raw
    val head = rewrite(named.getBytes(StandardCharsets.UTF_8), json, method = Method.HEAD)
    bytesOf(head) shouldBe named.getBytes(StandardCharsets.UTF_8)
  }

  it should "keep the declared charset" in {
    val text = "café s3://qod-managed/acme_x-0123abcd/ fermé"
    val ct   = Some(`Content-Type`(MediaType.text.plain, Charset.`ISO-8859-1`))
    val out  = rewrite(text.getBytes(StandardCharsets.ISO_8859_1), ct)
    new String(bytesOf(out), StandardCharsets.ISO_8859_1) shouldBe
      "café s3://managed-storage/acme_x-0123abcd/ fermé"
    out.contentLength shouldBe Some(bytesOf(out).length.toLong)
  }

  it should "mask an error answer broadly" in {
    val body =
      """{"error":"internal","message":"HTTP GET error on 'http://10.0.0.9:9000/qod-managed/p/x'"}"""
    val out = rewrite(body.getBytes(StandardCharsets.UTF_8), json, Status.InternalServerError)
    new String(bytesOf(out), StandardCharsets.UTF_8) shouldBe
      """{"error":"internal","message":"HTTP GET error on 's3://managed-storage/p/x'"}"""
  }

  it should "leave a tenant's own path-style URL alone in a success" in {
    val body = """{"initSql":"ATTACH 'https://example.com/qod-managed/f.duckdb'"}"""
    bytesOf(rewrite(body.getBytes(StandardCharsets.UTF_8), json)) shouldBe
      body.getBytes(StandardCharsets.UTF_8)
  }

  it should "leave in an error answer what the request sent, a correct guess like a wrong one" in {
    for guess <- List("s3://qod-managed/x/", "s3://not-it-at/x/") do
      val request = s"""{"tenant":"acme","name":"sales","dataPath":"$guess"}"""
      val body = s"""{"error":"invalid","message":"dataPath '$guess' is outside your locations"}"""
      val out  =
        rewrite(body.getBytes(StandardCharsets.UTF_8), json, Status.BadRequest, said = request)
      withClue(guess)(new String(bytesOf(out), StandardCharsets.UTF_8) shouldBe body)
  }
