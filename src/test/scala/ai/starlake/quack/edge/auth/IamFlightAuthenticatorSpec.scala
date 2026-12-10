package ai.starlake.quack.edge.auth

import ai.starlake.quack.{FlightIamConfig, FlightIamMapping}
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.net.http.HttpRequest
import java.nio.charset.StandardCharsets.UTF_8
import java.time.{Clock, Instant, ZoneOffset}
import java.util.Base64

object IamFlightAuthenticatorSpec:
  val RoleArn   = "arn:aws:iam::123456789012:role/ExampleReader"
  val CallerArn = "arn:aws:sts::123456789012:assumed-role/ExampleReader/session"
  val Audience  = "warehouse.example.com"
  val Region    = "us-east-1"
  val Now       = Clock.fixed(Instant.parse("2026-01-02T03:04:30Z"), ZoneOffset.UTC)
  val Query     =
    "Action=GetCallerIdentity&Version=2011-06-15&X-Amz-Algorithm=AWS4-HMAC-SHA256" +
      "&X-Amz-Credential=EXAMPLEACCESSKEY0001%2F20260102%2Fus-east-1%2Fsts%2Faws4_request" +
      "&X-Amz-Date=20260102T030400Z&X-Amz-Expires=60" +
      "&X-Amz-SignedHeaders=host%3Bx-qod-iam-audience&X-Amz-Security-Token=example%2B%2F%3D" +
      s"&X-Amz-Signature=${"a" * 64}"

  def proof(query: String = Query): String =
    IamFlightAuthenticator.Prefix + Base64.getUrlEncoder
      .withoutPadding()
      .encodeToString(query.getBytes(UTF_8))

  def identity(arn: String = CallerArn, account: String = "123456789012"): String =
    s"""{"GetCallerIdentityResponse":{"GetCallerIdentityResult":{"Account":"$account","Arn":"$arn"}}}"""

class IamFlightAuthenticatorSpec extends AnyFlatSpec with Matchers:
  import IamFlightAuthenticatorSpec.*

  private val config =
    FlightIamConfig(Region, Audience, List(FlightIamMapping("acme", RoleArn, "reader")))
  private val rejected = Left(AuthFailure.InvalidCredentials(IamFlightAuthenticator.Refused))

  "IAM Flight authentication" should "forward the signed query only to the configured regional STS endpoint" in {
    val auth = new IamFlightAuthenticator(
      config,
      Now,
      request => {
        request.method() shouldBe "GET"
        request.uri().toString shouldBe s"https://sts.$Region.amazonaws.com/?$Query"
        request.headers().firstValue("x-qod-iam-audience").orElseThrow() shouldBe Audience
        request.headers().firstValue("Accept").orElseThrow() shouldBe "application/json"
        Right(200 -> identity())
      }
    )
    auth.authenticate("acme", proof()) shouldBe
      Right(AuthenticatedProfile("reader", "user", Set.empty, Map.empty, "iam", Some("acme")))
  }

  it should "reject malformed, ambiguous, stale or incorrectly scoped requests before contacting STS" in {
    val auth    = new IamFlightAuthenticator(config, Now, _ => fail("unexpected STS call"))
    val invalid = List(
      "https://example.com/?" + Query,
      Query + "&Action=GetCallerIdentity",
      Query + "&action=GetCallerIdentity",
      Query + "&%41ction=GetCallerIdentity",
      Query + "&extra=1",
      Query.replace("GetCallerIdentity", "AssumeRole"),
      Query.replace("us-east-1", "us-west-2"),
      Query.replace("%2Fsts%2F", "%2Fiam%2F"),
      Query.replace("030400Z", "030330Z"),
      Query.replace("030400Z", "030436Z"),
      Query.replace("20260102T030400Z", "20260132T030400Z"),
      Query.replace("Expires=60", "Expires=61"),
      Query.replace("Expires=60", "Expires=0"),
      Query.replace("host%3Bx-qod-iam-audience", "host"),
      Query.replace("example%2B", "example%ZZ"),
      Query.replace("example%2B", s"${"x" * 13000}%2B")
    )
    invalid.foreach(query => auth.authenticate("acme", proof(query)) shouldBe rejected)
    auth.authenticate("acme", IamFlightAuthenticator.Prefix + "!") shouldBe rejected
  }

  it should "resolve only explicitly mapped assumed roles in the selected tenant" in {
    val identityResponses = List(
      identity("arn:aws:sts::000000000000:assumed-role/ExampleReader/session", "000000000000"),
      identity("arn:aws:iam::123456789012:user/ExampleReader"),
      identity("arn:aws:sts::123456789012:assumed-role/OtherRole/ExampleReader"),
      identity(account = "000000000000"),
      "{}"
    )
    identityResponses.foreach { body =>
      val auth = new IamFlightAuthenticator(config, Now, _ => Right(200 -> body))
      auth.authenticate("acme", proof()) shouldBe rejected
    }
    val auth = new IamFlightAuthenticator(config, Now, _ => Right(200 -> identity()))
    auth.authenticate("globex", proof()) shouldBe rejected
  }

  it should "distinguish a refused signature from a temporary STS failure without exposing the response" in {
    def verify(exchange: HttpRequest => Either[String, (Int, String)]) =
      new IamFlightAuthenticator(config, Now, exchange).authenticate("acme", proof())
    verify(_ => Right(403 -> "signature failure")) shouldBe rejected
    verify(_ => Right(302 -> "redirect")) shouldBe rejected
    verify(_ => Right(429 -> "throttled")) shouldBe Left(AuthFailure.Unavailable)
    verify(_ => Right(503 -> "server error")) shouldBe Left(AuthFailure.Unavailable)
    verify(_ => Left("transport error")) shouldBe Left(AuthFailure.Unavailable)
  }
