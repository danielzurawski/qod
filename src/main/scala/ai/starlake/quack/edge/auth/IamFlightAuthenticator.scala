package ai.starlake.quack.edge.auth

import ai.starlake.quack.FlightIamConfig
import ai.starlake.quack.edge.BoundedHttp
import io.circe.parser.parse

import java.net.{URI, URLDecoder}
import java.net.http.HttpRequest
import java.nio.charset.StandardCharsets.UTF_8
import java.time.{Clock, Instant}
import java.time.format.{DateTimeFormatter, ResolverStyle}
import java.util.Base64
import scala.util.Try

final class IamFlightAuthenticator private[quack] (
    config: FlightIamConfig,
    clock: Clock,
    exchange: HttpRequest => Either[String, (Int, String)]
):
  import IamFlightAuthenticator.*

  private val users  = config.mappings.map(m => (m.tenant, m.roleArn) -> m.username).toMap
  private val suffix =
    if config.region.startsWith("cn-") then "amazonaws.com.cn" else "amazonaws.com"
  private val endpoint = s"https://sts.${config.region}.$suffix/"

  def authenticate(tenant: String, proof: String): Either[AuthFailure, AuthenticatedProfile] =
    for
      query    <- validatedQuery(proof).toRight(Invalid)
      response <- exchange(
        HttpRequest
          .newBuilder(URI.create(s"$endpoint?$query"))
          .header(AudienceHeader, config.audience)
          .header("Accept", "application/json")
          .GET()
          .build()
      ).left.map(_ => AuthFailure.Unavailable)
      (status, body) = response
      _ <- Either.cond(
        status == 200,
        (),
        if status == 429 || status >= 500 then AuthFailure.Unavailable else Invalid
      )
      role     <- roleArn(body).toRight(Invalid)
      username <- users.get((tenant, role)).toRight(Invalid)
    yield AuthenticatedProfile(username, "user", Set.empty, Map.empty, "iam", Some(tenant))

  private def validatedQuery(proof: String): Option[String] =
    val now = clock.instant()
    for
      ifProof <- Option.when(proof.startsWith(Prefix) && proof.length <= 12288)(proof)
      encoded = ifProof.stripPrefix(Prefix)
      if encoded.matches("[A-Za-z0-9_-]+")
      raw <- Try(new String(Base64.getUrlDecoder.decode(encoded), UTF_8)).toOption
      if raw.matches("[A-Za-z0-9._~%=&/-]+")
      params <- parseQuery(raw)
      if params.keySet == RequiredParams || params.keySet == RequiredParams + "X-Amz-Security-Token"
      if params("Action") == "GetCallerIdentity" && params("Version") == "2011-06-15"
      if params("X-Amz-Algorithm") == "AWS4-HMAC-SHA256"
      if params("X-Amz-SignedHeaders") == s"host;$AudienceHeader"
      if params("X-Amz-Signature").matches("[a-f0-9]{64}")
      date = params("X-Amz-Date")
      if date.matches("[0-9]{8}T[0-9]{6}Z")
      if credentialScopeMatches(params("X-Amz-Credential"), date)
      signedAt <- Try(Instant.from(SigningTime.parse(date))).toOption
      seconds  <- params("X-Amz-Expires").toIntOption.filter(s => s >= 1 && s <= 60)
      if !signedAt.isAfter(now.plusSeconds(5)) && now.isBefore(signedAt.plusSeconds(seconds.toLong))
    yield raw

  private def credentialScopeMatches(credential: String, date: String): Boolean =
    credential.split("/", -1).toList match
      case key :: day :: region :: "sts" :: "aws4_request" :: Nil =>
        key.matches("[A-Z0-9]{16,128}") && day == date.take(8) && region == config.region
      case _ => false

object IamFlightAuthenticator:
  val Prefix                 = "qod_iam_v1_"
  val Refused                = "invalid or unmapped AWS IAM credential"
  private val Invalid        = AuthFailure.InvalidCredentials(Refused)
  private val AudienceHeader = "x-qod-iam-audience"
  private val SigningTime    =
    DateTimeFormatter.ofPattern("uuuuMMdd'T'HHmmssX").withResolverStyle(ResolverStyle.STRICT)
  private val RequiredParams = Set(
    "Action",
    "Version",
    "X-Amz-Algorithm",
    "X-Amz-Credential",
    "X-Amz-Date",
    "X-Amz-Expires",
    "X-Amz-SignedHeaders",
    "X-Amz-Signature"
  )
  private val AssumedRole =
    """arn:(aws|aws-cn|aws-us-gov):sts::([0-9]{12}):assumed-role/([A-Za-z0-9_+=,.@-]{1,64})/[^/]+""".r

  def apply(config: FlightIamConfig): IamFlightAuthenticator =
    val exchanges = new BoundedHttp.Exchanges(32)
    new IamFlightAuthenticator(
      config,
      Clock.systemUTC(),
      request =>
        BoundedHttp.send(
          request,
          8192,
          5000L,
          "AWS STS",
          exchanges,
          secret = Some(request.uri().getRawQuery)
        )
    )

  private def parseQuery(raw: String): Option[Map[String, String]] =
    val pairs = raw.split("&", -1).toList.map(_.split("=", 2))
    if !pairs.forall(pair => pair.length == 2 && pair(1).nonEmpty) then None
    else
      Try(pairs.map(pair => pair(0) -> URLDecoder.decode(pair(1), UTF_8)).toMap).toOption
        .filter(_.size == pairs.size)

  private def roleArn(body: String): Option[String] =
    for
      json <- parse(body).toOption
      identity = json.hcursor
        .downField("GetCallerIdentityResponse")
        .downField("GetCallerIdentityResult")
      account <- identity.get[String]("Account").toOption
      arn     <- identity.get[String]("Arn").toOption
      role    <- arn match
        case AssumedRole(partition, `account`, name) =>
          Some(s"arn:$partition:iam::$account:role/$name")
        case _ => None
    yield role
