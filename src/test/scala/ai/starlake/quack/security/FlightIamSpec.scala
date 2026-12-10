package ai.starlake.quack.security

import ai.starlake.quack.{FlightIamConfig, FlightIamMapping}
import ai.starlake.quack.edge.auth.{IamFlightAuthenticator, IamFlightAuthenticatorSpec}
import ai.starlake.quack.edge.meta.MetadataFilterRewriter
import ai.starlake.quack.edge.policy.ProtectedWriteGuard
import com.google.protobuf.Any as ProtoAny
import org.apache.arrow.flight.*
import org.apache.arrow.flight.auth2.{ClientBearerHeaderHandler, ClientIncomingAuthHeaderMiddleware}
import org.apache.arrow.flight.sql.FlightSqlClient
import org.apache.arrow.flight.sql.impl.FlightSql
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.util.concurrent.atomic.AtomicInteger

class FlightIamSpec extends AnyFlatSpec with Matchers:
  import IamFlightAuthenticatorSpec.*
  import SecurityFixtures.*

  private val sqlInfo =
    FlightDescriptor.command(
      ProtoAny.pack(FlightSql.CommandGetSqlInfo.getDefaultInstance).toByteArray
    )

  private def withEdge(
      username: String = AliceUsername,
      iamEnabled: Boolean = true,
      userEnabled: Boolean = true
  )(
      check: (FlightClient, ClientIncomingAuthHeaderMiddleware.Factory, AtomicInteger) => Unit
  ): Unit =
    val fix = freshStore()
    addGlobexTenant(fix.store)
    if !userEnabled then
      val user = fix.store.findUser(Some(TenantId), username).get
      val hash = fix.store.getPasswordHash(user.tenant, user.username).get
      fix.store.upsertUserWithHash(user.tenant, user.username, hash, user.kind, enabled = false)
    val config =
      FlightIamConfig(Region, Audience, List(FlightIamMapping(TenantId, RoleArn, username)))
    val exchanges = new AtomicInteger()
    val iam       = new IamFlightAuthenticator(
      config,
      Now,
      _ => {
        exchanges.incrementAndGet()
        Right(200 -> identity())
      }
    )
    val harness = FlightEdgeHarness.boot(
      fix.store,
      tls = true,
      wiring = FlightEdgeHarness.RouterWiring(
        spawnNodes = true,
        metadataFilterRewriter = new MetadataFilterRewriter(enabled = true),
        protectedWriteGuard = ProtectedWriteGuard.disabled
      ),
      iamAuth = Option.when(iamEnabled)(iam)
    )
    val middleware =
      new ClientIncomingAuthHeaderMiddleware.Factory(new ClientBearerHeaderHandler())
    val client = FlightClient
      .builder(harness.allocator, Location.forGrpcTls(harness.host, harness.port))
      .useTls()
      .verifyServer(false)
      .intercept(middleware)
      .build()
    try check(client, middleware, exchanges)
    finally
      client.close()
      harness.shutdown()

  private def headers(
      tenant: String = TenantId,
      superuser: Boolean = false,
      authorization: String = s"Bearer ${proof()}"
  ): HeaderCallOption =
    val headers = new FlightCallHeaders()
    headers.insert("tenant", tenant)
    headers.insert("pool", PoolName)
    headers.insert("authorization", authorization)
    if superuser then headers.insert("superuser", "true")
    new HeaderCallOption(headers)

  "an IAM Flight client" should "exchange its AWS proof once and query using the returned session bearer" in
    withEdge() { (client, middleware, exchanges) =>
      client.getInfo(sqlInfo, headers()) should not be null
      val session = middleware.getCredentialCallOption
      session should not be null
      val sql    = new FlightSqlClient(client)
      val info   = sql.execute("SELECT 1", session)
      val stream = sql.getStream(info.getEndpoints.get(0).getTicket, session)
      try stream.next() shouldBe true
      finally stream.close()
      exchanges.get() shouldBe 1
    }

  it should "refuse an IAM credential without a mapping in the selected tenant" in
    withEdge() { (client, _, _) =>
      val denied =
        intercept[FlightRuntimeException](client.getInfo(sqlInfo, headers(tenant = GlobexTenantId)))
      denied.status().code() shouldBe FlightStatusCode.UNAUTHENTICATED
    }

  it should "refuse a superuser request before contacting STS" in
    withEdge() { (client, _, exchanges) =>
      val denied =
        intercept[FlightRuntimeException](client.getInfo(sqlInfo, headers(superuser = true)))
      denied.status().code() shouldBe FlightStatusCode.UNAUTHENTICATED
      exchanges.get() shouldBe 0
    }

  it should "refuse to bind a system user even if a mapping names one" in
    withEdge(username = RootUsername) { (client, _, _) =>
      val denied = intercept[FlightRuntimeException](client.getInfo(sqlInfo, headers()))
      denied.status().code() shouldBe FlightStatusCode.UNAUTHORIZED
    }

  it should "honor existing pool permissions and account status" in {
    withEdge(username = BobUsername) { (client, _, _) =>
      val denied = intercept[FlightRuntimeException](client.getInfo(sqlInfo, headers()))
      denied.status().code() shouldBe FlightStatusCode.UNAUTHORIZED
    }
    withEdge(userEnabled = false) { (client, _, _) =>
      val denied = intercept[FlightRuntimeException](client.getInfo(sqlInfo, headers()))
      denied.status().code() shouldBe FlightStatusCode.UNAUTHORIZED
    }
  }

  it should "keep password authentication available when IAM is disabled" in
    withEdge(iamEnabled = false) { (client, _, exchanges) =>
      val denied = intercept[FlightRuntimeException](client.getInfo(sqlInfo, headers()))
      denied.status().code() shouldBe FlightStatusCode.UNAUTHENTICATED
      val password = java.util.Base64.getEncoder.encodeToString(
        s"$AliceUsername:$AlicePassword".getBytes(java.nio.charset.StandardCharsets.UTF_8)
      )
      client.getInfo(sqlInfo, headers(authorization = s"Basic $password")) should not be null
      exchanges.get() shouldBe 0
    }
