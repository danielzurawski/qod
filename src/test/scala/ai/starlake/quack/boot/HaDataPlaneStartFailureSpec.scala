package ai.starlake.quack.boot

import ai.starlake.quack.{FlightConfig, Main, ManagerConfig, QuackNativeConfig}
import ai.starlake.quack.edge.config.AuthenticationConfig
import ai.starlake.quack.observability.metrics.MetricsConfig
import ai.starlake.quack.observability.metrics.MetricsConfigCodec.given
import ai.starlake.quack.ondemand.ha.HaCoordinator
import ai.starlake.quack.ondemand.state.testkit.TestPostgres
import cats.effect.{ExitCode, FiberIO, IO}
import cats.effect.unsafe.implicits.global
import org.scalatest.BeforeAndAfterAll
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import pureconfig.ConfigSource

import java.net.{InetAddress, ServerSocket}
import scala.concurrent.duration.*
import scala.util.Try

/** #406 end to end: an HA manager whose FlightSQL edge cannot bind wins the leader lock in its boot
  * tick, then must not keep it. Its boot ends in an error (the process exits non-zero) and another
  * replica can lead. Before the fix the boot parked for good with REST up and the lock held, so no
  * replica ran a leader duty.
  *
  * A fleet manager, booted in-process on a throwaway control-plane database (advisory locks are per
  * database), with its FlightSQL port held by a plain socket. Needs no fleet server and no
  * qod-node. Cancelled when the test Postgres (SL_TEST_PG_* envs) is unreachable. REST 20960,
  * verdict listener 20961, FlightSQL 31383.
  */
class HaDataPlaneStartFailureSpec extends AnyFlatSpec with Matchers with BeforeAndAfterAll:
  import Main.given

  private val RestPort   = 20960
  private val FlightPort = 31383
  private val Ceiling    = 120.seconds

  private val DbPrefix = "qod_hadataplane"
  private val dbName   = s"${DbPrefix}_test_${System.nanoTime().toHexString}"

  @volatile private var manager: FiberIO[Either[Throwable, ExitCode]]    = null
  @volatile private var bootOutcome: Option[Either[Throwable, ExitCode]] = None
  @volatile private var held: ServerSocket                               = null

  override def beforeAll(): Unit =
    if TestPostgres.reachable then TestPostgres.dropStrayTestDatabases(DbPrefix)

  override def afterAll(): Unit =
    Try(Option(manager).foreach(_.cancel.timeout(60.seconds).unsafeRunSync()))
    Try(Option(held).foreach(_.close()))
    if TestPostgres.reachable then Try(TestPostgres.dropDatabase(dbName))

  private def bootManager(): Unit =
    val overlay = ConfigSource.string(
      s"""
         |quack-on-demand {
         |  host = "127.0.0.1"
         |  port = $RestPort
         |  runtimeType = "fleet"
         |  nodeAuthz.internalUrl = "http://127.0.0.1:${RestPort + 1}"
         |  reconcileIntervalSec = 2
         |  ha { enabled = true, leaderRetrySec = 1, topologyRefreshSec = 2 }
         |  embeddedPostgres.enabled = false
         |  admin { username = "admin", password = "admin", role = "admin" }
         |  auth.management.sessionJwtSecret = "ha-dataplane-session-secret-0123456789abcdef"
         |  defaultMetastore {
         |    pgHost = "${TestPostgres.pgHost}"
         |    pgPort = "${TestPostgres.pgPort}"
         |    pgUser = "${TestPostgres.pgUser}"
         |    pgPassword = "${TestPostgres.pgPass}"
         |    dbName = "$dbName"
         |  }
         |  fleet {
         |    joinToken = "ha-dataplane"
         |    ephemeral = "fleet"
         |    autoApprove = ""
         |  }
         |}
         |quack-flightsql {
         |  host = "127.0.0.1"
         |  port = $FlightPort
         |  tlsEnabled = false
         |}
         |quack-native { enabled = false, port = 29583 }
         |""".stripMargin
    )
    val source = overlay
      .withFallback(ConfigSource.defaultApplication)
      .withFallback(ConfigSource.defaultReference)
    val mgrCfg   = source.at("quack-on-demand").loadOrThrow[ManagerConfig]
    val edgeCfg  = source.at("quack-flightsql").loadOrThrow[FlightConfig]
    val quackCfg = source.at("quack-native").loadOrThrow[QuackNativeConfig]
    val authCfg  = source.at("quack-flightsql.auth").loadOrThrow[AuthenticationConfig]
    val metrics  = source.at("quack-on-demand.metrics").loadOrThrow[MetricsConfig]
    val opa      = ai.starlake.quack.edge.config.OpaConfig
      .validate(
        source.at("quack-flightsql.opa").loadOrThrow[ai.starlake.quack.edge.config.OpaConfig]
      )
      .fold(err => throw new IllegalArgumentException(err), identity)
    mgrCfg.ha.enabled shouldBe true
    authCfg.database.jdbcUrl should endWith(s"/$dbName")
    manager = Main
      .bootManager(
        mgrCfg,
        edgeCfg,
        authCfg,
        metrics,
        opa,
        demoControlPlane = false,
        quackCfg = Some(quackCfg)
      )
      .attempt
      .flatTap(o => IO { bootOutcome = Some(o) })
      .start
      .unsafeRunSync()

  private def awaitOutcome(): Option[Either[Throwable, ExitCode]] =
    val deadline = System.nanoTime() + Ceiling.toNanos
    while bootOutcome.isEmpty && System.nanoTime() < deadline do Thread.sleep(250)
    bootOutcome

  "an HA manager whose FlightSQL edge cannot bind" should "fail its boot and leave the leader lock free" in {
    TestPostgres.ensureReachable()
    held = new ServerSocket(FlightPort, 50, InetAddress.getByName("127.0.0.1"))
    bootManager()
    val outcome = awaitOutcome()
    withClue("the boot did not end, so the process would never exit: ") {
      outcome should not be empty
    }
    outcome.get.isLeft shouldBe true
    val other = new HaCoordinator(
      TestPostgres.dbUrl(dbName),
      TestPostgres.pgUser,
      TestPostgres.pgPass,
      ai.starlake.quack.ondemand.ha.LockSession(1),
      Map.empty,
      () => ()
    )
    try
      other.tickNow()
      withClue("another replica could not take the leader lock: ") {
        other.isLeader shouldBe true
      }
    finally other.close()
  }
