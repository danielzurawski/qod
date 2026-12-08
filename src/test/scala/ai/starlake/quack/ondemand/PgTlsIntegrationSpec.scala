package ai.starlake.quack.ondemand

import ai.starlake.quack.model.{FederatedSource, Tenant, TenantDb, TenantDbKind}
import ai.starlake.quack.ondemand.state.{
  FederatedSourceStore,
  LiquibaseRunner,
  PatStore,
  PostgresControlPlaneStore,
  PostgresDbAdmin,
  UserStore
}
import io.zonky.test.db.postgres.embedded.EmbeddedPostgres
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import java.io.IOException
import java.nio.file.{Files, Path}
import java.nio.file.attribute.PosixFilePermissions
import java.security.KeyStore
import java.sql.{Connection, DriverManager, SQLException}
import java.util.{Base64, Locale}
import javax.net.ssl.SSLException
import scala.jdk.CollectionConverters.*
import scala.util.Using

/** Exercises pgjdbc's certificate checks and the shared control-plane transaction against an
  * isolated TLS server. No externally running Postgres, psql, or production credentials are used.
  */
class PgTlsIntegrationSpec extends AnyFunSuite with Matchers with BeforeAndAfterAll:
  private var postgres: PgTlsTestServer = null

  override protected def beforeAll(): Unit =
    super.beforeAll()
    postgres = PgTlsTestServer.start()

  override protected def afterAll(): Unit =
    try if postgres != null then postgres.close()
    finally super.afterAll()

  test("verify-full accepts the trusted CA and establishes an encrypted connection") {
    postgres.withConnection(postgres.tls) { conn =>
      Using.resource(conn.createStatement()) { statement =>
        Using.resource(
          statement.executeQuery("SELECT ssl FROM pg_stat_ssl WHERE pid = pg_backend_pid()")
        ) { result =>
          result.next() shouldBe true
          result.getBoolean(1) shouldBe true
        }
      }
    }
  }

  test("verify-full rejects an unrelated CA") {
    val error = intercept[SQLException] {
      postgres.withConnection(postgres.wrongCaTls)(_ => fail("the unrelated CA was accepted"))
    }
    hasSslCause(error) shouldBe true
  }

  test("verify-full rejects a host not named by the trusted server certificate") {
    val error = intercept[SQLException] {
      postgres.withConnection(postgres.tls, host = "127.0.0.1") { _ =>
        fail("the certificate names localhost only")
      }
    }
    error.getMessage.toLowerCase(Locale.ROOT) should include("hostname")
  }

  test("the control-plane store factory applies certificate verification") {
    val error = intercept[Exception] {
      val store = PostgresControlPlaneStore.fromDefaultMetastore(
        postgres.metastore,
        tls = postgres.wrongCaTls
      )
      try store.listTenants()
      finally store.close()
    }
    hasSslCause(error) shouldBe true
  }

  test("the user and PAT store factories apply certificate verification") {
    val userError = intercept[Exception] {
      val store = UserStore.fromDefaultMetastore(postgres.metastore, tls = postgres.wrongCaTls)
      store.close()
    }
    hasSslCause(userError) shouldBe true
    val patError = intercept[Exception] {
      val store = PatStore.fromDefaultMetastore(postgres.metastore, tls = postgres.wrongCaTls)
      store.close()
    }
    hasSslCause(patError) shouldBe true
  }

  test("database administration verifies the server certificate before connecting") {
    val trusted = PostgresDbAdmin.fromDefaultMetastore(postgres.metastore, tls = postgres.tls)
    trusted.holdsAnything("qod_tls") shouldBe Right(true)
    val untrusted = PostgresDbAdmin.fromDefaultMetastore(
      postgres.metastore,
      tls = postgres.wrongCaTls
    )
    untrusted.holdsAnything("qod_tls").left.toOption.exists { error =>
      error.toLowerCase(Locale.ROOT).contains("ssl")
    } shouldBe true
    untrusted.createDatabase("qod_untrusted").isLeft shouldBe true
  }

  test("TLS-configured control-plane and federation stores commit one shared transaction") {
    withStores { (store, federation) =>
      store.atomically {
        seedDatabase(store, "commit")
        federation.upsertSource(source("commit"))
        federation.getSource("td-commit", "commit").map(_.id) shouldBe Some("src-commit")
      }
      store.listTenants().map(_.id) should contain("t-commit")
      federation.getSource("td-commit", "commit").map(_.id) shouldBe Some("src-commit")
    }
  }

  test("TLS-configured federation writes roll back with their control-plane transaction") {
    withStores { (store, federation) =>
      val error = intercept[IllegalStateException] {
        store.atomically {
          seedDatabase(store, "rollback")
          federation.upsertSource(source("rollback"))
          throw new IllegalStateException("rollback probe")
        }
      }
      error.getMessage shouldBe "rollback probe"
      store.listTenants().map(_.id) should not contain "t-rollback"
      federation.getSource("td-rollback", "rollback") shouldBe None
    }
  }

  private def withStores(test: (PostgresControlPlaneStore, FederatedSourceStore) => Unit): Unit =
    val store = PostgresControlPlaneStore.fromDefaultMetastore(
      postgres.metastore,
      tls = postgres.tls
    )
    try
      val federation = new FederatedSourceStore(postgres.url(postgres.tls), "postgres", "postgres")
      test(store, federation)
    finally store.close()

  private def seedDatabase(store: PostgresControlPlaneStore, name: String): Unit =
    store.upsertTenant(Tenant(id = s"t-$name", displayName = name))
    store.upsertTenantDb(
      TenantDb(
        id = s"td-$name",
        tenantId = s"t-$name",
        name = name,
        kind = TenantDbKind.InMemory,
        metastore = Map.empty,
        dataPath = ""
      )
    )

  private def source(name: String): FederatedSource =
    FederatedSource(s"src-$name", s"td-$name", name, "SELECT 1;")

  private def hasSslCause(error: Throwable): Boolean =
    Iterator.iterate(error)(_.getCause).takeWhile(_ != null).exists(_.isInstanceOf[SSLException])

private final class PgTlsTestServer(
    root: Path,
    server: EmbeddedPostgres,
    ca: Path,
    wrongCa: Path
) extends AutoCloseable:
  val tls: PgTls        = PgTls(sslMode = Some("verify-full"), sslRootCert = Some(ca.toString))
  val wrongCaTls: PgTls = tls.copy(sslRootCert = Some(wrongCa.toString))
  val metastore: Map[String, String] = Map(
    "pgHost"     -> "localhost",
    "pgPort"     -> server.getPort.toString,
    "pgUser"     -> "postgres",
    "pgPassword" -> "postgres",
    "dbName"     -> "qod_tls"
  )

  def url(policy: PgTls, host: String = "localhost", database: String = "qod_tls"): String =
    PgJdbcUrl.build(host, server.getPort.toString, database, tls = policy)

  def withConnection[A](policy: PgTls, host: String = "localhost")(f: Connection => A): A =
    Using.resource(DriverManager.getConnection(url(policy, host), "postgres", "postgres"))(f)

  def initialize(): Unit =
    Using.resource(
      DriverManager.getConnection(url(tls, database = "postgres"), "postgres", "postgres")
    ) { conn =>
      Using.resource(conn.createStatement())(_.execute("CREATE DATABASE qod_tls"))
    }
    LiquibaseRunner.fromDefaultMetastore(metastore, tls = tls).run()

  override def close(): Unit =
    try server.close()
    finally PgTlsTestServer.removeTree(root)

private object PgTlsTestServer:
  private val Password = "test-password"

  def start(): PgTlsTestServer =
    val root                      = Files.createTempDirectory("qod-pg-tls-")
    val log                       = root.resolve("postgres.log")
    var started: EmbeddedPostgres = null
    try
      val good       = identity(root, "server", "localhost")
      val bad        = identity(root, "unrelated", "unrelated.example")
      val serverCert = root.resolve("server-cert.pem")
      val ca         = root.resolve("server ca.pem")
      val wrongCa    = root.resolve("unrelated-ca.pem")
      val key        = root.resolve("server-key.pem")
      writePem(serverCert, "CERTIFICATE", good.getCertificate("server").getEncoded)
      // pg_ctl splits Zonky's server options on spaces. Use paths relative to its data directory
      // while exercising a spaced absolute CA path in every JDBC connection.
      Files.copy(serverCert, ca)
      writePem(wrongCa, "CERTIFICATE", bad.getCertificate("unrelated").getEncoded)
      writePem(key, "PRIVATE KEY", good.getKey("server", Password.toCharArray).getEncoded)
      if Files.getFileStore(key).supportsFileAttributeView("posix") then
        Files.setPosixFilePermissions(key, PosixFilePermissions.fromString("rw-------"))
      started = EmbeddedPostgres
        .builder()
        .setDataDirectory(root.resolve("data"))
        .setErrorRedirector(ProcessBuilder.Redirect.appendTo(log.toFile))
        .setOutputRedirector(ProcessBuilder.Redirect.appendTo(log.toFile))
        .setServerConfig("listen_addresses", "127.0.0.1")
        .setServerConfig("unix_socket_directories", "")
        .setServerConfig("ssl", "on")
        .setServerConfig("ssl_cert_file", "../server-cert.pem")
        .setServerConfig("ssl_key_file", "../server-key.pem")
        .setConnectConfig("sslmode", "verify-full")
        .setConnectConfig("sslrootcert", ca.toString)
        .start()
      val fixture = new PgTlsTestServer(root, started, ca, wrongCa)
      fixture.initialize()
      fixture
    catch
      case error: Throwable =>
        val details =
          if Files.exists(log) then Files.readString(log) else "No PostgreSQL log was written."
        try if started != null then started.close()
        finally removeTree(root)
        throw new IOException(s"TLS PostgreSQL fixture failed to start:\n$details", error)

  private def identity(root: Path, alias: String, host: String): KeyStore =
    val file    = root.resolve(s"$alias.p12")
    val keytool = Path.of(System.getProperty("java.home"), "bin", "keytool").toString
    val command = List(
      keytool,
      "-genkeypair",
      "-alias",
      alias,
      "-keyalg",
      "RSA",
      "-keysize",
      "2048",
      "-validity",
      "2",
      "-dname",
      s"CN=$host",
      "-ext",
      s"SAN=dns:$host",
      "-ext",
      "BC=ca:true",
      "-storetype",
      "PKCS12",
      "-keystore",
      file.toString,
      "-storepass",
      Password,
      "-keypass",
      Password,
      "-noprompt"
    )
    val process = new ProcessBuilder(command*).redirectErrorStream(true).start()
    val output  =
      new String(process.getInputStream.readAllBytes(), java.nio.charset.StandardCharsets.UTF_8)
    if process.waitFor() != 0 then throw new IOException(s"keytool failed: $output")
    val store = KeyStore.getInstance("PKCS12")
    Using.resource(Files.newInputStream(file))(store.load(_, Password.toCharArray))
    store

  private def writePem(path: Path, kind: String, bytes: Array[Byte]): Unit =
    val encoded = Base64.getMimeEncoder(64, Array('\n'.toByte)).encodeToString(bytes)
    Files.writeString(path, s"-----BEGIN $kind-----\n$encoded\n-----END $kind-----\n")
    ()

  def removeTree(root: Path): Unit =
    if Files.exists(root) then
      val files = Using.resource(Files.walk(root))(_.iterator().asScala.toList)
      files.sortBy(_.getNameCount).reverse.foreach(Files.deleteIfExists(_))
