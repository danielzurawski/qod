package ai.starlake.quack.ondemand

import ai.starlake.quack.{Main, ManagerConfig}
import ai.starlake.quack.boot.BootPreflight
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers
import pureconfig.ConfigSource

import java.nio.file.{Files, Paths}

class PgTlsSpec extends AnyFunSuite with Matchers:
  import Main.given

  test("both aliases resolve to one libpq policy, preferring QoD settings") {
    val env = Map(
      "QOD_PG_SSLMODE" -> " verify-full ",
      "PGSSLMODE"      -> "disable",
      "PGSSLROOTCERT"  -> "certs/root.pem"
    )
    val tls = PgTls.fromEnv(env.get)
    tls.sslMode shouldBe Some("verify-full")
    tls.nodeEnv shouldBe Map(
      "PGSSLMODE"     -> "verify-full",
      "PGSSLROOTCERT" -> Paths.get("certs/root.pem").toAbsolutePath.normalize().toString
    )
  }

  test("an explicitly empty QoD setting clears the libpq fallback like application.conf") {
    val env = Map(
      "QOD_PG_SSLMODE"     -> " ",
      "PGSSLMODE"          -> "verify-full",
      "QOD_PG_SSLROOTCERT" -> "",
      "PGSSLROOTCERT"      -> "/etc/postgres/root.pem"
    )
    PgTls.fromEnv(env.get) shouldBe PgTls.empty
  }

  test("typed configuration carries TLS separately from tenant-controlled metastore keys") {
    val config = ConfigSource
      .string("""
      quack-on-demand.defaultMetastore {
        pgSslMode = "verify-full"
        pgSslRootCert = "/etc/postgres/root.pem"
      }
    """)
      .withFallback(ConfigSource.default)
      .at("quack-on-demand")
      .loadOrThrow[ManagerConfig]
    val tls = PgTls.fromConfig(config.defaultMetastore)
    tls shouldBe PgTls(Some("verify-full"), Some("/etc/postgres/root.pem"))
    config.defaultMetastore.asMap.keySet should not contain "pgSslMode"
    config.defaultMetastore.asMap.keySet should not contain "pgSslRootCert"
  }

  test("boot accepts the six libpq modes and refuses an unknown mode") {
    Seq("disable", "allow", "prefer", "require", "verify-ca", "verify-full").foreach { mode =>
      BootPreflight.checkPgTls(PgTls(Some(mode))) shouldBe Right(())
    }
    BootPreflight.checkPgTls(PgTls(Some("verify_typo"))).left.toOption.get should include(
      "QOD_PG_SSLMODE"
    )
  }

  test("boot refuses a missing CA bundle or directory and accepts a readable file") {
    val directory = Files.createTempDirectory("qod-pg-tls-preflight-")
    val file      = directory.resolve("root CA.pem")
    try
      BootPreflight.checkPgTls(PgTls(Some("verify-full"), Some(file.toString))).isLeft shouldBe true
      BootPreflight
        .checkPgTls(PgTls(Some("verify-full"), Some(directory.toString)))
        .isLeft shouldBe true
      Files.writeString(file, "CA contents are verified by the PostgreSQL client")
      BootPreflight.checkPgTls(PgTls(Some("verify-full"), Some(file.toString))) shouldBe Right(())
    finally
      Files.deleteIfExists(file)
      Files.deleteIfExists(directory)
  }

  test("the initializer sends the same TLS settings to libpq with quoted paths") {
    val path       = Paths.get("certs", "it's a CA\\bundle.pem").toAbsolutePath.normalize().toString
    val tls        = PgTls(Some("verify-full"), Some(path))
    val connection = DuckLakeInitializer.initializerConnstr("db", "5432", "qod", "owner", tls)
    connection should include("sslmode='verify-full'")
    connection should include(s"sslrootcert=${CatalogPgSecret.libpqValue(path)}")
    connection should include("lock_timeout")
    connection should not include "password="
  }

  test("cleared libpq settings override inherited environment with client defaults") {
    val connection =
      DuckLakeInitializer.initializerConnstr("db", "5432", "qod", "owner", PgTls.empty)
    connection should include("sslmode='prefer'")
    connection should include("sslrootcert=''")
  }
