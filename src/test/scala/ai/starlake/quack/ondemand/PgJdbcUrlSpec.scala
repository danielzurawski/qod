package ai.starlake.quack.ondemand

import ai.starlake.quack.DefaultMetastoreConfig
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

class PgJdbcUrlSpec extends AnyFunSuite with Matchers:

  private def metastore(host: String = "localhost", database: String = "qod") =
    DefaultMetastoreConfig(host, "5432", "owner", "password", database, "main", "./ducklake")

  test("returns bare JDBC URL when no TLS env vars are set") {
    PgJdbcUrl.build("rds.internal", "5432", "qod", tls = PgTls.empty) shouldBe
      "jdbc:postgresql://rds.internal:5432/qod"
  }

  test("appends sslmode and sslrootcert from PGSSL* env vars") {
    val env = Map(
      "PGSSLMODE"     -> "verify-full",
      "PGSSLROOTCERT" -> "/etc/rds-ca/ca.pem"
    )
    PgJdbcUrl.build("rds.internal", "5432", "qod", tls = PgTls.fromEnv(env.get)) shouldBe
      "jdbc:postgresql://rds.internal:5432/qod?sslmode=verify-full&sslrootcert=%2Fetc%2Frds-ca%2Fca.pem"
  }

  test("prefers QOD_PG_SSL* over PGSSL*") {
    val env = Map(
      "PGSSLMODE"      -> "require",
      "QOD_PG_SSLMODE" -> "verify-full"
    )
    PgJdbcUrl.build("rds.internal", "5432", "qod", tls = PgTls.fromEnv(env.get)) shouldBe
      "jdbc:postgresql://rds.internal:5432/qod?sslmode=verify-full"
  }

  test("rejects unknown sslmode values") {
    an[IllegalArgumentException] should be thrownBy
      PgJdbcUrl.build("rds.internal", "5432", "qod", tls = PgTls(Some("bogus")))
  }

  test("pgjdbc receives the literal database name and CA path, including query delimiters") {
    val database = "tenant & name?sslmode=disable"
    val root     =
      java.nio.file.Paths.get("certs", "root & + # CA.pem").toAbsolutePath.normalize().toString
    val url = PgJdbcUrl.build("localhost", "5432", database, PgTls(Some("verify-full"), Some(root)))
    val properties = org.postgresql.Driver.parseURL(url, null)
    properties.getProperty("PGDBNAME") shouldBe database
    properties.getProperty("sslmode") shouldBe "verify-full"
    properties.getProperty("sslrootcert") shouldBe root
  }

  test("custom JDBC parameters and explicit TLS settings survive applying manager defaults") {
    val original =
      "jdbc:postgresql://db:5432/auth?ApplicationName=custom%20auth&connectTimeout=7&sslmode=verify-ca&sslrootcert=%2Fauth%2Fca.pem"
    val defaults = PgTls(Some("verify-full"), Some("/manager/ca.pem"))
    PgJdbcUrl.withTls(original, defaults) shouldBe original
    val properties = org.postgresql.Driver.parseURL(PgJdbcUrl.withTls(original, defaults), null)
    properties.getProperty("ApplicationName") shouldBe "custom auth"
    properties.getProperty("connectTimeout") shouldBe "7"
    properties.getProperty("sslmode") shouldBe "verify-ca"
    properties.getProperty("sslrootcert") shouldBe "/auth/ca.pem"
  }

  test("TLS defaults extend an existing URL once without changing other properties") {
    val original = "jdbc:postgresql://db:5432/auth?connectTimeout=7"
    val tls      = PgTls(Some("verify-full"), Some("/etc/CA bundle.pem"))
    val secured  = PgJdbcUrl.withTls(original, tls)
    PgJdbcUrl.withTls(secured, tls) shouldBe secured
    val properties = org.postgresql.Driver.parseURL(secured, null)
    properties.getProperty("connectTimeout") shouldBe "7"
    properties.getProperty("sslmode") shouldBe "verify-full"
    properties.getProperty("sslrootcert") shouldBe "/etc/CA bundle.pem"
  }

  test("an explicit pgjdbc ssl property keeps its own verification semantics") {
    val original = "jdbc:postgresql://db:5432/auth?ssl=true"
    val url      = PgJdbcUrl.withTls(original, PgTls(Some("require")))
    url shouldBe original
    org.postgresql.Driver.parseURL(url, null).getProperty("sslmode") shouldBe null
  }

  test("IPv6 and non-Postgres custom URLs remain valid") {
    val url = PgJdbcUrl.build("::1", "5432", "qod", PgTls.empty)
    org.postgresql.Driver.parseURL(url, null).getProperty("PGHOST") shouldBe "[::1]"
    PgJdbcUrl.withTls("jdbc:h2:mem:auth", PgTls(Some("verify-full"))) shouldBe "jdbc:h2:mem:auth"
  }

  test("the derived auth URL uses the same TLS settings as the control plane") {
    val url = PgJdbcUrl.resolveAuthUrl(
      "jdbc:postgresql://localhost:5432/qod",
      metastore(),
      PgTls(Some("verify-full"))
    )
    url shouldBe "jdbc:postgresql://localhost:5432/qod?sslmode=verify-full"
  }

  test("derived auth URLs encode special database names and bracket IPv6 like the control plane") {
    val tls = PgTls(Some("verify-full"), Some("/certs/root CA.pem"))
    for (host, database) <- List(("localhost", "qod archive"), ("::1", "qod?sslmode=disable")) do
      val config  = metastore(host, database)
      val derived = s"jdbc:postgresql://$host:5432/$database"
      val url     = PgJdbcUrl.resolveAuthUrl(derived, config, tls)
      url shouldBe PgJdbcUrl.build(host, "5432", database, tls)
      val properties = org.postgresql.Driver.parseURL(url, null)
      properties.getProperty("PGDBNAME") shouldBe database
      properties.getProperty("sslmode") shouldBe "verify-full"
  }

  test("a custom auth URL keeps its query options and explicit TLS policy") {
    val original =
      "jdbc:postgresql://localhost:5432/qod?connectTimeout=7&sslmode=verify-ca&sslrootcert=%2Fauth%2Fca.pem"
    val tls = PgTls(Some("verify-full"), Some("/manager/ca.pem"))
    PgJdbcUrl.resolveAuthUrl(original, metastore(), tls) shouldBe original
    val withOptions = "jdbc:postgresql://localhost:5432/auth?ApplicationName=custom%20auth"
    val resolved    = PgJdbcUrl.resolveAuthUrl(withOptions, metastore(), tls)
    val properties  = org.postgresql.Driver.parseURL(resolved, null)
    properties.getProperty("PGDBNAME") shouldBe "auth"
    properties.getProperty("ApplicationName") shouldBe "custom auth"
    properties.getProperty("sslmode") shouldBe "verify-full"
    properties.getProperty("sslrootcert") shouldBe "/manager/ca.pem"
  }
