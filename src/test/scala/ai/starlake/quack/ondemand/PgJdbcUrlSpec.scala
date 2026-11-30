package ai.starlake.quack.ondemand

import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

class PgJdbcUrlSpec extends AnyFunSuite with Matchers:

  test("returns bare JDBC URL when no TLS env vars are set") {
    PgJdbcUrl.build("rds.internal", "5432", "qod", env = _ => None) shouldBe
      "jdbc:postgresql://rds.internal:5432/qod"
  }

  test("appends sslmode and sslrootcert from PGSSL* env vars") {
    val env = Map(
      "PGSSLMODE"     -> "verify-full",
      "PGSSLROOTCERT" -> "/etc/rds-ca/ca.pem"
    )
    PgJdbcUrl.build("rds.internal", "5432", "qod", env = env.get) shouldBe
      "jdbc:postgresql://rds.internal:5432/qod?sslmode=verify-full&sslrootcert=%2Fetc%2Frds-ca%2Fca.pem"
  }

  test("prefers QOD_PG_SSL* over PGSSL*") {
    val env = Map(
      "PGSSLMODE"      -> "require",
      "QOD_PG_SSLMODE" -> "verify-full"
    )
    PgJdbcUrl.build("rds.internal", "5432", "qod", env = env.get) shouldBe
      "jdbc:postgresql://rds.internal:5432/qod?sslmode=verify-full"
  }

  test("rejects unknown sslmode values") {
    an[IllegalArgumentException] should be thrownBy {
      PgJdbcUrl.build("rds.internal", "5432", "qod", env = Map("PGSSLMODE" -> "bogus").get)
    }
  }
