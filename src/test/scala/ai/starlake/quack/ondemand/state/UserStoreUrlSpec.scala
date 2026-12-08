package ai.starlake.quack.ondemand.state

import ai.starlake.quack.ondemand.{PgJdbcUrl, PgTls}
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

class UserStoreUrlSpec extends AnyFlatSpec with Matchers:

  "UserStore.databaseName" should "ignore TLS parameters, including slashes in the CA path" in {
    UserStore.databaseName(
      "jdbc:postgresql://db.example:5432/qod?sslmode=verify-full&sslrootcert=/certs/root.pem"
    ) shouldBe "qod"
  }

  it should "decode the database name independently of URL query parameters" in {
    val dbName = "tenant/report + archive?2026"
    val tls    = PgTls(Some("verify-full"), Some("/certs/root CA.pem"))
    val url    = PgJdbcUrl.build("db.example", "5432", dbName, tls)
    UserStore.databaseName(url) shouldBe dbName
  }

  it should "keep the plain JDBC URL behavior" in {
    UserStore.databaseName("jdbc:postgresql://localhost:5432/qod") shouldBe "qod"
  }
