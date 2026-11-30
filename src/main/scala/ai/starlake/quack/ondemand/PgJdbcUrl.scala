package ai.starlake.quack.ondemand

import java.net.URLEncoder
import java.nio.charset.StandardCharsets

/** Builds PostgreSQL JDBC URLs and forwards optional TLS parameters from the manager environment.
  *
  * pgjdbc does not read libpq's `PGSSLMODE` / `PGSSLROOTCERT` environment variables on its own,
  * unlike DuckDB's postgres extension. Reading them (with `QOD_PG_SSLMODE` /
  * `QOD_PG_SSLROOTCERT` as aliases) keeps manager JDBC connections and Quack node libpq
  * connections consistent on managed Postgres services (such as AWS RDS) that require
  * `sslmode=verify-full` with a custom CA bundle.
  */
object PgJdbcUrl:

  private val ValidSslModes: Set[String] =
    Set("disable", "allow", "prefer", "require", "verify-ca", "verify-full")

  def build(
      host: String,
      port: String,
      dbName: String,
      encodeDbName: Boolean = false,
      env: String => Option[String] = k => sys.env.get(k)
  ): String =
    val dbPart =
      if encodeDbName then URLEncoder.encode(dbName, StandardCharsets.UTF_8) else dbName
    val base = s"jdbc:postgresql://$host:$port/$dbPart"
    val sslMode = env("QOD_PG_SSLMODE")
      .orElse(env("PGSSLMODE"))
      .map(_.trim)
      .filter(_.nonEmpty)
    sslMode.foreach { m =>
      require(
        ValidSslModes.contains(m),
        s"Unsupported Postgres sslmode '$m' (expected one of: ${ValidSslModes.toList.sorted.mkString(", ")})"
      )
    }
    val sslRootCert = env("QOD_PG_SSLROOTCERT")
      .orElse(env("PGSSLROOTCERT"))
      .map(_.trim)
      .filter(_.nonEmpty)

    val params = List(
      sslMode.map(m => s"sslmode=${enc(m)}"),
      sslRootCert.map(p => s"sslrootcert=${enc(p)}")
    ).flatten

    if params.isEmpty then base else s"$base?${params.mkString("&")}"

  private def enc(v: String): String =
    URLEncoder.encode(v, StandardCharsets.UTF_8)
