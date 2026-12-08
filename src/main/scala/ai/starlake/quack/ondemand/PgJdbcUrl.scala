package ai.starlake.quack.ondemand

import ai.starlake.quack.DefaultMetastoreConfig

import java.net.{URLDecoder, URLEncoder}
import java.nio.charset.StandardCharsets

/** pgjdbc does not consume libpq's PGSSL* environment variables. Every manager-created Postgres URL
  * goes through this helper so its pools, migrations and joined transactions agree.
  */
object PgJdbcUrl:

  def build(
      host: String,
      port: String,
      dbName: String,
      tls: PgTls = PgTls.fromEnv(),
      encodeDbName: Boolean = true
  ): String =
    val dbPart  = if encodeDbName then enc(dbName) else dbName
    val address = if host.contains(":") && !host.startsWith("[") then s"[$host]" else host
    withTls(s"jdbc:postgresql://$address:$port/$dbPart", tls)

  /** application.conf derives the default auth URL before database-name encoding and IPv6
    * formatting. Rebuild that default exactly like the control-plane URL; an operator's custom URL
    * keeps its own parameters and explicit TLS settings.
    */
  def resolveAuthUrl(url: String, config: DefaultMetastoreConfig, tls: PgTls): String =
    val derived = s"jdbc:postgresql://${config.pgHost}:${config.pgPort}/${config.dbName}"
    if url == derived then build(config.pgHost, config.pgPort, config.dbName, tls)
    else withTls(url, tls)

  /** Explicit TLS parameters in a custom JDBC URL take precedence over the manager defaults. All
    * other parameters, including timeouts and application names, are preserved verbatim.
    */
  def withTls(url: String, tls: PgTls): String =
    if !url.startsWith("jdbc:postgresql:") then url
    else
      tls.validateMode.left.foreach(message => throw new IllegalArgumentException(message))
      val query = url.indexOf('?')
      val names =
        if query < 0 then Set.empty[String]
        else
          url
            .substring(query + 1)
            .split('&')
            .iterator
            .filter(_.nonEmpty)
            .map { part =>
              URLDecoder.decode(part.takeWhile(_ != '='), StandardCharsets.UTF_8)
            }
            .toSet
      val params = List(
        tls.sslMode
          .filter(_ => !names.contains("sslmode") && !names.contains("ssl"))
          .map(mode => s"sslmode=${enc(mode)}"),
        tls.rootCertPath
          .filter(_ => !names.contains("sslrootcert"))
          .map(path => s"sslrootcert=${enc(path)}")
      ).flatten
      if params.isEmpty then url
      else
        val separator =
          if query < 0 then "?" else if url.endsWith("?") || url.endsWith("&") then "" else "&"
        s"$url$separator${params.mkString("&")}"

  private def enc(v: String): String =
    URLEncoder.encode(v, StandardCharsets.UTF_8)
