package ai.starlake.quack.ondemand

import ai.starlake.quack.DefaultMetastoreConfig

import java.nio.file.{Files, Paths}
import scala.util.control.NonFatal

/** The manager's PostgreSQL TLS policy, also applied to the libpq clients it starts. Kept outside
  * tenant metastore maps: a tenant must not select a file on the manager as its CA.
  */
final case class PgTls(
    sslMode: Option[String] = None,
    sslRootCert: Option[String] = None
):
  def validateMode: Either[String, Unit] =
    sslMode match
      case Some(mode) if !PgTls.ValidSslModes.contains(mode) =>
        Left(
          s"Unsupported Postgres sslmode '$mode' (expected one of: " +
            s"${PgTls.ValidSslModes.toList.sorted.mkString(", ")}). " +
            "Set QOD_PG_SSLMODE (or PGSSLMODE)."
        )
      case _ => Right(())

  /** Resolve relative paths before a local node changes its working directory. */
  def rootCertPath: Option[String] =
    sslRootCert.map(p => Paths.get(p).toAbsolutePath.normalize().toString)

  def nodeEnv: Map[String, String] =
    sslMode.map("PGSSLMODE" -> _).toMap ++ rootCertPath.map("PGSSLROOTCERT" -> _).toMap

  def validate: Either[String, Unit] =
    validateMode.flatMap { _ =>
      try
        rootCertPath match
          case Some(path)
              if !Files.isRegularFile(Paths.get(path)) || !Files.isReadable(Paths.get(path)) =>
            Left(
              s"Postgres root certificate '$path' is not a readable file. " +
                "Mount the CA bundle on the manager and set QOD_PG_SSLROOTCERT (or PGSSLROOTCERT)."
            )
          case _ => Right(())
      catch
        case NonFatal(_) =>
          Left("Postgres root certificate path is invalid (QOD_PG_SSLROOTCERT / PGSSLROOTCERT).")
    }

object PgTls:
  val empty: PgTls = PgTls()

  private[ondemand] val ValidSslModes: Set[String] =
    Set("disable", "allow", "prefer", "require", "verify-ca", "verify-full")

  private def nonEmpty(value: String): Option[String] = Option(value).map(_.trim).filter(_.nonEmpty)

  def fromStrings(mode: String, rootCert: String): PgTls =
    PgTls(nonEmpty(mode), nonEmpty(rootCert))

  def fromConfig(config: DefaultMetastoreConfig): PgTls =
    fromStrings(config.pgSslMode, config.pgSslRootCert)

  def fromEnv(readEnv: String => Option[String] = sys.env.get): PgTls =
    def setting(preferred: String, fallback: String): Option[String] =
      // Match application.conf: an explicitly empty QoD setting clears the libpq fallback.
      readEnv(preferred).orElse(readEnv(fallback)).flatMap(nonEmpty)
    PgTls(
      setting("QOD_PG_SSLMODE", "PGSSLMODE"),
      setting("QOD_PG_SSLROOTCERT", "PGSSLROOTCERT")
    )
