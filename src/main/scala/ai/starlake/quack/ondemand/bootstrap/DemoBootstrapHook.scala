// src/main/scala/ai/starlake/quack/ondemand/bootstrap/DemoBootstrapHook.scala
package ai.starlake.quack.ondemand.bootstrap

import ai.starlake.quack.ondemand.manifest.{ConfigManifest, ManifestImporter}
import ai.starlake.quack.ondemand.state.{ControlPlaneStore, FederatedSourceStore}
import cats.effect.IO
import com.typesafe.scalalogging.LazyLogging
import io.circe.yaml.v12.parser

import scala.concurrent.duration.{DurationInt, FiniteDuration}
import scala.util.Try

/** Reads the bundled (or operator-provided) demo manifest pointed at by `QOD_BOOTSTRAP_YAML` and
  * imports it via [[ai.starlake.quack.ondemand.manifest.ManifestImporter ManifestImporter]].
  * Non-fatal at every failure boundary -- a broken YAML loses you the demo, not the manager.
  *
  * Dependencies are injected so the hook is unit-testable without touching the filesystem or the
  * real process environment.
  */
object DemoBootstrapHook extends LazyLogging:

  private val EnvKey = "QOD_BOOTSTRAP_YAML"

  /** How long the import waits for the tenant table: past it the bootstrap fails, and the leader
    * duty retries it on the next HA refresh tick.
    */
  val LockTimeout: FiniteDuration = 5.seconds

  /** Runs the hook. A manifest that cannot be read, parsed or imported is logged and the hook
    * returns Unit; a store failure, a wait for the tenant table past `lockTimeout` included, is
    * raised, so the leader duty fails and runs again on the next tick.
    *
    * @param env
    *   env-var reader (e.g. `sys.env.get`)
    * @param readFile
    *   file reader returning the manifest YAML body
    * @param store
    *   control-plane store to apply the manifest to
    * @param fedStore
    *   optional federated-source store; when provided, any federatedSources in the manifest are
    *   persisted too. Pass None to silently drop federation entries (the unit-test path uses this).
    * @param requireEncryption
    *   mirrors `quack-on-demand.requireEncryption`. A bootstrap manifest creates tenant-db rows
    *   like any other import, so it is gated by the same policy; with the knob on, a demo manifest
    *   full of plaintext databases logs its refusals and the manager boots without them, rather
    *   than quietly seeding the one thing the knob exists to prevent.
    * @param lockTimeout
    *   how long an import into a store that looks empty waits for other tenant writes
    */
  def run(
      env: String => Option[String],
      readFile: String => Try[String],
      store: ControlPlaneStore,
      fedStore: Option[FederatedSourceStore] = None,
      requireEncryption: Boolean,
      lockTimeout: FiniteDuration = LockTimeout
  ): IO[Unit] = IO.blocking {
    env(EnvKey) match
      case None =>
        logger.info(s"bootstrap: no manifest configured ($EnvKey unset)")
      case Some(path) =>
        readFile(path) match
          case scala.util.Failure(err) =>
            logger.warn(s"bootstrap: manifest '$path' not readable: ${err.getMessage}")
          case scala.util.Success(body) =>
            parser.parse(body).flatMap(_.as[ConfigManifest]) match
              case Left(parseErr) =>
                logger.warn(s"bootstrap: failed to parse manifest '$path': ${parseErr.getMessage}")
              case Right(manifest) =>
                applyIfFresh(manifest, store, fedStore, path, requireEncryption, lockTimeout)
  }

  private def applyIfFresh(
      manifest: ConfigManifest,
      store: ControlPlaneStore,
      fedStore: Option[FederatedSourceStore],
      path: String,
      requireEncryption: Boolean,
      lockTimeout: FiniteDuration
  ): Unit =
    // Any tenant already present means this store is not a fresh boot, whether or not those
    // tenants happen to be demo-named: the importer's delete-then-upsert semantics would otherwise
    // wipe REST-API-added sibling rows under a non-demo tenant. The check and the import are one
    // transaction that keeps other tenants from being created meanwhile, so a leader that runs
    // this on promotion while another replica serves REST never imports over its writes.
    try
      store.whenNoTenants(lockTimeout) {
        ManifestImporter.apply(manifest, store, fedStore, requireEncryption) match
          case Left(errs) => throw BootstrapRefused(errs)
          case Right(())  => ()
      } match
        case None =>
          logger.info(
            s"bootstrap: ${store.listTenants().size} tenant(s) already present in store, " +
              s"skipping demo bootstrap import of '$path'"
          )
        case Some(()) =>
          val fedCount = manifest.tenants.flatMap(_.tenantDbs).map(_.federatedSources.size).sum
          logger.info(
            s"bootstrap: imported manifest from '$path' " +
              s"(tenants=${manifest.tenants.size}, roles=${manifest.roles.size}, " +
              s"groups=${manifest.groups.size}, users=${manifest.users.size}, " +
              s"federatedSources=$fedCount)"
          )
    catch
      case BootstrapRefused(errs) =>
        errs.foreach(e => logger.warn(s"bootstrap: import error: $e"))

  /** Thrown out of the import's transaction to roll back every row it wrote. */
  private final case class BootstrapRefused(errs: List[String]) extends RuntimeException
