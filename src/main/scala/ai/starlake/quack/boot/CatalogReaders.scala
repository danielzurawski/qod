package ai.starlake.quack.boot

import ai.starlake.quack.ondemand.PgTls
import ai.starlake.quack.ondemand.catalog.{DuckLakeCatalogReader, ReaderCacheSweeper}
import ai.starlake.quack.split.SplitCatalog

/** Cached per-tenant-db DuckLake catalog readers, extracted from Main.bootManager.
  *
  * Only meaningful in postgres mode: the DuckLake catalog tables (ducklake_schema, ducklake_table,
  * ...) only exist in a Postgres metastore. One reader per tenant-db, cached so we don't reopen
  * Hikari on every request; `metastoreOf` reads the effective metastore (default <- tenant
  * overrides) the same way PoolSupervisor does for spawn-node. Each reader carries the
  * [[SplitCatalog]] the split decision reads through its data source, so both go together.
  *
  * Eviction has two triggers:
  *   - `evict` is plugged into the supervisor's onTenantDbDeleted/onTenantDbChanged hooks:
  *     tenant-db delete (or cascaded delete via deleteTenant) both removes the entry and closes the
  *     underlying HikariCP pool. Same hook covers an operator deleting + recreating a tenant-db to
  *     rotate Postgres credentials -- the new reader picks up the new metastore on the next call.
  *   - An idle-eviction sweeper backstop: thousands of self-serve tenant-dbs would otherwise pin
  *     one HikariCP pool each forever. Runs process-local on every replica (not HA-singleton-gated)
  *     since the cache itself is process-local. `catalogReader.sweepIntervalMin` /
  *     `catalogReader.idleEvictMin` (QOD_CATALOG_READER_SWEEP_MIN /
  *     QOD_CATALOG_READER_IDLE_EVICT_MIN) tune the cadence and threshold.
  */
final class CatalogReaders(
    metastoreOf: (String, String) => Map[String, String],
    idleEvictMin: Long,
    sweepIntervalMin: Long,
    tls: PgTls = PgTls.fromEnv()
):
  private val cache =
    new java.util.concurrent.ConcurrentHashMap[
      (String, String),
      ReaderCacheSweeper.Entry[CatalogReaders.Held]
    ]()

  private val sweeper =
    new ReaderCacheSweeper[(String, String), CatalogReaders.Held](
      cache,
      closeReader = _.reader.close(),
      idleEvict = java.time.Duration.ofMinutes(idleEvictMin)
    )

  private val sweeperExecutor =
    java.util.concurrent.Executors.newSingleThreadScheduledExecutor { r =>
      val t = new Thread(r, "qod-catalog-reader-sweeper")
      t.setDaemon(true)
      t
    }
  sweeperExecutor.scheduleAtFixedRate(
    () => sweeper.sweep(): Unit,
    sweepIntervalMin,
    sweepIntervalMin,
    java.util.concurrent.TimeUnit.MINUTES
  )

  private def held(tenant: String, tenantDb: String): CatalogReaders.Held =
    val entry = cache.computeIfAbsent(
      (tenant, tenantDb),
      { case (t, td) =>
        new ReaderCacheSweeper.Entry(CatalogReaders.Held.of(metastoreOf(t, td), tls))
      }
    )
    entry.lastAccess = java.time.Instant.now()
    entry.reader

  def get(tenant: String, tenantDb: String): DuckLakeCatalogReader = held(tenant, tenantDb).reader

  /** The split decision's reads of the tenant-db's catalog, through its reader's two connections.
    */
  def splitCatalog(tenant: String, tenantDb: String): SplitCatalog = held(tenant, tenantDb).split

  def evict(tenant: String, tenantDb: String): Unit =
    val removed = cache.remove((tenant, tenantDb))
    if removed != null then
      try removed.reader.reader.close()
      catch case _: Throwable => ()

  /** Shutdown-hook teardown: stop the idle-eviction sweeper before tearing down the cache it
    * sweeps, then close every cached reader's Hikari pool. The map shouldn't see new entries past
    * this point because serve() has already returned, but iterate defensively.
    */
  def closeAllAndShutdown(): Unit =
    sweeperExecutor.shutdownNow(): Unit
    val it = cache.values.iterator()
    while it.hasNext do
      val r = it.next()
      try r.reader.reader.close()
      catch case _: Throwable => ()
    cache.clear()

object CatalogReaders:

  /** A cached reader and the SplitCatalog over its data source: dropped and closed together. */
  final case class Held(reader: DuckLakeCatalogReader, split: SplitCatalog)

  object Held:
    def of(meta: Map[String, String], tls: PgTls = PgTls.fromEnv()): Held =
      val reader = DuckLakeCatalogReader(meta, tls)
      Held(reader, new SplitCatalog(reader.dataSource, catalogKey(meta)))

  /** The catalog database a SplitCatalog's caches are keyed by: its server and its name. */
  def catalogKey(meta: Map[String, String]): String =
    s"${meta.getOrElse("pgHost", "")}:${meta.getOrElse("pgPort", "")}/${meta.getOrElse("dbName", "")}"
