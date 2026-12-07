package ai.starlake.quack.boot

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

/** The SplitCatalog each cached catalog reader carries. No Postgres: building a reader opens no
  * connection (its pool starts empty and never fails at construction).
  */
class CatalogReadersSpec extends AnyFlatSpec with Matchers:

  private def meta(tenant: String, tenantDb: String): Map[String, String] =
    Map("pgHost" -> "127.0.0.1", "pgPort" -> "1", "dbName" -> s"${tenant}_$tenantDb")

  "CatalogReaders.splitCatalog" should "hang one SplitCatalog off each tenant-db's reader, as long as it lives" in {
    val readers = new CatalogReaders(meta, idleEvictMin = 60, sweepIntervalMin = 60)
    try
      val first = readers.splitCatalog("acme", "sales")
      readers.splitCatalog("acme", "sales") should be theSameInstanceAs first
      readers.get("acme", "sales") should be theSameInstanceAs readers.get("acme", "sales")
      readers.splitCatalog("acme", "other") should not be theSameInstanceAs(first)
      readers.evict("acme", "sales")
      readers.splitCatalog("acme", "sales") should not be theSameInstanceAs(first)
    finally readers.closeAllAndShutdown()
  }

  "CatalogReaders.catalogKey" should "name the catalog's server and database" in {
    CatalogReaders.catalogKey(meta("acme", "sales")) shouldBe "127.0.0.1:1/acme_sales"
  }
