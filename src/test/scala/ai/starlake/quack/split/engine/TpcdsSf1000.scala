package ai.starlake.quack.split.engine

import java.nio.file.{Files, Path, Paths}

/** TPC-DS at scale factor 1000 as the benchmark of 2026-12-07 wrote it into DuckLake: the 24 tables
  * in one schema, `by_key`. Each of the ten largest is declared sorted by its key and written as 64
  * to 576 files sorted by it, in key order, two neighbouring files sharing at most one value of it
  * (`store_sales` in 576 files by `ss_ticket_number`, `inventory` in 64 by `inv_date_sk`, ...); the
  * fourteen others are one unsorted file each. Its facts and catalog are recorded from a `pg_dump`
  * of the catalog ([[TpcdsSf1000RecordingSpec]]) with no byte of the data read, and planned by
  * [[TpcdsLakePlanSpec]].
  */
object TpcdsSf1000:

  /** The scale factor the benchmark wrote. */
  val Sf: Int = 1000

  /** One folder per schema: `catalog.json`, one `<name>.facts` per query, `outcomes.txt` and one
    * `graphs/<name>.json` per query. The texts are in `queries`.
    */
  val Dir: Path = Paths.get("src/test/resources/engine/tpcds-sf1000")

  val Schemas: List[String] = List("by_key")

  /** The 99 query names, `q01` to `q99`. */
  val Queries: List[String] = (1 to 99).map(i => f"q$i%02d").toList

  /** DuckDB v2.0.1's 99 TPC-DS texts (`tpcds_queries()`), q09's thresholds scaled to scale factor
    * 1000, as the benchmark ran them.
    */
  val QueryDir: Path = Dir.resolve("queries")

  def query(name: String): String = Files.readString(QueryDir.resolve(s"$name.sql"))

  /** Every query's text by its name. */
  lazy val Texts: Map[String, String] = Queries.map(q => q -> query(q)).toMap

  /** The 24 TPC-DS tables. */
  val Tables: List[String] = List(
    "store_sales",
    "store_returns",
    "catalog_sales",
    "catalog_returns",
    "web_sales",
    "web_returns",
    "inventory",
    "customer",
    "customer_address",
    "customer_demographics",
    "date_dim",
    "household_demographics",
    "item",
    "promotion",
    "store",
    "warehouse",
    "web_site",
    "web_page",
    "call_center",
    "catalog_page",
    "time_dim",
    "reason",
    "ship_mode",
    "income_band"
  )
