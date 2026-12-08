package ai.starlake.quack.split.engine

import ai.starlake.quack.ondemand.CatalogPgSecret
import ai.starlake.quack.ondemand.state.testkit.TestPostgres

import java.nio.file.{Path, Paths}
import java.sql.DriverManager
import scala.sys.process.Process

/** TPC-H at scale factor 1000 as a user's benchmark wrote it into DuckLake: every table twice, in
  * schema `by_key` sorted by its key and in `by_date` sorted by its date (`lineitem` in 900 and 946
  * files, `orders` in 320 and 312, each file near DuckLake's 256 MB target, `region`'s five rows in
  * the catalog). Its facts and catalog are recorded from a `pg_dump` of the catalog
  * ([[TpchSf1000RecordingSpec]]) with no byte of the data read, and planned by
  * [[TpchLakePlanSpec]].
  */
object TpchSf1000:

  /** One folder per schema: `catalog.json`, one `<name>.facts` per statement, `outcomes.txt`. */
  val Dir: Path = Paths.get("src/test/resources/engine/tpch-sf1000")

  val Schemas: List[String] = List("by_key", "by_date")

  /** Restores the `pg_dump --format=custom` file `dump` into the database `db` on the test
    * Postgres, which this creates: it never restores over a database that exists.
    */
  def restore(dump: Path, db: String): Unit =
    TestPostgres.psql("postgres", s"""CREATE DATABASE "$db"""")
    val rc = Process(
      Seq(
        "pg_restore",
        "--no-owner",
        "--no-privileges",
        "-h",
        TestPostgres.pgHost,
        "-p",
        TestPostgres.pgPort.toString,
        "-U",
        TestPostgres.pgUser,
        "-d",
        db,
        dump.toString
      ),
      None,
      "PGPASSWORD" -> TestPostgres.pgPass
    ).!
    assert(rc == 0, s"pg_restore into $db: exit $rc")

  /** Points the catalog of `db` at `folder`, which does not exist, so no statement of a node that
    * attaches it can read a byte of the data or reach the store the catalog names: a read fails
    * locally. Refuses a catalog whose schema, table, data file or delete file names an absolute
    * path, which the move would not cover.
    */
  def withoutData(db: String, folder: String): Unit =
    val conn =
      DriverManager.getConnection(TestPostgres.dbUrl(db), TestPostgres.pgUser, TestPostgres.pgPass)
    try
      val st       = conn.createStatement()
      val absolute =
        List("ducklake_schema", "ducklake_table", "ducklake_data_file", "ducklake_delete_file")
          .map(t => s"(SELECT count(*) FROM $t WHERE NOT path_is_relative OR path LIKE '%://%')")
      val rs = st.executeQuery(absolute.mkString("SELECT ", " + ", ""))
      rs.next()
      assert(rs.getLong(1) == 0, s"$db names a path of its own")
      val moved = st.executeUpdate(
        s"UPDATE ducklake_metadata SET value = '${folder.replace("'", "''")}' " +
          "WHERE key = 'data_path' AND scope IS NULL"
      )
      assert(moved == 1, s"$db has no data path")
    finally conn.close()

  /** The init SQL of a node that plans over the catalog restored into `db`: the catalog attached
    * read-only as `lake` at its stored data path, its password through a temporary secret, in UTC.
    */
  def init(db: String): String =
    val path =
      CatalogPgSecret.connstr(
        TestPostgres.pgHost,
        TestPostgres.pgPort.toString,
        db,
        TestPostgres.pgUser
      )
    List(
      "SET GLOBAL TimeZone = 'UTC'",
      "LOAD ducklake",
      "LOAD postgres",
      CatalogPgSecret.createSql(CatalogPgSecret.Name, TestPostgres.pgPass),
      s"ATTACH '${path.replace("'", "''")}' AS lake (READ_ONLY, " +
        s"${CatalogPgSecret.metadataParameters(CatalogPgSecret.Name)})",
      CatalogPgSecret.dropSql(CatalogPgSecret.Name)
    ).map(_ + ";\n").mkString
