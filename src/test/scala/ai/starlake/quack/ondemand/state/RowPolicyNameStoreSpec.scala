package ai.starlake.quack.ondemand.state

import ai.starlake.quack.ondemand.state.testkit.TestPostgres
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.sql.Connection
import java.util.concurrent.{CountDownLatch, FutureTask, TimeUnit}
import scala.jdk.CollectionConverters._
import scala.util.Try

/** Liquibase 0062: named row policies, unique per tenant and table, with a command. Needs the local
  * Postgres of TestPostgres.
  */
class RowPolicyNameStoreSpec extends AnyFlatSpec with Matchers:
  TestPostgres.dropStrayTestDatabases("qodrpn")

  private val Changelog = "db/changelog/db.changelog-master.yaml"

  /** A fresh database, migrated in full, holding tenants acme and globex and their roles. */
  private def withStore(test: PostgresControlPlaneStore => Unit): Unit =
    withDatabase { url =>
      new LiquibaseRunner(url, TestPostgres.pgUser, TestPostgres.pgPass).run()
      val store = new PostgresControlPlaneStore(url, TestPostgres.pgUser, TestPostgres.pgPass)
      try
        exec(store)(
          "INSERT INTO qodstate_tenant (id, display_name) VALUES ('acme', 'acme'), ('globex', 'globex')",
          "INSERT INTO qodstate_role (id, tenant_id, name) VALUES ('r-a', 'acme', 'rep'), ('r-b', 'acme', 'mgr'), ('r-g', 'globex', 'rep')"
        )
        test(store)
      finally store.close()
    }

  /** Runs the changelog up to, not including, Liquibase 0062, then `seed` on that schema, then the
    * whole changelog, to test the migration of stored rows.
    */
  private def withMigratedStore(seed: String*)(test: PostgresControlPlaneStore => Unit): Unit =
    withMigratedStoreIn("")(seed*)(test)

  /** [[withMigratedStore]] in a database created with `createOptions`. */
  private def withMigratedStoreIn(createOptions: String)(seed: String*)(
      test: PostgresControlPlaneStore => Unit
  ): Unit =
    withDatabaseIn(createOptions) { url =>
      runChangelogBefore(url, "0062-row-policy-name-command")
      val c = java.sql.DriverManager.getConnection(url, TestPostgres.pgUser, TestPostgres.pgPass)
      try
        seed.foreach { sql =>
          val st = c.createStatement()
          try st.execute(sql)
          finally st.close()
        }
      finally c.close()
      new LiquibaseRunner(url, TestPostgres.pgUser, TestPostgres.pgPass).run()
      val store = new PostgresControlPlaneStore(url, TestPostgres.pgUser, TestPostgres.pgPass)
      try test(store)
      finally store.close()
    }

  private def withDatabase(test: String => Unit): Unit = withDatabaseIn("")(test)

  /** A fresh database created with `createOptions`; cancels the test when Postgres refuses them (a
    * server built without ICU, say). A create with no options that fails fails the test.
    */
  private def withDatabaseIn(createOptions: String)(test: String => Unit): Unit =
    TestPostgres.ensureReachable()
    val dbName  = s"qodrpn_test_${java.util.UUID.randomUUID().toString.take(8)}"
    val created = Try(
      TestPostgres.psql("postgres", s"""CREATE DATABASE "$dbName" $createOptions""")
    )
    if created.isFailure then
      if createOptions.nonEmpty then cancel(s"Postgres refused CREATE DATABASE ... $createOptions")
      else created.get
    try test(TestPostgres.dbUrl(dbName))
    finally Try(TestPostgres.dropDatabase(dbName))

  /** Applies every changeset of the master changelog that comes before `changeSetId`. */
  private def runChangelogBefore(url: String, changeSetId: String): Unit =
    val jdbc = java.sql.DriverManager.getConnection(url, TestPostgres.pgUser, TestPostgres.pgPass)
    try
      val db = liquibase.database.DatabaseFactory.getInstance
        .findCorrectDatabaseImplementation(new liquibase.database.jvm.JdbcConnection(jdbc))
      val lb =
        new liquibase.Liquibase(Changelog, new liquibase.resource.ClassLoaderResourceAccessor, db)
      try
        val ids    = lb.getDatabaseChangeLog.getChangeSets.asScala.map(_.getId).toList
        val before = ids.indexOf(changeSetId)
        assert(before > 0, s"changeset $changeSetId is not in $Changelog")
        lb.update(before, new liquibase.Contexts, new liquibase.LabelExpression)
      finally lb.close()
    finally jdbc.close()

  private def exec(s: PostgresControlPlaneStore)(sqls: String*): Unit =
    val c: Connection = s.jdbcDataSource.getConnection
    try
      sqls.foreach { sql =>
        val st = c.createStatement()
        try st.execute(sql)
        finally st.close()
      }
    finally c.close()

  private def rp(id: String, role: String, table: String, name: String) =
    RoleRowPolicy(id, role, "sales", "public", table, "true", RowPolicyCommand.Select, name)

  "the store" should "round-trip the name and the command" in withStore { s =>
    s.insertRowPolicyIfNameFree(rp("p1", "r-a", "orders", "emea_rows"), "acme")
      .isRight shouldBe true
    s.getRowPolicy("p1").map(p => (p.name, p.command)) shouldBe
      Some(("emea_rows", RowPolicyCommand.Select))
    s.snapshot().rowPolicies.map(_.name) shouldBe List("emea_rows")
  }

  it should "hold a name once per tenant and table, across roles, folded" in withStore { s =>
    val first = rp("p1", "r-a", "orders", "EMEA_rows")
    s.insertRowPolicyIfNameFree(first, "acme") shouldBe Right(first)
    s.insertRowPolicyIfNameFree(rp("p2", "r-b", "ORDERS", "emea_ROWS"), "acme")
      .left
      .map(_.id) shouldBe
      Left("p1")
    s.insertRowPolicyIfNameFree(rp("p3", "r-a", "orders", "apac_rows"), "acme")
      .isRight shouldBe true
    s.insertRowPolicyIfNameFree(rp("p4", "r-a", "lineitem", "emea_rows"), "acme")
      .isRight shouldBe true
    s.insertRowPolicyIfNameFree(rp("p5", "r-g", "orders", "emea_rows"), "globex")
      .isRight shouldBe true
    s.listTenantRowPolicies("acme").map(_.id).sorted shouldBe List("p1", "p3", "p4")
  }

  it should "alter role, name and predicate, refusing a name another policy holds" in withStore {
    s =>
      s.insertRowPolicyIfNameFree(rp("p1", "r-a", "orders", "emea_rows"), "acme")
      s.insertRowPolicyIfNameFree(rp("p2", "r-a", "orders", "apac_rows"), "acme")
      val altered = rp("p1", "r-b", "orders", "europe_rows").copy(predicateSql = "x = 1")
      s.alterRowPolicyIfNameFree(
        "p1",
        "acme",
        Some("europe_rows"),
        Some("r-b"),
        Some("x = 1")
      ) shouldBe Right(Some(RowPolicyAltered(rp("p1", "r-a", "orders", "emea_rows"), altered)))
      s.getRowPolicy("p1") shouldBe Some(altered)
      s.alterRowPolicyIfNameFree("p1", "acme", Some("APAC_rows"), None, None)
        .left
        .map(_.id) shouldBe
        Left("p2")
      s.getRowPolicy("p1") shouldBe Some(altered)
      s.alterRowPolicyIfNameFree("p9", "acme", Some("x"), None, None) shouldBe Right(None)
  }

  it should "compose alters of one policy, each writing only the field it changes" in withStore {
    s =>
      s.insertRowPolicyIfNameFree(rp("p1", "r-a", "orders", "emea_rows"), "acme")
      s.alterRowPolicyIfNameFree("p1", "acme", Some("europe_rows"), None, None).isRight shouldBe
        true
      s.alterRowPolicyIfNameFree("p1", "acme", None, None, Some("x = 1")).isRight shouldBe true
      s.alterRowPolicyIfNameFree("p1", "acme", None, Some("r-b"), None).map(_.map(_.after)) shouldBe
        Right(Some(rp("p1", "r-b", "orders", "europe_rows").copy(predicateSql = "x = 1")))
      s.getRowPolicy("p1").map(p => (p.roleId, p.name, p.predicateSql)) shouldBe
        Some(("r-b", "europe_rows", "x = 1"))
  }

  it should "keep every change of concurrent alters of one policy" in withStore { s =>
    s.insertRowPolicyIfNameFree(rp("p1", "r-a", "orders", "emea_rows"), "acme")
    val start   = new CountDownLatch(1)
    val changes = List(
      (Some("europe_rows"), None, None),
      (None, None, Some("x = 1")),
      (None, Some("r-b"), None)
    )
    val tasks = changes.map { (name, role, predicate) =>
      val task = new FutureTask[Either[RoleRowPolicy, Option[RowPolicyAltered]]](() =>
        start.await()
        s.alterRowPolicyIfNameFree("p1", "acme", name, role, predicate)
      )
      new Thread(task).start()
      task
    }
    start.countDown()
    tasks.map(_.get(30, TimeUnit.SECONDS)).forall(_.isRight) shouldBe true
    s.getRowPolicy("p1").map(p => (p.roleId, p.name, p.predicateSql)) shouldBe
      Some(("r-b", "europe_rows", "x = 1"))
  }

  it should "let one of several concurrent writers of one folded name insert" in withStore { s =>
    val spellings = List("emea", "EMEA", "Emea", "eMEA", "EmEa", "emeA")
    val start     = new CountDownLatch(1)
    val tasks     = spellings.zipWithIndex.map { (n, i) =>
      val task = new FutureTask[Either[RoleRowPolicy, RoleRowPolicy]](() =>
        start.await()
        s.insertRowPolicyIfNameFree(
          rp(s"p$i", if i % 2 == 0 then "r-a" else "r-b", "orders", n),
          "acme"
        )
      )
      new Thread(task).start()
      task
    }
    start.countDown()
    tasks.map(_.get(30, TimeUnit.SECONDS)).count(_.isRight) shouldBe 1
  }

  it should "hold the names of the tenants lockRowPolicyNames locks until the transaction ends" in
    withStore { s =>
      val create = new FutureTask[Either[RoleRowPolicy, RoleRowPolicy]](() =>
        s.insertRowPolicyIfNameFree(rp("p2", "r-b", "orders", "EMEA"), "acme")
      )
      s.atomically {
        s.lockRowPolicyNames(List("globex", "acme", "acme"))
        new Thread(create).start()
        TestPostgres.awaitAdvisoryLockWaiter(s.jdbcDataSource)
        s.insertRowPolicy(rp("p1", "r-a", "orders", "emea"))
      }
      create.get(30, TimeUnit.SECONDS).left.map(_.id) shouldBe Left("p1")
      s.listTenantRowPolicies("acme").map(_.id) shouldBe List("p1")
    }

  it should "refuse to take the name locks outside a transaction" in withStore { s =>
    an[IllegalStateException] should be thrownBy s.lockRowPolicyNames(List("acme"))
  }

  it should "refuse a blank name, an unknown command and a row with neither clause" in withStore {
    s =>
      val base =
        "INSERT INTO qodstate_role_row_policy (id, role_id, catalog_name, schema_name, table_name"
      Try(
        exec(s)(s"$base, predicate_sql, name) VALUES ('x', 'r-a', 's', 'p', 't', 'true', '  ')")
      ).isFailure shouldBe true
      Try(
        exec(s)(
          s"$base, predicate_sql, name, command) VALUES ('y', 'r-a', 's', 'p', 't', 'true', 'n', 'UPSERT')"
        )
      ).isFailure shouldBe true
      Try(exec(s)(s"$base, name) VALUES ('z', 'r-a', 's', 'p', 't', 'n')")).isFailure shouldBe true
  }

  // Liquibase 0062 names every stored policy following the rule of RowPolicyName.generated: the
  // role name lowercased (Postgres' lower(), with the database's locale: as Locale.ROOT under the
  // usual locales, while under a Turkish one 'I' becomes a dotless i),
  // control characters as '_', cut to 50 characters, then '_all', numbered within a tenant, a
  // table (its names lowered under COLLATE "C", ASCII letters only, as DuckDB binds names) and
  // that base.
  "Liquibase 0062" should "name stored policies <role>_all, numbered per tenant and table" in
    withMigratedStore(
      "INSERT INTO qodstate_tenant (id, display_name) VALUES ('acme', 'acme'), ('globex', 'globex')",
      s"""INSERT INTO qodstate_role (id, tenant_id, name) VALUES
         |  ('r-rep', 'acme', 'Rep'), ('r-long', 'acme', '${"a" * 60}'),
         |  ('r-long2', 'acme', '${"a" * 55}'), ('r-ctl', 'acme', E'x\\x07y'),
         |  ('r-grep', 'globex', 'Rep')""".stripMargin,
      """INSERT INTO qodstate_role_row_policy
        |  (id, role_id, catalog_name, schema_name, table_name, predicate_sql) VALUES
        |  ('p1', 'r-rep', 'sales', 'public', 'Orders', 'true'),
        |  ('p2', 'r-rep', 'sales', 'public', 'orders', 'true'),
        |  ('p3', 'r-rep', 'sales', 'public', 'lineitem', 'true'),
        |  ('p4', 'r-long', 'sales', 'public', 'orders', 'true'),
        |  ('p5', 'r-long2', 'sales', 'public', 'orders', 'true'),
        |  ('p6', 'r-ctl', 'sales', 'public', 'orders', 'true'),
        |  ('p7', 'r-grep', 'sales', 'public', 'orders', 'true')""".stripMargin
    ) { s =>
      val named = s.snapshot().rowPolicies.map(p => p.id -> (p.name, p.command)).toMap
      val long  = RowPolicyName.generated("a" * 60, RowPolicyCommand.All, _ => false)
      long shouldBe "a" * 50 + "_all"
      named shouldBe Map(
        "p1" -> ("rep_all", RowPolicyCommand.All),
        "p2" -> ("rep_all_2", RowPolicyCommand.All),
        "p3" -> ("rep_all", RowPolicyCommand.All),
        "p4" -> (long, RowPolicyCommand.All),
        "p5" -> (s"${long}_2", RowPolicyCommand.All),
        "p6" -> ("x_y_all", RowPolicyCommand.All),
        "p7" -> ("rep_all", RowPolicyCommand.All)
      )
      named.values.map(_._1).foreach(n => RowPolicyName.validate(n) shouldBe Right(n))
      RowPolicyName.generated("x\u0007y", RowPolicyCommand.All, _ => false) shouldBe "x_y_all"
    }

  // Under a Turkish locale lower('ITEMS') is 'ıtems' (dotless i), so a partition on the database
  // collation would split ITEMS from items, one table to DuckDB, and give both policies one name.
  it should "number per table as DuckDB binds names under a Turkish locale" in
    withMigratedStoreIn(
      "TEMPLATE template0 ENCODING 'UTF8' LOCALE_PROVIDER icu ICU_LOCALE 'tr-TR' LOCALE 'C'"
    )(
      "INSERT INTO qodstate_tenant (id, display_name) VALUES ('acme', 'acme')",
      "INSERT INTO qodstate_role (id, tenant_id, name) VALUES ('r-rep', 'acme', 'rep')",
      """INSERT INTO qodstate_role_row_policy
        |  (id, role_id, catalog_name, schema_name, table_name, predicate_sql) VALUES
        |  ('p1', 'r-rep', 'SALES', 'PUBLIC', 'ITEMS', 'true'),
        |  ('p2', 'r-rep', 'sales', 'public', 'items', 'true')""".stripMargin
    ) { s =>
      s.snapshot().rowPolicies.map(p => p.id -> p.name).toMap shouldBe
        Map("p1" -> "rep_all", "p2" -> "rep_all_2")
    }
