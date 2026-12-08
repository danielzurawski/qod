package ai.starlake.quack.boot

import ai.starlake.quack.AdminConfig
import ai.starlake.quack.Main
import ai.starlake.quack.ManagerConfig
import ai.starlake.quack.ondemand.state.LiquibaseRunner
import ai.starlake.quack.ondemand.state.PostgresControlPlaneStore
import ai.starlake.quack.ondemand.state.UserStore
import ai.starlake.quack.ondemand.state.testkit.TestPostgres
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import pureconfig.ConfigSource

import java.sql.DriverManager
import scala.util.Try

/** Boot-time gates for Phase 2 account lockout:
  *   - `checkLockoutSmtp` is a pure function: lockout enabled with no reachable SMTP relay is
  *     refused, because a locked-out user with no working reset-email path is stranded.
  *   - a fresh-DB migration check that changelog 0030 actually lands `failed_attempts` /
  *     `locked_at` on `qodstate_user`.
  */
class BootPreflightSpec extends AnyFlatSpec with Matchers:

  "checkAdminKind" should "accept admin in any case with surrounding spaces" in {
    BootPreflight.checkAdminKind("admin") shouldBe Right(())
    BootPreflight.checkAdminKind(" Admin ") shouldBe Right(())
  }

  it should "refuse every other kind, naming the setting and the value" in {
    for raw <- List("user", "staff", "root", "") do
      BootPreflight.checkAdminKind(raw) match
        case Left(msg) =>
          msg should include("QOD_ADMIN_KIND")
          msg should include(s"'$raw'")
        case Right(()) => fail(s"expected Left for '$raw'")
  }

  "checkKubernetesNodePort" should "take a node port from 1 to 65534 on Kubernetes" in {
    BootPreflight.checkKubernetesNodePort("kubernetes", 8080) shouldBe Right(())
    BootPreflight.checkKubernetesNodePort("k8s", 1) shouldBe Right(())
    BootPreflight.checkKubernetesNodePort("Kubernetes", 65534) shouldBe Right(())
  }

  it should "refuse one that leaves no exchange port above it, or none at all, naming the setting" in {
    for p <- List(65535, 70000, 0, -1) do
      BootPreflight.checkKubernetesNodePort("kubernetes", p) match
        case Left(msg) =>
          msg should include("QOD_K8S_QUACK_PORT")
          msg should include(s"is $p")
          msg should include("1 to 65534")
        case Right(()) => fail(s"expected Left for $p")
  }

  it should "leave the setting alone on a runtime that starts no pod" in {
    BootPreflight.checkKubernetesNodePort("local", 65535) shouldBe Right(())
    BootPreflight.checkKubernetesNodePort("fleet", 0) shouldBe Right(())
  }

  "checkLockoutSmtp" should "refuse lockout enabled with no SMTP host configured" in {
    val result = BootPreflight.checkLockoutSmtp(lockoutEnabled = true, smtpHost = None)
    result match
      case Left(msg) => msg should include("QOD_SMTP_HOST")
      case Right(()) => fail("expected Left naming QOD_SMTP_HOST")
  }

  it should "refuse lockout enabled with an empty-string SMTP host" in {
    val result = BootPreflight.checkLockoutSmtp(lockoutEnabled = true, smtpHost = Some(""))
    result match
      case Left(msg) => msg should include("QOD_SMTP_HOST")
      case Right(()) => fail("expected Left naming QOD_SMTP_HOST")
  }

  it should "allow lockout enabled with a configured SMTP host" in {
    BootPreflight.checkLockoutSmtp(
      lockoutEnabled = true,
      smtpHost = Some("smtp.example.com")
    ) shouldBe Right(())
  }

  it should "refuse lockout enabled with a whitespace-only SMTP host" in {
    val result = BootPreflight.checkLockoutSmtp(lockoutEnabled = true, smtpHost = Some("  "))
    result match
      case Left(msg) => msg should include("QOD_SMTP_HOST")
      case Right(()) => fail("expected Left naming QOD_SMTP_HOST")
  }

  it should "allow lockout disabled regardless of SMTP configuration" in {
    BootPreflight.checkLockoutSmtp(lockoutEnabled = false, smtpHost = None) shouldBe Right(())
  }

  private val cpUrl   = "jdbc:postgresql://localhost:5432/qod"
  private val authUrl = "jdbc:postgresql://otherhost:5432/authdb"

  "checkLockoutDbCoherence" should "refuse lockout enabled when the auth URL diverges" in {
    val result = BootPreflight.checkLockoutDbCoherence(
      lockoutEnabled = true,
      controlPlaneUrl = cpUrl,
      authUrl = authUrl
    )
    result match
      case Left(msg) => msg should include("QOD_AUTH_DB_JDBC_URL")
      case Right(()) => fail("expected Left naming QOD_AUTH_DB_JDBC_URL")
  }

  it should "allow lockout enabled when the URLs coincide" in {
    BootPreflight.checkLockoutDbCoherence(
      lockoutEnabled = true,
      controlPlaneUrl = cpUrl,
      authUrl = cpUrl
    ) shouldBe Right(())
  }

  it should "allow lockout enabled when the URLs differ only by surrounding whitespace" in {
    BootPreflight.checkLockoutDbCoherence(
      lockoutEnabled = true,
      controlPlaneUrl = cpUrl,
      authUrl = s"  $cpUrl  "
    ) shouldBe Right(())
  }

  it should "allow lockout disabled regardless of URL divergence" in {
    BootPreflight.checkLockoutDbCoherence(
      lockoutEnabled = false,
      controlPlaneUrl = cpUrl,
      authUrl = authUrl
    ) shouldBe Right(())
  }

  TestPostgres.dropStrayTestDatabases("qodlck")

  private def withFreshDb(test: String => Unit): Unit =
    TestPostgres.ensureReachable()
    val dbName = s"qodlck_test_${System.nanoTime()}"
    TestPostgres.psql("postgres", s"""CREATE DATABASE "$dbName"""")
    try
      val url = TestPostgres.dbUrl(dbName)
      new LiquibaseRunner(url, TestPostgres.pgUser, TestPostgres.pgPass).run()
      test(url)
    finally Try(TestPostgres.dropDatabase(dbName))

  "changelog 0030" should "add failed_attempts and locked_at to qodstate_user" in withFreshDb {
    url =>
      val conn = DriverManager.getConnection(url, TestPostgres.pgUser, TestPostgres.pgPass)
      try
        val rs      = conn.getMetaData.getColumns(null, null, "qodstate_user", null)
        val columns = scala.collection.mutable.Set.empty[String]
        try while rs.next() do columns += rs.getString("COLUMN_NAME").toLowerCase
        finally rs.close()
        columns should contain("failed_attempts")
        columns should contain("locked_at")
        columns should contain("email")
      finally conn.close()
  }

  "seedAdminUsers" should "derive email = username for an email-format admin username" in
    withFreshDb { url =>
      val userStore = new UserStore(url, TestPostgres.pgUser, TestPostgres.pgPass)
      val store     = new PostgresControlPlaneStore(url, TestPostgres.pgUser, TestPostgres.pgPass)
      try
        BootPreflight.seedAdminUsers(
          userStore,
          AdminConfig(username = "admin@localhost.local", password = "admin", kind = "admin")
        )
        store.findUser(None, "admin@localhost.local").get.email shouldBe
          Some("admin@localhost.local")
      finally
        userStore.close()
        store.close()
    }

  it should "leave email NULL for a non-email admin username" in withFreshDb { url =>
    val userStore = new UserStore(url, TestPostgres.pgUser, TestPostgres.pgPass)
    val store     = new PostgresControlPlaneStore(url, TestPostgres.pgUser, TestPostgres.pgPass)
    try
      BootPreflight.seedAdminUsers(
        userStore,
        AdminConfig(username = "root", password = "admin", kind = "admin")
      )
      store.findUser(None, "root").get.email shouldBe None
    finally
      userStore.close()
      store.close()
  }

  it should "store the normalized admin.kind as the seeded row's kind" in withFreshDb { url =>
    val userStore = new UserStore(url, TestPostgres.pgUser, TestPostgres.pgPass)
    val store     = new PostgresControlPlaneStore(url, TestPostgres.pgUser, TestPostgres.pgPass)
    try
      BootPreflight.seedAdminUsers(
        userStore,
        AdminConfig(username = "ops", password = "admin", kind = " Admin ")
      )
      store.findUser(None, "ops").get.kind shouldBe "admin"
    finally
      userStore.close()
      store.close()
  }

  it should "never touch an existing admin row on a later boot" in withFreshDb { url =>
    val userStore = new UserStore(url, TestPostgres.pgUser, TestPostgres.pgPass)
    try
      val first = AdminConfig(username = "root", password = "first-pw", kind = "admin")
      BootPreflight.seedAdminUsers(userStore, first, _ => None)
      val conn = DriverManager.getConnection(url, TestPostgres.pgUser, TestPostgres.pgPass)
      def row(): (String, String, Int) =
        val rs = conn
          .createStatement()
          .executeQuery(
            "SELECT password_hash, kind, failed_attempts FROM qodstate_user " +
              "WHERE tenant IS NULL AND username = 'root'"
          )
        rs.next()
        (rs.getString(1), rs.getString(2), rs.getInt(3))
      try
        conn
          .createStatement()
          .executeUpdate(
            "UPDATE qodstate_user SET failed_attempts = 3 WHERE username = 'root'"
          )
        val before = row()
        // A kind other than the first boot's, so that an unchanged row proves the kind was not
        // rewritten. seedAdminUsers is called directly: the boot check refusing a kind other than
        // admin (BootPreflight.checkAdminKind) is Main's, run before it.
        BootPreflight.seedAdminUsers(
          userStore,
          AdminConfig(username = "root", password = "second-pw", kind = "user"),
          _ => None
        )
        row() shouldBe before
      finally conn.close()
    finally userStore.close()
  }

  it should "create a missing name while leaving an existing one alone" in withFreshDb { url =>
    val userStore = new UserStore(url, TestPostgres.pgUser, TestPostgres.pgPass)
    val store     = new PostgresControlPlaneStore(url, TestPostgres.pgUser, TestPostgres.pgPass)
    try
      BootPreflight.seedAdminUsers(
        userStore,
        AdminConfig(username = "root", password = "pw", kind = "admin"),
        _ => None
      )
      BootPreflight.seedAdminUsers(
        userStore,
        AdminConfig(username = "root,ops", password = "pw", kind = "admin"),
        _ => None
      )
      store.findUser(None, "ops") shouldBe defined
    finally
      userStore.close()
      store.close()
  }

  it should "warn only when QOD_ADMIN_PASSWORD is set and the row already exists" in withFreshDb {
    url =>
      val userStore = new UserStore(url, TestPostgres.pgUser, TestPostgres.pgPass)
      try
        val cfg     = AdminConfig(username = "root", password = "pw", kind = "admin")
        val withEnv = (k: String) => Option.when(k == "QOD_ADMIN_PASSWORD")("pw")
        BootPreflight.seedAdminUsers(userStore, cfg, withEnv) shouldBe Nil
        BootPreflight.seedAdminUsers(userStore, cfg, _ => None) shouldBe Nil
        val warnings = BootPreflight.seedAdminUsers(userStore, cfg, withEnv)
        warnings should have size 1
        warnings.head should include("admin 'root' already exists")
        warnings.head should include("QOD_ADMIN_PASSWORD is ignored")
        warnings.head should include("qod admin reset-password")
      finally userStore.close()
  }

  it should "seed nothing for a missing row when no password is configured" in withFreshDb { url =>
    val userStore = new UserStore(url, TestPostgres.pgUser, TestPostgres.pgPass)
    val store     = new PostgresControlPlaneStore(url, TestPostgres.pgUser, TestPostgres.pgPass)
    try
      val warnings = BootPreflight.seedAdminUsers(
        userStore,
        AdminConfig(username = "root", password = "", kind = "admin"),
        _ => None
      )
      store.findUser(None, "root") shouldBe None
      warnings should have size 1
      warnings.head should include("admin 'root' not seeded: QOD_ADMIN_PASSWORD is not set")
    finally
      userStore.close()
      store.close()
  }

  it should "stay silent for an existing row when no password is configured" in withFreshDb { url =>
    val userStore = new UserStore(url, TestPostgres.pgUser, TestPostgres.pgPass)
    try
      BootPreflight.seedAdminUsers(
        userStore,
        AdminConfig(username = "root", password = "pw", kind = "admin"),
        _ => None
      )
      BootPreflight.seedAdminUsers(
        userStore,
        AdminConfig(username = "root", password = "", kind = "admin"),
        _ => None
      ) shouldBe Nil
      userStore.userIdOf(None, "root") shouldBe defined
    finally userStore.close()
  }

  "AdminConfig" should "read admin.kind (QOD_ADMIN_KIND), defaulting to admin" in {
    import Main.given
    def load(overlay: String): AdminConfig =
      ConfigSource
        .string(overlay)
        .withFallback(ConfigSource.default)
        .at("quack-on-demand")
        .loadOrThrow[ManagerConfig]
        .admin
    // Guarded on the env so a developer shell exporting QOD_ADMIN_KIND cannot flip it.
    if sys.env.get("QOD_ADMIN_KIND").isEmpty then load("").kind shouldBe "admin"
    load("quack-on-demand.admin.kind = user").kind shouldBe "user"
    // No built-in password: an unset QOD_ADMIN_PASSWORD means "never seed a missing admin".
    if sys.env.get("QOD_ADMIN_PASSWORD").isEmpty then load("").password shouldBe ""
    // The old key is gone with no alias: it no longer reaches the field.
    if sys.env.get("QOD_ADMIN_KIND").isEmpty then
      load("quack-on-demand.admin.role = user").kind shouldBe "admin"
  }
