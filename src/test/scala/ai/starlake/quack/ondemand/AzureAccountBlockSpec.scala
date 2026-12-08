package ai.starlake.quack.ondemand

import ai.starlake.quack.edge.adapter.NodeLoadTracker
import ai.starlake.quack.model.{PoolKey, RunningNode, Tenant, TenantDbKind}
import ai.starlake.quack.ondemand.api.{PoolHandlers, TenantDbHandlers, TenantDbRequest}
import ai.starlake.quack.ondemand.auth.SessionScope
import ai.starlake.quack.ondemand.manifest.{
  ConfigManifest,
  ExportedFrom,
  ManifestImporter,
  ManifestPool,
  ManifestRoleDistribution,
  ManifestTenant,
  ManifestTenantDb
}
import ai.starlake.quack.ondemand.runtime.QuackBackend
import ai.starlake.quack.ondemand.runtime.testkit.StubQuackBackend
import ai.starlake.quack.ondemand.state.InMemoryControlPlaneStore
import ai.starlake.quack.ondemand.telemetry.AuditActor
import cats.effect.unsafe.implicits.global
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.time.Instant
import java.util.concurrent.atomic.AtomicInteger

/** What the supervisor does with a database whose Azure data path names no storage account while
  * the credential chain is on with no `QOD_AZURE_ACCOUNT_NAME`: the azure extension would throw an
  * internal error at a node's first data read and invalidate its DuckDB, so such a row is blocked
  * and starts no node, a create that would make one is refused, and a manifest still imports one.
  * With an account, a qualified path, a connection string, the row's own keys or the chain off,
  * nothing of this happens.
  */
class AzureAccountBlockSpec extends AnyFlatSpec with Matchers:

  private val Account = "QOD_AZURE_ACCOUNT_NAME"
  private val Chain   = Map("QOD_AZURE_CREDENTIAL_CHAIN" -> "workload_identity")

  private val Defaults = Map(
    "pgHost"     -> "localhost",
    "pgPort"     -> "1",
    "pgUser"     -> "postgres",
    "pgPassword" -> "pw",
    "dbName"     -> "qod",
    "schemaName" -> "main",
    "dataPath"   -> "s3://bucket/ducklake"
  )

  private final class Counting extends QuackBackend:
    private val inner                              = StubQuackBackend.noop()
    val started                                    = new AtomicInteger(0)
    override def allowsLocalFiles: Boolean         = true
    def start(s: ai.starlake.quack.model.NodeSpec) =
      started.incrementAndGet()
      inner.start(s)
    def stop(k: PoolKey, id: String)                          = inner.stop(k, id)
    def isAlive(id: String)                                   = inner.isAlive(id)
    def discoverExisting(): cats.effect.IO[List[RunningNode]] = inner.discoverExisting()
    def cleanup()                                             = inner.cleanup()

  private final class Fixture(env: Map[String, String] = Chain):
    val backend = new Counting
    val store   = new InMemoryControlPlaneStore()
    val tracker = new NodeLoadTracker
    val sup     = new PoolSupervisor(
      backend,
      tracker,
      store,
      defaultMetastore = Defaults,
      azureEnv = env.get,
      duckLakeInitializer = (_, _, _) => ()
    )
    sup.createTenant(Tenant("acme")).unsafeRunSync()
    val pools     = new PoolHandlers(sup, tracker)
    val tenantDbs = new TenantDbHandlers(sup, requireEncryption = false)

    def imported(rows: (String, String, String, Map[String, String])*): Unit =
      val manifest = ConfigManifest(
        ConfigManifest.ApiVersion,
        ConfigManifest.Kind,
        Instant.EPOCH,
        ExportedFrom("test", "test"),
        tenants = List(
          ManifestTenant(
            name = "acme",
            tenantDbs = rows.toList.map { (name, kind, path, meta) =>
              ManifestTenantDb(name = s"acme_$name", kind = kind, dataPath = path, metastore = meta)
            },
            pools = rows.toList.map { (name, _, _, _) =>
              ManifestPool(
                name = name,
                tenantDb = s"acme_$name",
                roleDistribution = ManifestRoleDistribution(0, 0, 1)
              )
            }
          )
        )
      )
      ManifestImporter
        .apply(manifest, store, requireEncryption = false, tenantFilesRoot = None) shouldBe
        Right(())
      sup.restore()

    def create(name: String, kind: String, path: String, meta: Map[String, String] = Map.empty) =
      tenantDbs
        .createTenantDbAs(
          TenantDbRequest(
            tenant = "acme",
            name = name,
            kind = kind,
            dataPath = path,
            metastore = meta
          ),
          SessionScope.Superuser,
          AuditActor.System
        )
        .unsafeRunSync()

  private val Lake     = Map.empty[String, String]
  private val FileMeta = Map("dbName" -> "cat", "schemaName" -> "main")

  /** Every form of a row whose path names no account. */
  private val ShortRows = List(
    ("az", "ducklake", "az://cont/az/", Lake),
    ("azure", "ducklake", "azure://cont/azure/", Lake),
    ("abfss", "ducklake", "abfss://cont/abfss/", Lake),
    ("abfssat", "ducklake", "abfss://cont@acct/abfssat/", Lake),
    ("file", "duckdb-file", "az://cont/file.duckdb", FileMeta),
    ("mem", "memory", "az://cont/mem/", Lake)
  )

  /** Every form whose path names its account. */
  private val QualifiedRows = List(
    ("blob", "ducklake", "az://acct.blob.core.windows.net/cont/blob/", Lake),
    ("dfs", "ducklake", "abfss://cont@acct.dfs.core.windows.net/dfs/", Lake)
  )

  "a row whose Azure path names no account" should "start no node, and be reported" in {
    val f = new Fixture
    f.imported(ShortRows*)
    f.sup.reconcile().unsafeRunSync()
    f.backend.started.get() shouldBe 0
    val problems = f.sup.startupProblems()
    problems.map(_.database).sorted shouldBe ShortRows.map(r => s"acme_${r._1}").sorted
    problems.foreach { p =>
      p.kind shouldBe PoolSupervisor.StartupProblem.Kind.Blocked
      p.reason should include(Account)
      p.fixes.mkString should include("fully qualified")
    }
    val listed =
      f.pools.listPools(None)(_ => SessionScope.Superuser).unsafeRunSync().toOption.get.pools
    listed.foreach { p =>
      p.status shouldBe "blocked"
      p.statusDetail.get should include(Account)
    }
    f.sup.maintenanceNodeSpec("acme", "acme_az") shouldBe None
  }

  it should "refuse a resume, naming the account" in {
    val f = new Fixture
    f.imported(ShortRows.head)
    f.sup.resumePool(PoolKey("acme", "acme_az", "az"), "rest").unsafeRunSync() match
      case Left(SupervisorError.AzureAccountRequired(m)) => m should include(Account)
      case other => fail(s"expected the refusal, got $other")
  }

  it should "start once the cause is gone: an account, a connection string, or the chain off" in
    List(
      Chain + (Account                       -> "acct"),
      Chain + ("QOD_AZURE_CONNECTION_STRING" -> "AccountName=a;AccountKey=k"),
      Map.empty[String, String]
    ).foreach { env =>
      val f = new Fixture(env)
      f.imported(ShortRows*)
      withClue(env.keySet) {
        f.sup.startupProblems() shouldBe Nil
        f.sup.reconcile().unsafeRunSync()
        f.backend.started.get() shouldBe ShortRows.size
      }
    }

  "a row whose Azure path names its account" should "start with the chain and no account" in {
    val f = new Fixture
    f.imported(QualifiedRows*)
    f.sup.startupProblems() shouldBe Nil
    f.sup.reconcile().unsafeRunSync()
    f.backend.started.get() shouldBe QualifiedRows.size
  }

  "a create" should "be refused with azure_account_required, nothing written" in {
    val f = new Fixture
    for (name, kind, path, meta) <- ShortRows do
      withClue(s"$name: ") {
        val (status, err) = f.create(name, kind, path, meta).left.toOption.get
        status.code shouldBe 400
        err.error shouldBe PoolSupervisor.AzureAccountRequiredCode
        err.message should include(Account)
      }
    f.store.snapshot().tenantDbs shouldBe Nil
  }

  it should "pass for a qualified path, or a short one holding its own keys" in {
    val f = new Fixture
    for (name, kind, path, meta) <- QualifiedRows do
      withClue(s"$name: ")(f.create(name, kind, path, meta).isRight shouldBe true)
    f.sup
      .createTenantDb(
        "acme",
        "ownkeys",
        TenantDbKind.DuckLake,
        Map.empty,
        "az://cont/ownkeys/",
        objectStore = Map("azure_account" -> "own", "azure_account_key" -> "a2V5"),
        gateBypass = true,
        writerTrusted = true
      )
      .unsafeRunSync()
      .isRight shouldBe true
  }
