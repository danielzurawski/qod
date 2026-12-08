package ai.starlake.quack.ondemand

import ai.starlake.quack.edge.adapter.NodeLoadTracker
import ai.starlake.quack.model.{
  Names,
  NodePlacement,
  NodeSpec,
  PoolCohort,
  PoolKey,
  Role,
  RoleDistribution,
  RunningNode,
  SplitSettings,
  Tenant,
  TenantDb,
  TenantDbKind
}
import ai.starlake.quack.ondemand.branch.BranchNames
import ai.starlake.quack.ondemand.fleet.MissingSlots
import ai.starlake.quack.ondemand.ha.PoolLocker
import ai.starlake.quack.ondemand.runtime.{KubernetesQuackBackend, QuackBackend}
import ai.starlake.quack.ondemand.state.{
  ControlPlaneStore,
  DbAdmin,
  InMemoryControlPlaneStore,
  RbacRole,
  RbacUser,
  RoleColumnPolicy,
  RowPolicyCommand
}
import ai.starlake.quack.route.NodeUnhealthy
import cats.effect.IO
import cats.effect.unsafe.implicits.global
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.time.Instant
import scala.collection.concurrent.TrieMap
import scala.concurrent.duration.DurationInt

class PoolSupervisorSpec extends AnyFlatSpec with Matchers:

  "PoolSupervisor.nodeId" should "replace underscores in tenant-db with hyphens (RFC 1123)" in {
    // tenant-db is the composed `${tenant}_${tenantDb}` Postgres name, which
    // legitimately carries an underscore. K8s pod + service names cannot,
    // so the node-id surface must hyphenize it.
    val k  = PoolKey("tpch", "tpch_tpch1", "sales")
    val id = PoolSupervisor.nodeId(k, 1)
    id shouldBe "quack--tpch--tpch-tpch1--sales--1"
    id should fullyMatch regex "[a-z0-9]([-a-z0-9]*[a-z0-9])?"
  }

  it should "hash a tenant-db name holding `-`, which no new create makes" in {
    val k = PoolKey("acme", "acme-default", "sales")
    PoolSupervisor.nodeId(k, 7) shouldBe "quack--acme--acme-default--sales-cd5039d9bc7b72ba-7"
  }

  it should "give pools that read alike under one `-` ids of their own, across fields" in {
    val a = PoolKey("acme", "acme_sales", "eu_west")
    val b = PoolKey("acme", "acme_sales_eu", "west")
    oldForm(a, 1) shouldBe oldForm(b, 1)
    PoolSupervisor.nodeId(a, 1) shouldBe "quack--acme--acme-sales--eu-west--1"
    PoolSupervisor.nodeId(b, 1) shouldBe "quack--acme--acme-sales-eu--west--1"
    val x  = PoolKey("x", "x_x_x_a", "b")
    val xx = PoolKey("x_x", "x_x_a", "b")
    oldForm(x, 1) shouldBe oldForm(xx, 1)
    PoolSupervisor.nodeId(x, 1) shouldBe "quack--x--x-x-x-a--b--1"
    PoolSupervisor.nodeId(xx, 1) shouldBe "quack--x-x--x-x-a--b--1"
  }

  it should "hash a key holding a name the rule refuses, however short: `--` cannot split it" in {
    // Names made before the rule stay, and these two would read alike under `--` though they do not
    // under `-`.
    val left  = PoolKey("acme", "acme_b__c", "p")
    val right = PoolKey("acme", "acme_b", "c__p")
    plainForm(left, 1) shouldBe plainForm(right, 1)
    oldForm(left, 1) should not be oldForm(right, 1)
    PoolSupervisor.nodeId(left, 1) shouldBe "quack--acme--acme-b--c--p-b67f892de30de2f0-1"
    PoolSupervisor.nodeId(right, 1) shouldBe "quack--acme--acme-b--c--p-e7d094d95c0f77d0-1"
    // A leading or trailing `_`, on any field.
    List(
      PoolKey("_t", "_t_d", "p"),
      PoolKey("t_", "t__d", "p"),
      PoolKey("t", "t_d_", "p"),
      PoolKey("t", "t_d", "_p"),
      PoolKey("t", "t_d", "p_"),
      PoolKey("t", "t_d", "__merge"),
      // A pool made before the rule, which set it no bound.
      PoolKey("t", "t_d", "1a"),
      PoolKey("t", "t_d", "my pool"),
      PoolKey("t", "t_d", "a.b"),
      PoolKey("t", "t_d", "a/b"),
      // A database a manifest brings, or a tenant.
      PoolKey("t", "t-d", "p"),
      PoolKey("t-t", "t-t_d", "p")
    ).foreach { key =>
      val id = PoolSupervisor.nodeId(key, 1)
      withClue(key)(id should fullyMatch regex "quack--.*[a-z0-9-]-[0-9a-f]{16}-1")
    }
    // A hash form never equals a plain one: only a plain id has `--` before its index.
    PoolSupervisor.nodeId(PoolKey("t", "t_d", "p"), 1) should fullyMatch regex ".*--1"
    // Worked out by hand, outside this JVM.
    PoolSupervisor.nodeId(PoolKey("acme", "acme_default", "1a"), 1) shouldBe
      "quack--acme--acme-default--1a-30735006a2f69b76-1"
    PoolSupervisor.nodeId(PoolKey("acme", "acme-x", "p"), 1) shouldBe
      "quack--acme--acme-x--p-dad688a6e868154f-1"
    PoolSupervisor.nodeId(PoolKey("acme", "acme_x", "p"), 1) shouldBe "quack--acme--acme-x--p--1"
  }

  it should "read anything outside `[a-z0-9-]` as `-` in a hashed id's start, and nowhere else" in {
    // Worked out by hand, outside this JVM. The hash tells apart what now reads alike.
    val start = "quack--acme--acme-default--"
    List(
      "my pool" -> s"${start}my-pool-97f5329d057a9684-1",
      "a/b"     -> s"${start}a-b-03f94c68ae126e43-1",
      "a.b"     -> s"${start}a-b-75faa581e786a3e6-1",
      "1a"      -> s"${start}1a-30735006a2f69b76-1"
    ).foreach { (pool, expected) =>
      val id = PoolSupervisor.nodeId(PoolKey("acme", "acme_default", pool), 1)
      withClue(pool)(id shouldBe expected)
    }
    // Whichever name holds it, whatever it is, and past the limit.
    List(
      PoolKey("acme", "acme_default", "my pool"),
      PoolKey("acme", "acme_default", "a/b"),
      PoolKey("acme", "acme_default", "a.b"),
      PoolKey("acme", "acme_default", "1a"),
      PoolKey("acme", "acme_default", "café"),
      PoolKey("acme", "acme_default", "a\tb"),
      PoolKey("acme", "acme_default", "𝐀"),
      PoolKey("acme", "my db", "p"),
      PoolKey("acme", "a.b/c", "p"),
      PoolKey("acme", "acme_default", "a b" * 30)
    ).foreach { key =>
      val id = PoolSupervisor.nodeId(key, 1)
      withClue(s"$key gave $id: ") {
        id.length should be <= 63
        ServiceNameRule.matches(id) shouldBe true
        LabelValueRule.matches(id) shouldBe true
        id should fullyMatch regex "quack--[a-z0-9-]+-[0-9a-f]{16}-1"
      }
    }
    // The cut falls on what the start reads as: past the limit, an id is 63 characters.
    PoolSupervisor.nodeId(PoolKey("acme", "acme_default", "𝐀" * 40), 1).length shouldBe 63
    // The plain form is what it was, and a name it holds never meets one this mapping makes.
    PoolSupervisor.nodeId(PoolKey("acme", "acme_default", "a-b"), 1) shouldBe s"${start}a-b--1"
  }

  it should "hash a branch's node, whose names hold `__` by design, and keep it in 63 characters" in {
    val branch = BranchNames.newId()
    val names  = List("acme" -> "acme_tpch", "wayne_corp" -> "wayne_corp_sales_2026")
    names.foreach { (tenant, parent) =>
      val key =
        PoolKey(tenant, BranchNames.tenantDbName(parent, branch), BranchNames.poolName(branch))
      val id = PoolSupervisor.nodeId(key, 1)
      id.length shouldBe 63
      id should fullyMatch regex "quack--.*-[0-9a-f]{16}-1"
    }
  }

  it should "compose exactly these ids, whichever replica or release composes them" in {
    // Worked out by hand, outside this JVM: 16 hex characters of the SHA-256 of the tenant,
    // tenant-db, pool and index as given, joined by a NUL, before `-<index>`, in 63 characters.
    PoolSupervisor.nodeId(
      PoolKey("wayne_corp", "wayne_corp_sales_2026__br_ab12cd34", "__br_ab12cd34"),
      1
    ) shouldBe "quack--wayne-corp--wayne-corp-sales-2026--br-1bec1026d140bc18-1"
    PoolSupervisor.nodeId(
      PoolKey("acme", "acme_tpch__br_ab12cd34", "__br_ab12cd34"),
      1
    ) shouldBe "quack--acme--acme-tpch--br-ab12cd34----br-ab-8aca0b84a5283696-1"
    PoolSupervisor.nodeId(
      PoolKey("t" * 61, "t" * 61 + "_d", "p" * 63),
      Int.MaxValue
    ) shouldBe "quack--tttttttttttttttttttttttttttt-1ccfb0cbc814245e-2147483647"
  }

  it should "leave an id of 63 characters plain, and shorten one of 64" in {
    val at63 = PoolKey("acme", "acme_default", "p" * 33)
    plainForm(at63, 1).length shouldBe 63
    PoolSupervisor.nodeId(at63, 1) shouldBe
      "quack--acme--acme-default--ppppppppppppppppppppppppppppppppp--1"
    val at64 = PoolKey("acme", "acme_default", "p" * 34)
    plainForm(at64, 1).length shouldBe 64
    PoolSupervisor.nodeId(at64, 1) shouldBe
      "quack--acme--acme-default--ppppppppppppppppp-aeb52d900b8bc3e6-1"
    // One pool's ids can sit on both sides, when its index gains a digit.
    PoolSupervisor.nodeId(at63, 9) shouldBe plainForm(at63, 9)
    plainForm(at63, 10).length shouldBe 64
    val tenth = PoolSupervisor.nodeId(at63, 10)
    tenth.length shouldBe 63
    tenth should endWith("-10")
  }

  it should "tell apart two long keys that share a prefix, or that shift across fields" in {
    val shared = "p" * 100
    val a      = PoolKey("acme", "acme_default", s"${shared}a")
    val b      = PoolKey("acme", "acme_default", s"${shared}b")
    // Only the hash and the index can tell these apart: the cut falls inside what they share.
    val ids = List(
      PoolSupervisor.nodeId(a, 1),
      PoolSupervisor.nodeId(b, 1),
      PoolSupervisor.nodeId(a, 2),
      PoolSupervisor.nodeId(b, 2)
    )
    ids.distinct.size shouldBe 4
    ids.map(_.dropRight("-0123456789abcdef-1".length)).distinct.size shouldBe 1
    // These two read the same under one `-`, and the cut leaves them only the hash.
    val left  = PoolKey("acme", "acme_" + "x" * 50, "y_z")
    val right = PoolKey("acme", "acme_" + "x" * 50 + "_y", "z")
    oldForm(left, 1) shouldBe oldForm(right, 1)
    PoolSupervisor.nodeId(left, 1) should not be PoolSupervisor.nodeId(right, 1)
    // A pool made before the rule can hold `/`, so `/` cannot separate the names in the hash: these
    // two would join to the same text around it.
    val slashLeft  = PoolKey("acme", "acme_" + "x" * 60 + "/q", "y")
    val slashRight = PoolKey("acme", "acme_" + "x" * 60, "q/y")
    PoolSupervisor.nodeId(slashLeft, 1).dropRight("-0123456789abcdef-1".length) shouldBe
      PoolSupervisor.nodeId(slashRight, 1).dropRight("-0123456789abcdef-1".length)
    PoolSupervisor.nodeId(slashLeft, 1) should not be PoolSupervisor.nodeId(slashRight, 1)
    // And a letter moved across the end of a name: the hash must keep the names apart.
    val endLeft  = PoolKey("acme", "acme_" + "x" * 50 + "a", "b")
    val endRight = PoolKey("acme", "acme_" + "x" * 50, "ab")
    PoolSupervisor.nodeId(endLeft, 1) should not be PoolSupervisor.nodeId(endRight, 1)
    // Two long pools that read the same in one database, which a manifest can still bring.
    val hyphen     = PoolKey("acme", "acme_" + "x" * 50, "eu-west")
    val underscore = PoolKey("acme", "acme_" + "x" * 50, "eu_west")
    PoolSupervisor.nodeId(hyphen, 1) should not be PoolSupervisor.nodeId(underscore, 1)
  }

  it should "give distinct pools distinct ids and Secret names, for any names the rule lets through" in {
    val generated = ruleNodes(seed = 20261104L, count = 6000)
    val nodes     = generated ++ List(
      (PoolKey("acme", "acme_sales", "eu_west"), 1),
      (PoolKey("acme", "acme_sales_eu", "west"), 1),
      (PoolKey("x", "x_x_x_a", "b"), 1),
      (PoolKey("x_x", "x_x_a", "b"), 1),
      // They read the same, so the one no new create makes, which a manifest can bring, is hashed.
      (PoolKey("acme", "acme-x", "p"), 1),
      (PoolKey("acme", "acme_x", "p"), 1)
    )
    // The property must have run on both sides of the limit, on every width of an index, and on
    // names that really do shift across fields: some read alike under one `-`.
    val (short, long) = nodes.partition((k, i) => plainForm(k, i).length <= 63)
    short.size should be > 400
    long.size should be > 400
    long.map(_._2.toString.length).toSet should contain allOf (1, 2, 10)
    val keys = nodes.map(_._1).distinctBy(k => (k.tenant, k.tenantDb, Names.reading(k.pool)))
    keys.groupBy(oldForm(_, 1)).values.count(_.size > 1) should be > 10
    keys.groupBy(oldForm(_, 1)).values.count(_.map(_.tenant).distinct.size > 1) should be > 0
    generated.foreach { (key, _) =>
      withClue(key)(Names.newCreateCouldMake(key.tenant, key.tenantDb, key.pool) shouldBe true)
    }
    nodes.foreach { (key, index) =>
      val id = PoolSupervisor.nodeId(key, index)
      withClue(s"$key at $index gave $id: ") {
        id.length should be <= 63
        ServiceNameRule.matches(id) shouldBe true
        LabelValueRule.matches(id) shouldBe true
        // Pure: another replica, given the same names, composes the same id.
        PoolSupervisor.nodeId(PoolKey(key.tenant, key.tenantDb, key.pool), index) shouldBe id
        // The index stays last: read with the parser fresh slots are numbered by.
        val running =
          RunningNode(id, key, Role.Dual, "h", 1, "t", None, None, Instant.EPOCH, maxConcurrent = 1)
        MissingSlots.nextIndexBase(List(running)) shouldBe index
        val whole = plainForm(key, index)
        if whole.length <= 63 && Names.newCreateCouldMake(key.tenant, key.tenantDb, key.pool) then
          id shouldBe whole
        else
          if whole.length > 63 then id.length shouldBe 63
          id should fullyMatch regex s".*-[0-9a-f]{16}-$index"
          whole should startWith(id.dropRight(s"-0123456789abcdef-$index".length))
      }
    }
    // Two different keys, two ids at each index, and their Secrets their own.
    List(1, 10).foreach { index =>
      val ids = keys.map(PoolSupervisor.nodeId(_, index))
      ids.distinct.size shouldBe ids.size
    }
    val prefixes = List(
      KubernetesQuackBackend.NodeEnvSecretPrefix,
      KubernetesQuackBackend.FederationSecretPrefix
    )
    prefixes.foreach { prefix =>
      val secrets = keys.map(KubernetesQuackBackend.perPoolSecretName(prefix, _))
      secrets.distinct.size shouldBe secrets.size
    }
  }

  // What an API server answers 422 to: a Service name is an RFC 1035 label, and the id is also the
  // value of the `quack-node-id` label.
  private val ServiceNameRule = "[a-z]([-a-z0-9]*[a-z0-9])?".r
  private val LabelValueRule  = "(([A-Za-z0-9][-A-Za-z0-9_.]*)?[A-Za-z0-9])?".r

  /** A key's id before `--`, which a node started by an earlier release keeps. */
  private def oldForm(key: PoolKey, index: Int): String =
    s"quack-${key.tenant}-${key.tenantDb}-${key.pool}-$index".replace('_', '-')

  /** A key's id with `--` between fields, before any cut. */
  private def plainForm(key: PoolKey, index: Int): String =
    s"quack--${Names.reading(key.tenant)}--${Names.reading(key.tenantDb)}--" +
      s"${Names.reading(key.pool)}--$index"

  /** Keys the name rule lets through, of few letters so that many shift across fields, with every
    * width of an index, past 63 characters often enough.
    */
  private def ruleNodes(seed: Long, count: Int): List[(PoolKey, Int)] =
    val random                    = new scala.util.Random(seed)
    def pick(chars: String): Char = chars(random.nextInt(chars.length))
    def segment(): String         =
      val length = if random.nextInt(8) == 0 then 8 + random.nextInt(12) else 1 + random.nextInt(2)
      (pick("ab") +: List.fill(length - 1)(pick("ab0"))).mkString
    def name(separators: String): String =
      val segments = List.fill(1 + random.nextInt(4))(segment())
      segments.reduce((a, b) => s"$a${pick(separators)}$b")
    val indices = Vector(1, 2, 9, 10, 99, 100, 12345, Int.MaxValue)
    val tenants = Vector("a", "b", "a_a", "a_b", "a_a_b")
    List
      .fill(count) {
        val tenant =
          if random.nextBoolean() then tenants(random.nextInt(tenants.size)) else name("_")
        Names.normalizeTenantDbName(tenant, name("_")).toOption.map { db =>
          (PoolKey(tenant, db, name("_-")), indices(random.nextInt(indices.size)))
        }
      }
      .flatten

  "PoolSupervisor.replaceLastSegment" should "derive sibling paths for filesystem roots" in {
    PoolSupervisor.replaceLastSegment(
      "./ducklake/tpch",
      "acme_tpch"
    ) shouldBe "./ducklake/acme_tpch"
    PoolSupervisor.replaceLastSegment("/var/data/tpch", "acme_tpch") shouldBe "/var/data/acme_tpch"
    PoolSupervisor.replaceLastSegment("tpch", "acme_tpch") shouldBe "acme_tpch"
  }

  it should "preserve the scheme separator for URI-style roots (DuckLake __ducklake_metadata.data_path match)" in {
    // Regression: `java.nio.file.Paths.get` collapses `s3://...` to `s3:/...`,
    // which made DuckLake refuse to re-ATTACH the catalog at the loader's
    // canonical `s3://...` form. See run-local-stack-k8s.sh failure.
    PoolSupervisor.replaceLastSegment("s3://qod-ducklake/tpch", "acme_tpch") shouldBe
      "s3://qod-ducklake/acme_tpch"
    PoolSupervisor.replaceLastSegment("gs://bucket/tpch", "acme_tpch") shouldBe
      "gs://bucket/acme_tpch"
    PoolSupervisor.replaceLastSegment("azure://acct/ctr/tpch", "acme_tpch") shouldBe
      "azure://acct/ctr/acme_tpch"
  }

  it should "fall back gracefully when the URI has only a bucket segment" in {
    PoolSupervisor.replaceLastSegment("s3://qod-ducklake", "acme_tpch") shouldBe "s3://acme_tpch"
  }

  private val key: PoolKey = PoolKey("acme", "acme_default", "sales")
  private val ms           = Map("pgHost" -> "localhost")

  /** Captures NodeSpecs as the backend sees them - used to assert the metastore that PoolSupervisor
    * passes through.
    */
  private final class CapturingBackend extends QuackBackend:
    /** What `allowsLocalFiles` answers; a test turns local files off with it. */
    @volatile var allowsLocal: Boolean = true
    def allowsLocalFiles: Boolean      = allowsLocal

    private val nodes = TrieMap.empty[String, RunningNode]
    val specs         = scala.collection.mutable.ListBuffer.empty[NodeSpec]
    val stopped       = scala.collection.mutable.Set.empty[String]

    /** Completed starts per pool, safe to read while another thread starts nodes. */
    val startsByPool = TrieMap.empty[PoolKey, java.util.concurrent.atomic.AtomicInteger]
    def startsOf(key: PoolKey): Int = startsByPool.get(key).map(_.get).getOrElse(0)

    /** Node ids whose stop raises (simulated apiserver failure). */
    val failStops = scala.collection.mutable.Set.empty[String]

    /** Node ids whose start raises (a non-NoFreeServer start failure). */
    val failStarts = scala.collection.mutable.Set.empty[String]

    /** Node ids whose start never completes (cancellation tests); `hangEntered` records the starts
      * that reached the hang.
      */
    val hangStarts  = scala.collection.mutable.Set.empty[String]
    val hangEntered = TrieMap.empty[String, Unit]

    /** pid stamped on started nodes; None simulates the k8s backend. */
    var spawnPid: Option[Long] = Some(1L)

    /** liveNodeIds answer; None = cannot enumerate (default trait behavior). */
    var liveIds: Option[Set[String]] = None

    def start(spec: NodeSpec): IO[RunningNode] =
      if failStarts.contains(spec.nodeId) then
        IO.raiseError(new RuntimeException(s"start of ${spec.nodeId} failed"))
      else if hangStarts.contains(spec.nodeId) then
        IO { hangEntered.put(spec.nodeId, ()); () } *> IO.never
      else
        IO {
          specs += spec
          startsByPool
            .getOrElseUpdate(spec.poolKey, new java.util.concurrent.atomic.AtomicInteger)
            .incrementAndGet()
          val n = RunningNode(
            spec.nodeId,
            spec.poolKey,
            spec.role,
            "127.0.0.1",
            21000 + nodes.size,
            "tok-" + spec.nodeId,
            spawnPid,
            None,
            Instant.EPOCH,
            maxConcurrent = spec.maxConcurrent
          )
          nodes.put(spec.nodeId, n); n
        }
    def stop(key: PoolKey, id: String): IO[Unit] =
      if failStops.contains(id) then
        IO.raiseError(new RuntimeException(s"apiserver 503 stopping $id"))
      else IO { stopped += id; nodes.remove(id); () }
    def isAlive(id: String): Boolean                                = nodes.contains(id)
    def discoverExisting(): IO[List[RunningNode]]                   = IO.pure(nodes.values.toList)
    def cleanup(): IO[Unit]                                         = IO(nodes.clear())
    override def liveNodeIds(key: PoolKey): IO[Option[Set[String]]] = IO.pure(liveIds)

  private def fakeBackend(): QuackBackend = new CapturingBackend

  /** Supervisor + tenant `acme` + tenant-db `acme_default` carrying the test metastore. Pool tests
    * can call `createPool(key, ...)` directly.
    */
  private def freshSupervisor() =
    val sup = new PoolSupervisor(
      fakeBackend(),
      new NodeLoadTracker,
      new InMemoryControlPlaneStore()
    )
    sup.createTenant(Tenant("acme")).unsafeRunSync()
    sup
      .createTenantDb(
        "acme",
        "default",
        TenantDbKind.InMemory,
        Map.empty,
        dataPath = "",
        writerTrusted = true
      )
      .unsafeRunSync()
    sup

  private def freshSupervisorWithBackend(): (PoolSupervisor, CapturingBackend) =
    val b   = new CapturingBackend
    val sup = new PoolSupervisor(
      b,
      new NodeLoadTracker,
      new InMemoryControlPlaneStore()
    )
    (sup, b)

  /** Like freshSupervisorWithBackend but also hands back the store, for tests that seed or inspect
    * rows the in-memory supervisor state never saw.
    */
  private def freshSupervisorWithStore()
      : (PoolSupervisor, CapturingBackend, InMemoryControlPlaneStore) =
    val b   = new CapturingBackend
    val st  = new InMemoryControlPlaneStore()
    val sup = new PoolSupervisor(b, new NodeLoadTracker, st)
    sup.createTenant(Tenant("acme")).unsafeRunSync()
    sup
      .createTenantDb(
        "acme",
        "default",
        TenantDbKind.InMemory,
        Map.empty,
        dataPath = "",
        writerTrusted = true
      )
      .unsafeRunSync()
    (sup, b, st)

  "PoolSupervisor.dataPaths" should "list tenant-db, metastore and default data paths, and drop a deleted one" in:
    val sup = new PoolSupervisor(
      fakeBackend(),
      new NodeLoadTracker,
      new InMemoryControlPlaneStore(),
      defaultMetastore = Map("dataPath" -> "./ducklake/tpch")
    )
    sup.createTenant(Tenant("acme")).unsafeRunSync()
    sup
      .createTenantDb(
        "acme",
        "sales",
        TenantDbKind.DuckDbFile,
        Map("dbName" -> "acme_sales", "schemaName" -> "main", "dataPath" -> "gs://ops-lake/x"),
        dataPath = "/var/data/sales/duck.db",
        writerTrusted = true
      )
      .unsafeRunSync()
      .isRight shouldBe true
    sup.dataPaths().toSet shouldBe
      Set(
        "./ducklake/tpch",
        "/var/data/sales/duck.db",
        "/var/data/sales/duck.db" + ai.starlake.quack.edge.authz.location.DataFolders.NamePrefixMarker,
        "gs://ops-lake/x"
      )
    val dbName =
      sup.listTenantDbsByTenant("acme").find(_.dataPath.startsWith("/var/data")).get.name
    sup.deleteTenantDb("acme", dbName).unsafeRunSync() shouldBe Right(())
    sup.dataPaths() shouldBe List("./ducklake/tpch")

  /** A supervisor whose store holds tenant `acme` and the given tenant-db rows, hydrated through
    * `restore()`: rows with no data path of their own reach the cache that way (manifest import, a
    * legacy row), never through createTenantDb's validator.
    */
  private def supWithRows(defaults: Map[String, String], rows: List[TenantDb]): PoolSupervisor =
    val st  = new InMemoryControlPlaneStore()
    val sup =
      new PoolSupervisor(fakeBackend(), new NodeLoadTracker, st, defaultMetastore = defaults)
    st.upsertTenant(Tenant("acme", "acme"))
    rows.foreach(st.upsertTenantDb)
    sup.restore()
    sup

  private def pathless(name: String, kind: TenantDbKind = TenantDbKind.DuckLake): TenantDb =
    TenantDb(
      id = s"td-$name",
      tenantId = "acme",
      name = name,
      kind = kind,
      metastore = Map.empty,
      dataPath = ""
    )

  /** The location rules `sup` feeds a user holding an S3 credential for `s3://lake/`, of a tenant
    * that authorized the local folder `/srv/qod-files/acme/lake/`.
    */
  private def rulesOf(sup: PoolSupervisor) =
    val locs = List(
      ai.starlake.quack.model
        .TenantLocation("tl-2", "acme", "local", "/srv/qod-files/acme/lake/", 0L, None)
    )
    new ai.starlake.quack.edge.authz.location.LiveLocationRules(
      holders = () => sup.dataPathHolders(),
      unpurgedPrefixes = () => Nil,
      tenantLocations = _ => locs,
      userScopes = _ => Right(List("s3://lake/")),
      filesRoot = Some("/srv/qod-files"),
      sameHost = false
    ).rulesFor("acme", "u-1").toOption.get

  private def checked(path: String, rules: ai.starlake.quack.edge.authz.location.LocationRules) =
    ai.starlake.quack.edge.authz.location.LocationChecker.check(path, rules)

  it should "deny each default-path DuckLake database at its own folder beside the default" in:
    val sup =
      supWithRows(Map("dataPath" -> "s3://lake/qod/tpch"), List(pathless("a"), pathless("b")))
    sup.dataPaths().toSet shouldBe Set("s3://lake/qod/a", "s3://lake/qod/b", "s3://lake/qod/tpch")
    val rules  = rulesOf(sup)
    val denied = ai.starlake.quack.edge.authz.location.LocationChecker.DataFolder
    checked("s3://lake/qod/a/main/t/x.parquet", rules) shouldBe
      Left(s"s3://lake/qod/a/main/t/x.parquet $denied")
    checked("s3://lake/qod/b/main/t/x.parquet", rules) shouldBe
      Left(s"s3://lake/qod/b/main/t/x.parquet $denied")
    checked("s3://lake/qod/tpch/x.parquet", rules).isLeft shouldBe true
    checked("s3://lake/qod/other-file.csv", rules) shouldBe Right(())

  it should "deny each default-path DuckLake database beside a local default too" in:
    val sup = supWithRows(
      Map("dataPath" -> "/srv/qod-files/acme/lake/tpch"),
      List(pathless("a"), pathless("b"))
    )
    val rules  = rulesOf(sup)
    val denied = ai.starlake.quack.edge.authz.location.LocationChecker.DataFolder
    checked("/srv/qod-files/acme/lake/a/main/t/x.parquet", rules) shouldBe
      Left(s"/srv/qod-files/acme/lake/a/main/t/x.parquet $denied")
    checked("/srv/qod-files/acme/lake/b/x.parquet", rules) shouldBe
      Left(s"/srv/qod-files/acme/lake/b/x.parquet $denied")
    checked("/srv/qod-files/acme/lake/other-file.csv", rules) shouldBe Right(())

  it should "count a DuckLake or duckdb-file database whose nodes get no data path as unplaced" in:
    val unplaced = ai.starlake.quack.edge.authz.location.DataFolders.Unplaced
    val sup      = supWithRows(
      Map.empty,
      List(
        pathless("a"),
        pathless("f", TenantDbKind.DuckDbFile),
        pathless("m", TenantDbKind.InMemory)
      )
    )
    sup.dataPaths() shouldBe List(unplaced)
    val rules = rulesOf(sup)
    checked("/srv/qod-files/acme/lake/x.csv", rules) shouldBe
      Left(
        "/srv/qod-files/acme/lake/x.csv is a database data folder (a database whose data path " +
          "this manager cannot place may lie there)"
      )
    checked("s3://lake/x.csv", rules) shouldBe Right(())
    supWithRows(Map.empty, List(pathless("m", TenantDbKind.InMemory))).dataPaths() shouldBe Nil

  it should "name each unplaced tenant-db in one WARN, however often the rules are read" in:
    val (_, events) =
      ai.starlake.quack.ondemand.runtime.testkit.LogCapture
        .logged(classOf[PoolSupervisor].getName) {
          val sup =
            supWithRows(Map.empty, List(pathless("a"), pathless("f", TenantDbKind.DuckDbFile)))
          (1 to 3).foreach(_ => rulesOf(sup))
          sup.restore()
          (1 to 3).foreach(_ => rulesOf(sup))
        }
    val warned = events.filter(e =>
      e.getLevel == ch.qos.logback.classic.Level.WARN &&
        e.getFormattedMessage.startsWith("location rules: tenant-db ")
    )
    warned.size shouldBe 2
    warned.map(_.getFormattedMessage).exists(_.contains("acme/a (td-a)")) shouldBe true
    warned.map(_.getFormattedMessage).exists(_.contains("acme/f (td-f)")) shouldBe true

  it should "name the owners of a data path as the deny set lists it" in:
    // Phase C ledger T5C-2: the location rules' WARN for a path they cannot place names these.
    val sup = supWithRows(
      Map("dataPath" -> "./lake/qod/default"),
      List(
        pathless("a"),
        pathless("f", TenantDbKind.DuckDbFile).copy(dataPath = "./files/f.duckdb")
      )
    )
    sup.dataPathOwners("./lake/qod/a") shouldBe List("tenant-db acme/a (td-a)")
    sup.dataPathOwners(" ./files/f.duckdb*") shouldBe List("tenant-db acme/f (td-f)")
    sup.dataPathOwners("./lake/qod/default") shouldBe List("the default metastore")
    sup.dataPathOwners("./elsewhere") shouldBe Nil

  it should "derive the data paths once, and again only after a tenant-db change" in:
    val sup   = supWithRows(Map("dataPath" -> "s3://lake/qod/tpch"), List(pathless("a")))
    val first = sup.dataPaths()
    sup.dataPaths() should be theSameInstanceAs first
    sup
      .createTenantDb(
        "acme",
        "sales",
        TenantDbKind.DuckDbFile,
        Map("dbName" -> "acme_sales", "schemaName" -> "main"),
        dataPath = "/var/data/sales/duck.db",
        writerTrusted = true
      )
      .unsafeRunSync()
      .isRight shouldBe true
    val second = sup.dataPaths()
    second should not be theSameInstanceAs(first)
    second should contain("/var/data/sales/duck.db")
    sup.restore()
    sup.dataPaths() should contain("/var/data/sales/duck.db")

  // ---------- createPool / scale / setMaxConcurrent / stopPool ----------

  "PoolSupervisor.createPool" should "start N nodes matching the role distribution" in:
    val sup   = freshSupervisor()
    val nodes = sup.createPool(key, RoleDistribution(0, 2, 1)).unsafeRunSync()
    nodes.map(_.role).sortBy(_.toString) shouldBe List(Role.Dual, Role.ReadOnly, Role.ReadOnly)
    sup.list().map(_.key) shouldBe List(key)

  it should "reject distribution that doesn't sum" in:
    val sup = freshSupervisor()
    intercept[IllegalArgumentException](
      sup.createPool(key, RoleDistribution(-1, 2, 0)).unsafeRunSync()
    )

  it should "apply pool-level maxConcurrentPerNode to every node at create" in:
    val sup   = freshSupervisor()
    val nodes =
      sup.createPool(key, RoleDistribution(0, 1, 1), maxConcurrentPerNode = 4).unsafeRunSync()
    nodes.forall(_.maxConcurrent == 4) shouldBe true

  it should "fail with IllegalStateException when the tenant-db does not exist" in:
    val (sup, _) = freshSupervisorWithBackend()
    sup.createTenant(Tenant("acme")).unsafeRunSync()
    // No createTenantDb -> createPool should refuse.
    intercept[IllegalStateException](
      sup.createPool(key, RoleDistribution(0, 0, 1)).unsafeRunSync()
    )

  "a spawned node" should "carry no engine lockdown block: qod-node enforces on every pool" in:
    val (sup, backend) = freshSupervisorWithBackend()
    sup.createTenant(Tenant("acme")).unsafeRunSync()
    sup
      .createTenantDb(
        "acme",
        "default",
        TenantDbKind.InMemory,
        Map.empty,
        dataPath = "",
        writerTrusted = true
      )
      .unsafeRunSync()
    sup.createPool(key, RoleDistribution(0, 0, 1)).unsafeRunSync()
    val spec = backend.specs.last
    spec.productElementNames.toList should not contain "lockdownSql"
    spec.productIterator
      .collect { case s: String => s }
      .exists(_.contains("disabled_filesystems")) shouldBe false

  // ---- autoscaleBand / setPoolAutoscale: owner-declared scale-out band ----

  "PoolSupervisor.autoscaleBand" should "persist and expose the autoscale band" in:
    val sup = freshSupervisor()
    sup
      .createPool(key, RoleDistribution(0, 1, 0), minNodes = Some(1), maxNodes = Some(3))
      .unsafeRunSync()
    sup.autoscaleBand(key) shouldBe Some((1, 3))

  it should "return None for a fixed-size pool" in:
    val sup = freshSupervisor()
    sup.createPool(key, RoleDistribution(0, 1, 0)).unsafeRunSync()
    sup.autoscaleBand(key) shouldBe None

  "PoolSupervisor.setPoolAutoscale" should "set and clear the band" in:
    val sup = freshSupervisor()
    sup.createPool(key, RoleDistribution(0, 1, 0)).unsafeRunSync()
    sup.autoscaleBand(key) shouldBe None
    sup.setPoolAutoscale(key, Some((1, 4))).unsafeRunSync().isRight shouldBe true
    sup.autoscaleBand(key) shouldBe Some((1, 4))
    sup.setPoolAutoscale(key, None).unsafeRunSync().isRight shouldBe true
    sup.autoscaleBand(key) shouldBe None

  it should "return Left for an unknown pool" in:
    val sup = freshSupervisor()
    sup
      .setPoolAutoscale(PoolKey("no", "such", "pool"), Some((1, 2)))
      .unsafeRunSync()
      .isLeft shouldBe true

  // ---- splitSettings / setPoolSplit: the pool's distributed-query settings ----

  "PoolSupervisor.splitSettings" should "default to split off and persist a create's settings" in:
    val (sup, _, st) = freshSupervisorWithStore()
    sup.createPool(key, RoleDistribution(0, 1, 0)).unsafeRunSync()
    sup.splitSettings(key) shouldBe Some(SplitSettings.Default)
    val other  = PoolKey(key.tenant, key.tenantDb, "other")
    val chosen = SplitSettings(enabled = true)
    sup
      .createPool(other, RoleDistribution(0, 1, 0), split = chosen)
      .unsafeRunSync()
    sup.splitSettings(other) shouldBe Some(chosen)
    sup.splitSettings(PoolKey("no", "such", "pool")) shouldBe None
    val stored = storedPools(st).map(p => p.name -> p.split).toMap
    stored(key.pool) shouldBe SplitSettings.Default
    stored(other.pool) shouldBe chosen

  private def storedPools(st: InMemoryControlPlaneStore): List[ai.starlake.quack.model.Pool] =
    st.listTenants().flatMap(t => st.listTenantDbs(t.id)).flatMap(db => st.listPools(db.id))

  "PoolSupervisor.setPoolSplit" should "apply an update to the stored settings" in:
    val sup = freshSupervisor()
    sup.createPool(key, RoleDistribution(0, 1, 0)).unsafeRunSync()
    sup.setPoolSplit(key, _.copy(enabled = true)).unsafeRunSync().map(_.split) shouldBe
      Right(SplitSettings(enabled = true))
    sup.setPoolSplit(key, _.copy(enabled = false)).unsafeRunSync().isRight shouldBe true
    sup.splitSettings(key) shouldBe Some(SplitSettings(enabled = false))

  it should "apply an update to the stored row, which a peer replica may have changed" in:
    val (sup, _, st) = freshSupervisorWithStore()
    sup.createPool(key, RoleDistribution(0, 1, 0)).unsafeRunSync()
    val peer = SplitSettings(enabled = true)
    // a peer replica wrote the row; this supervisor's cache is stale
    st.setPoolSplit(storedPools(st).find(_.name == key.pool).get.id, peer)
    sup.splitSettings(key) shouldBe Some(SplitSettings.Default)
    // the update flips what it is given: applied to the stored row (on) it turns split off,
    // applied to the stale cache (off) it would turn it on
    val expected = SplitSettings(enabled = false)
    sup
      .setPoolSplit(key, s => s.copy(enabled = !s.enabled))
      .unsafeRunSync()
      .map(_.split) shouldBe Right(expected)
    storedPools(st).find(_.name == key.pool).map(_.split) shouldBe Some(expected)
    sup.splitSettings(key) shouldBe Some(expected)

  it should "not be reverted by another setter writing back this replica's cached row" in:
    val (sup, _, st) = freshSupervisorWithStore()
    sup.createPool(key, RoleDistribution(0, 1, 0)).unsafeRunSync()
    val peer = SplitSettings(enabled = true)
    st.setPoolSplit(storedPools(st).find(_.name == key.pool).get.id, peer)
    sup.splitSettings(key) shouldBe Some(SplitSettings.Default)
    sup.setPoolAutoscale(key, Some((1, 3))).unsafeRunSync().isRight shouldBe true
    storedPools(st).find(_.name == key.pool).map(_.split) shouldBe Some(peer)

  it should "return NotFound for an unknown pool" in:
    val sup = freshSupervisor()
    val r   = sup.setPoolSplit(PoolKey("no", "such", "pool"), identity).unsafeRunSync()
    r should matchPattern { case Left(_: SupervisorError.NotFound) => }

  it should "reach a peer replica through the topology notice it publishes" in:
    val st     = new InMemoryControlPlaneStore()
    val peer   = new PoolSupervisor(fakeBackend(), new NodeLoadTracker, st)
    val notify = new ai.starlake.quack.ondemand.ha.StateChangePublisher:
      def topologyChanged(): Unit = peer.restore()
      def rbacChanged(): Unit     = ()
    val writer = new PoolSupervisor(fakeBackend(), new NodeLoadTracker, st, publish = notify)
    writer.createTenant(Tenant("acme")).unsafeRunSync()
    writer
      .createTenantDb(
        "acme",
        "default",
        TenantDbKind.InMemory,
        Map.empty,
        dataPath = "",
        writerTrusted = true
      )
      .unsafeRunSync()
    writer.createPool(key, RoleDistribution(0, 1, 0)).unsafeRunSync()
    peer.restore()
    peer.splitSettings(key) shouldBe Some(SplitSettings.Default)
    writer.setPoolSplit(key, _.copy(enabled = true)).unsafeRunSync().isRight shouldBe true
    peer.splitSettings(key).map(_.enabled) shouldBe Some(true)

  // ---- initSql: free-form per-pool SQL, on its own beside the federation blob ----
  //
  // Operators set things like `SET memory_limit='8GB';` or `INSTALL httpfs;`
  // here. It travels as NodeSpec.tenantPoolInitSql with its trust flag, never
  // inside extraSetupSql (the manager's own SQL), so qod-node can run a tenant
  // admin's text under its tenant initSql allowlist; the spawn script still runs
  // it before the federation blob.

  it should "ship initSql as NodeSpec.tenantPoolInitSql, untrusted for a tenant admin's" in:
    val (sup, backend) = freshSupervisorWithBackend()
    sup.createTenant(Tenant("acme")).unsafeRunSync()
    sup
      .createTenantDb(
        "acme",
        "default",
        TenantDbKind.InMemory,
        Map.empty,
        dataPath = "",
        writerTrusted = true
      )
      .unsafeRunSync()
    val pragma = "SET memory_limit='8GB';"
    sup.createPool(key, RoleDistribution(0, 0, 1), initSql = pragma).unsafeRunSync()
    backend.specs.size shouldBe 1
    backend.specs.head.tenantPoolInitSql shouldBe pragma
    backend.specs.head.tenantPoolInitTrusted shouldBe false
    backend.specs.head.extraSetupSql shouldBe ""

  it should "mark a superuser's pool initSql trusted on the NodeSpec" in:
    val (sup, backend) = freshSupervisorWithBackend()
    sup.createTenant(Tenant("acme")).unsafeRunSync()
    sup
      .createTenantDb(
        "acme",
        "default",
        TenantDbKind.InMemory,
        Map.empty,
        dataPath = "",
        writerTrusted = true
      )
      .unsafeRunSync()
    sup
      .createPool(key, RoleDistribution(0, 0, 1), initSql = "SET threads=2;", initSqlTrusted = true)
      .unsafeRunSync()
    backend.specs.head.tenantPoolInitTrusted shouldBe true

  it should "expose initSql on the PoolState so the UI can render it later" in:
    val (sup, _) = freshSupervisorWithBackend()
    sup.createTenant(Tenant("acme")).unsafeRunSync()
    sup
      .createTenantDb(
        "acme",
        "default",
        TenantDbKind.InMemory,
        Map.empty,
        dataPath = "",
        writerTrusted = true
      )
      .unsafeRunSync()
    sup.createPool(key, RoleDistribution(0, 0, 1), initSql = "SET threads=2;").unsafeRunSync()
    sup.get(key).map(_.initSql) shouldBe Some("SET threads=2;")

  it should "default initSql to the empty string for backward compat" in:
    val (sup, backend) = freshSupervisorWithBackend()
    sup.createTenant(Tenant("acme")).unsafeRunSync()
    sup
      .createTenantDb(
        "acme",
        "default",
        TenantDbKind.InMemory,
        Map.empty,
        dataPath = "",
        writerTrusted = true
      )
      .unsafeRunSync()
    sup.createPool(key, RoleDistribution(0, 0, 1)).unsafeRunSync()
    sup.get(key).map(_.initSql) shouldBe Some("")
    backend.specs.head.extraSetupSql shouldBe ""

  "PoolSupervisor.scale" should "add nodes when target > current" in:
    val sup = freshSupervisor()
    sup.createPool(key, RoleDistribution(0, 1, 0)).unsafeRunSync()
    sup.scale(key, targetSize = 3, RoleDistribution(0, 2, 1), force = false).unsafeRunSync()
    sup.get(key).get.nodes.size shouldBe 3

  it should "add the role the caller asked for, not a positional slice" in:
    // Regression: scaling a Dual-only pool up to {readonly:1, dual:1} used to
    // spawn a second Dual, because `asRoleList.drop(size)` skipped past the new
    // ReadOnly entry ([... ReadOnly, Dual]) and landed on the trailing Dual.
    val sup = freshSupervisor()
    sup.createPool(key, RoleDistribution(0, 0, 1)).unsafeRunSync()
    sup.scale(key, targetSize = 2, RoleDistribution(0, 1, 1), force = false).unsafeRunSync()
    val roles = sup.get(key).get.nodes.map(_.role)
    roles.count(_ == Role.ReadOnly) shouldBe 1
    roles.count(_ == Role.Dual) shouldBe 1

  it should "swap a node's role in place when the size is unchanged" in:
    // {readonly:1, dual:1} -> {writeonly:1, dual:1}: same size, but the ReadOnly
    // must be replaced by a WriteOnly rather than left untouched.
    val sup = freshSupervisor()
    sup.createPool(key, RoleDistribution(0, 1, 1)).unsafeRunSync()
    sup.scale(key, targetSize = 2, RoleDistribution(1, 0, 1), force = true).unsafeRunSync()
    val roles = sup.get(key).get.nodes.map(_.role)
    roles.count(_ == Role.WriteOnly) shouldBe 1
    roles.count(_ == Role.ReadOnly) shouldBe 0
    roles.count(_ == Role.Dual) shouldBe 1

  it should "remove nodes when target < current (graceful by default)" in:
    val sup = freshSupervisor()
    sup.createPool(key, RoleDistribution(0, 3, 0)).unsafeRunSync()
    sup.scale(key, 1, RoleDistribution(0, 1, 0), force = false).unsafeRunSync()
    sup.get(key).get.nodes.size shouldBe 1

  it should "stop the nodes started earlier in the same call when a later start fails" in:
    val (sup, b, st) = freshSupervisorWithStore()
    sup.createPool(key, RoleDistribution(0, 0, 1)).unsafeRunSync()
    val n1 = "quack--acme--acme-default--sales--1"
    val n2 = "quack--acme--acme-default--sales--2"
    val n3 = "quack--acme--acme-default--sales--3"
    b.failStarts += n3
    val err = intercept[RuntimeException] {
      sup.scale(key, 3, RoleDistribution(0, 0, 3), force = true).unsafeRunSync()
    }
    err.getMessage should include(n3)
    // -2 started, then -3 failed: -2 must be torn down, -1 left alone.
    b.stopped.toSet shouldBe Set(n2)
    b.isAlive(n2) shouldBe false
    b.isAlive(n1) shouldBe true
    sup.get(key).get.nodes.map(_.nodeId) shouldBe List(n1)
    sup.get(key).get.distribution shouldBe RoleDistribution(0, 0, 1)
    val pid = st.snapshot().pools.head.id
    st.listNodes(pid).map(_.nodeId) shouldBe List(n1)

  it should "stop the nodes started earlier in the same call when the call is cancelled mid-start" in:
    val (sup, b, st) = freshSupervisorWithStore()
    sup.createPool(key, RoleDistribution(0, 0, 1)).unsafeRunSync()
    val n1 = "quack--acme--acme-default--sales--1"
    val n2 = "quack--acme--acme-default--sales--2"
    val n3 = "quack--acme--acme-default--sales--3"
    b.hangStarts += n3
    def awaitHang: IO[Unit] =
      IO(b.hangEntered.contains(n3))
        .flatMap(if _ then IO.unit else IO.sleep(10.millis) *> awaitHang)
    // -2 starts, -3 hangs forever, then the scale fiber is cancelled (request timeout, shutdown).
    val outcome = (for
      fib <- sup.scale(key, 3, RoleDistribution(0, 0, 3), force = true).start
      _   <- awaitHang.timeout(10.seconds)
      _   <- fib.cancel
      o   <- fib.join
    yield o).unsafeRunSync()
    outcome.isCanceled shouldBe true
    b.stopped.toSet shouldBe Set(n2)
    b.isAlive(n2) shouldBe false
    b.isAlive(n1) shouldBe true
    sup.get(key).get.nodes.map(_.nodeId) shouldBe List(n1)
    sup.get(key).get.distribution shouldBe RoleDistribution(0, 0, 1)
    val pid = st.snapshot().pools.head.id
    st.listNodes(pid).map(_.nodeId) shouldBe List(n1)

  "PoolSupervisor.setMaxConcurrent" should "mutate one node's cap" in:
    val sup = freshSupervisor()
    sup.createPool(key, RoleDistribution(0, 0, 2), maxConcurrentPerNode = 2).unsafeRunSync()
    val firstId = sup.get(key).get.nodes.head.nodeId
    val updated = sup.setMaxConcurrent(key, firstId, 7).unsafeRunSync()
    updated.map(_.maxConcurrent) shouldBe Right(7)
    sup.get(key).get.nodes.head.maxConcurrent shouldBe 7

  it should "answer NotFound for unknown node" in:
    val sup = freshSupervisor()
    sup.createPool(key, RoleDistribution(0, 0, 1)).unsafeRunSync()
    sup.setMaxConcurrent(key, "nope", 5).unsafeRunSync() shouldBe
      Left(SupervisorError.NotFound(s"node nope not found in $key"))

  "PoolSupervisor.stopPool" should "stop all nodes but keep the pool (scaled to 0)" in:
    val sup = freshSupervisor()
    sup.createPool(key, RoleDistribution(0, 1, 1)).unsafeRunSync()
    sup.stopPool(key, force = true).unsafeRunSync()
    // Pool survives; it is just scaled down to zero nodes.
    sup.get(key).map(_.nodes) shouldBe Some(Nil)
    sup.get(key).map(_.distribution) shouldBe Some(RoleDistribution(0, 0, 0))

  "PoolSupervisor.deletePool" should "stop all nodes and forget the pool" in:
    val sup = freshSupervisor()
    sup.createPool(key, RoleDistribution(0, 1, 1)).unsafeRunSync()
    sup.deletePool(key, force = true).unsafeRunSync()
    sup.get(key) shouldBe None

  // ---------- best-effort teardown ----------

  "best-effort teardown" should "delete the row even when backend.stop fails on scale-down" in:
    val (sup, b, st) = freshSupervisorWithStore()
    sup.createPool(key, RoleDistribution(0, 0, 2)).unsafeRunSync()
    val victim = sup.get(key).get.nodes.last.nodeId
    b.failStops += victim
    val after = sup.scale(key, 1, RoleDistribution(0, 0, 1), force = true).unsafeRunSync()
    after.size shouldBe 1
    val pid = st.snapshot().pools.head.id
    st.listNodes(pid).map(_.nodeId) should not contain victim

  it should "delete the pool even when backend.stop fails" in:
    val (sup, b, st) = freshSupervisorWithStore()
    sup.createPool(key, RoleDistribution(0, 0, 1)).unsafeRunSync()
    b.failStops += sup.get(key).get.nodes.head.nodeId
    noException should be thrownBy sup.deletePool(key, force = true).unsafeRunSync()
    sup.list() shouldBe Nil
    st.snapshot().pools shouldBe Nil
    st.snapshot().nodes shouldBe Nil

  it should "sweep stray node rows the in-memory state never saw on deletePool" in:
    val (sup, _, st) = freshSupervisorWithStore()
    sup.createPool(key, RoleDistribution(0, 0, 1)).unsafeRunSync()
    val pid = st.snapshot().pools.head.id
    // Crash-orphan: row exists, no pod, in-memory PoolState never saw it.
    st.upsertNode(
      RunningNode(
        "quack-acme-acme-default-sales-9",
        key,
        Role.Dual,
        "127.0.0.1",
        21999,
        "tok",
        None,
        None,
        Instant.EPOCH,
        maxConcurrent = 4
      ),
      pid
    )
    noException should be thrownBy sup.deletePool(key, force = true).unsafeRunSync()
    st.snapshot().pools shouldBe Nil
    st.snapshot().nodes shouldBe Nil

  // ---------- restartNode ----------

  "PoolSupervisor.restartNode" should "stop and respawn the node with the same id and clear quarantine" in {
    val store   = new InMemoryControlPlaneStore()
    val tracker = new NodeLoadTracker
    val backend = new CapturingBackend
    val sup     = new PoolSupervisor(backend, tracker, store)
    sup.createTenant(Tenant("acme")).unsafeRunSync()
    sup
      .createTenantDb(
        "acme",
        "default",
        TenantDbKind.InMemory,
        Map.empty,
        dataPath = "",
        writerTrusted = true
      )
      .unsafeRunSync()
    sup.createPool(key, RoleDistribution(0, 0, 1)).unsafeRunSync()
    val nodeId = sup.get(key).get.nodes.head.nodeId
    store.setNodeQuarantined(nodeId, true)
    tracker.setQuarantined(nodeId, true)
    sup.restartNode(key, nodeId).unsafeRunSync() shouldBe Right(())
    backend.stopped should contain(nodeId)
    sup.get(key).get.nodes.map(_.nodeId) should contain(nodeId)
    tracker.snapshot(nodeId).quarantined shouldBe false
    store.listQuarantinedNodeIds() should not contain nodeId
  }

  it should "return Left for an unknown node" in {
    val sup = freshSupervisor()
    sup.createPool(key, RoleDistribution(0, 0, 1)).unsafeRunSync()
    sup.restartNode(key, "no-such-node").unsafeRunSync().isLeft shouldBe true
  }

  // ---------- reconcileLoop ----------

  "PoolSupervisor.reconcileLoop" should "run reconcile repeatedly, respawning a node that stays dead" in {
    // CapturingBackend nodes carry pid=Some(1) with an unreachable socket and
    // startedAt=EPOCH, so every pass finds the node dead: pid 1 did not start at
    // EPOCH (NodeProcess identity check), and EPOCH is far outside the startup
    // window. Each tick respawns, appending one NodeSpec; watching specs grow past
    // the initial spawn proves the loop fired reconcile more than once.
    val (sup, b) = freshSupervisorWithBackend()
    sup.createTenant(Tenant("acme")).unsafeRunSync()
    sup
      .createTenantDb(
        "acme",
        "default",
        TenantDbKind.InMemory,
        Map.empty,
        dataPath = "",
        writerTrusted = true
      )
      .unsafeRunSync()
    sup.createPool(key, RoleDistribution(0, 0, 1)).unsafeRunSync()
    val before = b.specs.size // 1: the initial createPool spawn

    val fiber      = sup.reconcileLoop(20.millis).start.unsafeRunSync()
    val deadlineMs = System.currentTimeMillis() + 3000
    while (b.specs.size < before + 2 && System.currentTimeMillis() < deadlineMs) Thread.sleep(10)
    fiber.cancel.unsafeRunSync()

    b.specs.size should be >= before + 2
  }

  it should "start reconciling once its gate opens, as a follower promoted to leader" in {
    val (sup, b) = freshSupervisorWithBackend()
    sup.createTenant(Tenant("acme")).unsafeRunSync()
    sup
      .createTenantDb(
        "acme",
        "default",
        TenantDbKind.InMemory,
        Map.empty,
        dataPath = "",
        writerTrusted = true
      )
      .unsafeRunSync()
    sup.createPool(key, RoleDistribution(0, 0, 1)).unsafeRunSync()
    val before = b.specs.size
    val gate   = new ObservedGate(open = false)

    sup
      .reconcileLoop(5.millis, gate.read)
      .background
      .use(_ =>
        IO.blocking {
          gate.awaitReads(open = false, 3)
          b.specs.size shouldBe before
          gate.set(open = true)
          // the gate is read again only after the first open pass has finished
          gate.awaitReads(open = true, 2)
          b.specs.size should be > before
        }
      )
      .unsafeRunSync()
  }

  it should "stop reconciling once its gate closes, as a leader that lost the lock" in {
    val (sup, b) = freshSupervisorWithBackend()
    sup.createTenant(Tenant("acme")).unsafeRunSync()
    sup
      .createTenantDb(
        "acme",
        "default",
        TenantDbKind.InMemory,
        Map.empty,
        dataPath = "",
        writerTrusted = true
      )
      .unsafeRunSync()
    sup.createPool(key, RoleDistribution(0, 0, 1)).unsafeRunSync()
    val before = b.specs.size
    val gate   = new ObservedGate(open = true)

    sup
      .reconcileLoop(5.millis, gate.read)
      .background
      .use(_ =>
        IO.blocking {
          gate.awaitReads(open = true, 2)
          b.specs.size should be > before
          gate.set(open = false)
          // every pass that read the gate open has finished once it is read closed
          gate.awaitReads(open = false, 1)
          val afterLastOpenPass = b.specs.size
          gate.awaitReads(open = false, 4)
          b.specs.size shouldBe afterLastOpenPass
        }
      )
      .unsafeRunSync()
  }

  it should "heal a pool while the leader's discovery fails on every tick" in {
    val (sup, b) = freshSupervisorWithBackend()
    sup.createTenant(Tenant("acme")).unsafeRunSync()
    sup
      .createTenantDb(
        "acme",
        "default",
        TenantDbKind.InMemory,
        Map.empty,
        dataPath = "",
        writerTrusted = true
      )
      .unsafeRunSync()
    sup.createPool(key, RoleDistribution(0, 0, 1)).unsafeRunSync()
    val before = b.specs.size
    val runner = ai.starlake.quack.boot.LeaderDutiesRunner
      .highlyAvailable(() => Some(1L), new ai.starlake.quack.boot.LeaderWake)
    val duties = ai.starlake.quack.boot.LeaderDuties.inOrder(
      bootstrap = IO.unit,
      restoreMark = IO.pure(0L),
      restore = _ => IO.pure(true),
      provision = IO.unit,
      planDuckLakeInit = IO.unit,
      initDuckLake = _ => IO.unit,
      discover = IO.raiseError(new RuntimeException("pod list timed out")),
      reconcile = IO.unit,
      seedRevoked = IO.unit
    )
    val gate                      = new ObservedGate(open = false)
    val leaderGate: () => Boolean = () =>
      gate.set(open = runner.reconcileMayRun)
      gate.read()

    runner
      .refreshLoop(duties = duties, refresh = IO.unit, period = 5.millis)
      .background
      .flatMap(_ => sup.reconcileLoop(5.millis, leaderGate).background)
      .use(_ =>
        IO.blocking {
          // a pass that read the gate open has finished once the gate is read open again
          gate.awaitReads(open = true, 2)
          b.specs.size should be > before
        }
      )
      .unsafeRunSync()
  }

  /** A reconcile gate that counts how often the loop read it open and closed. The loop reads it
    * once per tick, so the counts tell which passes have run.
    */
  private final class ObservedGate(open: Boolean):
    private val state       = new java.util.concurrent.atomic.AtomicBoolean(open)
    private val openReads   = new java.util.concurrent.atomic.AtomicInteger
    private val closedReads = new java.util.concurrent.atomic.AtomicInteger

    def set(open: Boolean): Unit = state.set(open)

    val read: () => Boolean = () =>
      val value = state.get()
      (if value then openReads else closedReads).incrementAndGet()
      value

    def awaitReads(open: Boolean, n: Int): Unit =
      val reads      = if open then openReads else closedReads
      val deadlineNs = System.nanoTime() + 10_000_000_000L
      while reads.get() < n && System.nanoTime() < deadlineNs do Thread.sleep(2)
      withClue(s"gate read ${if open then "open" else "closed"} within 10 s: ")(
        reads.get() should be >= n
      )

  "PoolSupervisor.reconcile" should "skip pools of a dataPath-blocked tenant-db" in {
    // Regression for the DuckLake dataPath guard: once ensureDuckLakeInitialized blocks a
    // tenant-db (DataPathMismatchException at boot), reconcile() must not keep retrying that
    // tenant-db's pools -- every attempt would otherwise reproduce the same per-node DuckDB
    // DATA_PATH error the guard exists to eliminate. CapturingBackend nodes are never reachable
    // (see the reconcileLoop test above), so without the block reconcile() would respawn on the
    // very first pass. blockDataPathForTest is the package-private seam this spec uses instead of
    // spinning up a real mismatched DuckLake catalog.
    val (sup, b) = freshSupervisorWithBackend()
    sup.createTenant(Tenant("acme")).unsafeRunSync()
    val td = sup
      .createTenantDb(
        "acme",
        "default",
        TenantDbKind.InMemory,
        Map.empty,
        dataPath = "",
        writerTrusted = true
      )
      .unsafeRunSync()
      .toOption
      .get
    sup.createPool(key, RoleDistribution(0, 0, 1)).unsafeRunSync()
    val before = b.specs.size // 1: the initial createPool spawn

    sup.blockDataPathForTest(td.id, "dataPath mismatch (test)")
    sup.reconcile().unsafeRunSync()

    b.specs.size shouldBe before // no respawn attempted for the blocked tenant-db's pool
  }

  // ---------- reconcile: k8s registry drift (pid-less nodes) ----------

  "reconcile on k8s" should "respawn a node whose pod is gone (within target)" in:
    val (sup, b, _) = freshSupervisorWithStore()
    b.spawnPid = None // k8s backend never has a pid
    sup.createPool(key, RoleDistribution(0, 0, 2)).unsafeRunSync()
    val ids = sup.get(key).get.nodes.map(_.nodeId)
    b.liveIds = Some(Set(ids.head)) // second pod vanished with its EC2 node
    val spawnsBefore = b.specs.size
    sup.reconcile().unsafeRunSync()
    b.specs.size shouldBe spawnsBefore + 1
    b.specs.last.nodeId shouldBe ids.last
    sup.get(key).get.nodes.size shouldBe 2

  // A pool whose respawn fails (on Kubernetes, a Service write the Role refused) must not stop
  // reconcile: the other pools still heal, the pass does not raise (at boot a raised reconcile
  // stopped the manager, which then crash-looped), and the failure reads at ERROR once, then at
  // INFO while it repeats.
  it should "reconcile every other pool when one pool's respawn fails, and not raise" in:
    val (sup, b, _) = freshSupervisorWithStore()
    b.spawnPid = None
    val other = PoolKey("acme", "acme_default", "other")
    sup.createPool(key, RoleDistribution(0, 0, 1)).unsafeRunSync()
    sup.createPool(other, RoleDistribution(0, 0, 1)).unsafeRunSync()
    val failing = sup.get(key).get.nodes.head.nodeId
    val healing = sup.get(other).get.nodes.head.nodeId
    b.liveIds = Some(Set.empty) // both pods deleted
    b.failStarts += failing
    val spawnsBefore = b.specs.size
    val name         = classOf[PoolSupervisor].getName
    val (_, first)   =
      ai.starlake.quack.ondemand.runtime.testkit.LogCapture.logged(name)(
        sup.reconcile().unsafeRunSync()
      )
    b.specs.drop(spawnsBefore).map(_.nodeId) shouldBe List(healing)
    def failures(events: List[ch.qos.logback.classic.spi.ILoggingEvent]) =
      events.filter(_.getFormattedMessage.contains("could not be reconciled")).map(_.getLevel)
    failures(first) shouldBe List(ch.qos.logback.classic.Level.ERROR)
    val (_, second) =
      ai.starlake.quack.ondemand.runtime.testkit.LogCapture.logged(name)(
        sup.reconcile().unsafeRunSync()
      )
    failures(second) shouldBe List(ch.qos.logback.classic.Level.INFO)
    b.failStarts -= failing
    sup.reconcile().unsafeRunSync()
    b.specs.last.nodeId shouldBe failing
    b.failStarts += failing
    b.liveIds = Some(Set(healing))
    val (_, again) =
      ai.starlake.quack.ondemand.runtime.testkit.LogCapture.logged(name)(
        sup.reconcile().unsafeRunSync()
      )
    failures(again) shouldBe List(ch.qos.logback.classic.Level.ERROR)

  it should "prune rows beyond the target distribution" in:
    val (sup, b, st) = freshSupervisorWithStore()
    b.spawnPid = None
    sup.createPool(key, RoleDistribution(0, 0, 1)).unsafeRunSync()
    val liveId = sup.get(key).get.nodes.head.nodeId
    val pid    = st.snapshot().pools.head.id
    // Orphan row from a failed scale-down: no pod behind it.
    st.upsertNode(
      RunningNode(
        "quack-acme-acme-default-sales-9",
        key,
        Role.Dual,
        "127.0.0.1",
        21999,
        "tok",
        None,
        None,
        Instant.EPOCH,
        maxConcurrent = 4
      ),
      pid
    )
    b.liveIds = Some(Set(liveId))
    sup.reconcile().unsafeRunSync()
    sup.get(key).get.nodes.map(_.nodeId) shouldBe List(liveId)
    st.listNodes(pid).map(_.nodeId) shouldBe List(liveId)

  it should "leave k8s nodes alone when liveNodeIds is None (apiserver blip)" in:
    val (sup, b, _) = freshSupervisorWithStore()
    b.spawnPid = None
    b.liveIds = None
    sup.createPool(key, RoleDistribution(0, 0, 2)).unsafeRunSync()
    val spawnsBefore = b.specs.size
    sup.reconcile().unsafeRunSync()
    b.specs.size shouldBe spawnsBefore
    sup.get(key).get.nodes.size shouldBe 2

  it should "not prune rows over target when liveNodeIds is None" in:
    // The prune gate: without an authoritative membership answer reconcile heals NOTHING, even
    // when the row count exceeds the target. Pruning on a pid+socket probe alone would let an
    // apiserver blip (or a node still binding its port) delete rows that back live pods.
    val (sup, b, st) = freshSupervisorWithStore()
    b.spawnPid = None
    b.liveIds = None
    sup.createPool(key, RoleDistribution(0, 0, 2)).unsafeRunSync()
    val pid = st.snapshot().pools.head.id
    st.upsertNode(
      RunningNode(
        "quack-acme-acme-default-sales-9",
        key,
        Role.Dual,
        "127.0.0.1",
        21999,
        "tok",
        None,
        None,
        Instant.EPOCH,
        maxConcurrent = 4
      ),
      pid
    )
    val spawnsBefore = b.specs.size
    sup.reconcile().unsafeRunSync()
    b.specs.size shouldBe spawnsBefore
    st.listNodes(pid).size shouldBe 3

  it should "keep a live node that is over target (scale owns removing live nodes)" in:
    // HA staleness guard: this replica's cached distribution can lag a scale-up another replica
    // just committed, so a LIVE pod beyond target must never be deleted by reconcile. It is warned
    // about and retained; only scale() removes live nodes.
    val (sup, b, st) = freshSupervisorWithStore()
    b.spawnPid = None
    sup.createPool(key, RoleDistribution(0, 0, 1)).unsafeRunSync()
    val liveId = sup.get(key).get.nodes.head.nodeId
    val stray  = "quack-acme-acme-default-sales-9"
    val pid    = st.snapshot().pools.head.id
    st.upsertNode(
      RunningNode(
        stray,
        key,
        Role.Dual,
        "127.0.0.1",
        21999,
        "tok",
        None,
        None,
        Instant.EPOCH,
        maxConcurrent = 4
      ),
      pid
    )
    b.liveIds = Some(Set(liveId, stray)) // the stray row has a live pod behind it
    sup.reconcile().unsafeRunSync()
    st.listNodes(pid).map(_.nodeId).sorted shouldBe List(liveId, stray).sorted
    b.stopped should not contain stray

  "reconcile heal" should "read the target from the persisted pool row, not a stale in-memory distribution" in:
    // Regression: reconcilePoolUnlocked's in-lock refresh re-read node rows from the store but
    // took `distribution` from the in-memory `pools` cache. A peer replica's fresh scale-up (or
    // any write this replica's cache hasn't caught up to via LISTEN/NOTIFY) leaves this replica
    // computing a too-small target, so the heal below prunes a dead row the true target would
    // have respawned instead -- self-heal never fires, the pool stays under target.
    val (sup, b, st) = freshSupervisorWithStore()
    b.spawnPid = None // k8s-style: liveNodeIds is the only membership signal
    sup.createPool(key, RoleDistribution(0, 0, 1)).unsafeRunSync() // in-memory distribution total=1
    val firstNodeId = sup.get(key).get.nodes.head.nodeId
    val pid         = st.snapshot().pools.head.id

    // Simulate the stale-low in-memory cache: the persisted row now carries total=2 (as a peer's
    // scale-up would leave it), but `pools` in this process still has the createPool-time total=1.
    val persistedRow = st.snapshot().pools.head
    st.upsertPool(persistedRow.copy(size = 2, distribution = RoleDistribution(0, 0, 2)))

    // A second node row exists (matching the scaled-up target) but its pod is dead.
    val secondNodeId = PoolSupervisor.nodeId(key, 2)
    st.upsertNode(
      RunningNode(
        secondNodeId,
        key,
        Role.Dual,
        "127.0.0.1",
        21998,
        "tok",
        None,
        None,
        Instant.EPOCH,
        maxConcurrent = 4
      ),
      pid
    )
    b.liveIds = Some(Set(firstNodeId)) // second node is dead

    val specsBefore = b.specs.size
    sup.reconcile().unsafeRunSync()

    // GREEN (fixed): target=2 read from the persisted row, so the dead second row is within
    // target and gets RESPAWNED, not pruned.
    b.specs.size shouldBe specsBefore + 1
    st.listNodes(pid).size shouldBe 2
    sup.get(key).get.nodes.size shouldBe 2

  it should "respawn a node of a long-named pool under its id, placed by the index it ends in" in:
    val (sup, b, _) = freshSupervisorWithStore()
    b.spawnPid = None // k8s-style: liveNodeIds is the only membership signal
    val long                 = PoolKey("acme", "acme_default", "p" * 63)
    def cohort(zone: String) =
      PoolCohort(NodePlacement(Map("zone" -> zone), Nil), RoleDistribution(0, 0, 1))
    sup
      .createPool(long, RoleDistribution(0, 0, 2), cohorts = List(cohort("a"), cohort("b")))
      .unsafeRunSync()
    val ids = sup.get(long).get.nodes.map(_.nodeId)
    ids shouldBe List(PoolSupervisor.nodeId(long, 1), PoolSupervisor.nodeId(long, 2))
    b.liveIds = Some(Set(ids.head)) // the second node is dead

    val specsBefore = b.specs.size
    sup.reconcile().unsafeRunSync()

    val respawned = b.specs.drop(specsBefore).toList
    respawned.map(_.nodeId) shouldBe List(ids(1))
    respawned.map(_.placement.nodeSelector) shouldBe List(Map("zone" -> "b"))

  it should "keep the longer id an earlier release stored, adopted or respawned, and number on" in:
    val (sup, b, st) = freshSupervisorWithStore()
    b.spawnPid = None // k8s-style: liveNodeIds is the only membership signal
    val long = PoolKey("acme", "acme_default", "p" * 63)
    sup.createPool(long, RoleDistribution(0, 0, 1)).unsafeRunSync()
    val pid = st.snapshot().pools.head.id
    // The row an earlier release wrote, on a runtime where such an id ran: nothing here renames it.
    val earlier = oldForm(long, 1)
    earlier.length should be > 63
    st.deleteNode(sup.get(long).get.nodes.head.nodeId)
    st.upsertNode(
      RunningNode(
        earlier,
        long,
        Role.Dual,
        "127.0.0.1",
        21998,
        "tok",
        None,
        None,
        Instant.EPOCH,
        maxConcurrent = 4
      ),
      pid
    )

    // A restart reads that row, and the pod is live.
    sup.restore()
    b.liveIds = Some(Set(earlier))
    val specsBefore = b.specs.size
    sup.reconcile().unsafeRunSync()
    b.specs.size shouldBe specsBefore // adopted as it is, not started again
    sup.get(long).get.nodes.map(_.nodeId) shouldBe List(earlier)
    st.listNodes(pid).map(_.nodeId) shouldBe List(earlier)

    b.liveIds = Some(Set.empty)
    sup.reconcile().unsafeRunSync()
    b.specs.drop(specsBefore).map(_.nodeId).toList shouldBe List(earlier)
    st.listNodes(pid).map(_.nodeId) shouldBe List(earlier)

    // A fresh slot is numbered above it, under today's rule.
    b.liveIds = Some(Set(earlier))
    sup.scale(long, 2, RoleDistribution(0, 0, 2), force = false).unsafeRunSync()
    sup.get(long).get.nodes.map(_.nodeId) shouldBe List(earlier, PoolSupervisor.nodeId(long, 2))

  it should "run a pool on both forms of id: a stored one stays, a new slot takes the new form" in:
    val (sup, b, st) = freshSupervisorWithStore()
    b.spawnPid = None // k8s-style: liveNodeIds is the only membership signal
    def cohort(zone: String) =
      PoolCohort(NodePlacement(Map("zone" -> zone), Nil), RoleDistribution(0, 0, 1))
    sup
      .createPool(key, RoleDistribution(0, 0, 2), cohorts = List(cohort("a"), cohort("b")))
      .unsafeRunSync()
    val pid = st.snapshot().pools.head.id
    // The rows an earlier release wrote: nothing here renames them.
    val old1 = oldForm(key, 1)
    val old2 = oldForm(key, 2)
    old1 shouldBe "quack-acme-acme-default-sales-1"
    st.deleteNodesForPool(pid)
    List(old1, old2).zipWithIndex.foreach { (id, i) =>
      st.upsertNode(
        RunningNode(
          id,
          key,
          Role.Dual,
          "127.0.0.1",
          21990 + i,
          "tok",
          None,
          None,
          Instant.EPOCH,
          maxConcurrent = 4
        ),
        pid
      )
    }

    // A restart adopts them as they are.
    sup.restore()
    b.liveIds = Some(Set(old1, old2))
    val adoptedFrom = b.specs.size
    sup.reconcile().unsafeRunSync()
    b.specs.size shouldBe adoptedFrom
    sup.get(key).get.nodes.map(_.nodeId) shouldBe List(old1, old2)

    // The second dies: it comes back under its own id, placed by the index it ends in.
    b.liveIds = Some(Set(old1))
    sup.reconcile().unsafeRunSync()
    val respawned = b.specs.drop(adoptedFrom).toList
    respawned.map(_.nodeId) shouldBe List(old2)
    respawned.map(_.placement.nodeSelector) shouldBe List(Map("zone" -> "b"))

    // A new slot is numbered above both, in the new form.
    b.liveIds = Some(Set(old1, old2))
    sup.scale(key, 3, RoleDistribution(0, 0, 3), force = false).unsafeRunSync()
    val third = "quack--acme--acme-default--sales--3"
    sup.get(key).get.nodes.map(_.nodeId) shouldBe List(old1, old2, third)
    st.listNodes(pid).map(_.nodeId).toSet shouldBe Set(old1, old2, third)

    // A slot a peer's scale-up leaves missing is filled above the highest index of either form.
    val row = st.snapshot().pools.head
    st.upsertPool(row.copy(size = 4, distribution = RoleDistribution(0, 0, 4)))
    b.liveIds = Some(Set(old1, old2, third))
    sup.reconcile().unsafeRunSync()
    b.specs.last.nodeId shouldBe "quack--acme--acme-default--sales--4"

  it should "move no stored id for names a new create could not make: only a fresh slot is hashed" in:
    val (sup, b, st) = freshSupervisorWithStore()
    b.spawnPid = None
    val odd = PoolKey("acme", "acme_default", "1a")
    st.upsertPool(
      ai.starlake.quack.model.Pool(
        id = "p-1a",
        tenantId = "acme",
        tenantDbId = sup.findTenantDb("acme", "acme_default").get.id,
        name = "1a",
        size = 1,
        distribution = RoleDistribution(0, 0, 1)
      )
    )
    val stored = oldForm(odd, 1)
    st.upsertNode(
      RunningNode(
        stored,
        odd,
        Role.Dual,
        "127.0.0.1",
        21990,
        "tok",
        None,
        None,
        Instant.EPOCH,
        maxConcurrent = 4
      ),
      "p-1a"
    )
    sup.restore()
    b.liveIds = Some(Set(stored))
    sup.reconcile().unsafeRunSync()
    b.specs shouldBe empty
    sup.get(odd).get.nodes.map(_.nodeId) shouldBe List(stored)
    // It dies: it comes back under its own id.
    b.liveIds = Some(Set.empty)
    sup.reconcile().unsafeRunSync()
    b.specs.map(_.nodeId).toList shouldBe List(stored)
    // A new slot is numbered above it, hashed.
    b.liveIds = Some(Set(stored))
    sup.scale(odd, 2, RoleDistribution(0, 0, 2), force = false).unsafeRunSync()
    val fresh = PoolSupervisor.nodeId(odd, 2)
    fresh should fullyMatch regex "quack--acme--acme-default--1a-[0-9a-f]{16}-2"
    sup.get(odd).get.nodes.map(_.nodeId) shouldBe List(stored, fresh)

  it should "part two pools that shared an id: a row keeps it, a pool with none starts in the new form" in:
    val (sup, b, st) = freshSupervisorWithStore()
    b.spawnPid = None
    val otherDb = sup
      .createTenantDb(
        "acme",
        "default_eu",
        TenantDbKind.InMemory,
        Map.empty,
        dataPath = "",
        writerTrusted = true
      )
      .unsafeRunSync()
      .toOption
      .get
    val holder = PoolKey("acme", "acme_default", "eu_west")
    val other  = PoolKey("acme", "acme_default_eu", "west")
    val shared = oldForm(holder, 1)
    oldForm(other, 1) shouldBe shared
    // As the last release left them: the primary key on node_id keeps one row per id, with whichever
    // pool wrote last.
    val dbOf = Map(holder -> sup.findTenantDb("acme", "acme_default").get.id, other -> otherDb.id)
    dbOf.foreach { (k, db) =>
      st.upsertPool(
        ai.starlake.quack.model.Pool(
          id = s"p-${k.pool}",
          tenantId = "acme",
          tenantDbId = db,
          name = k.pool,
          size = 1,
          distribution = RoleDistribution(0, 0, 1)
        )
      )
    }
    st.upsertNode(
      RunningNode(
        shared,
        holder,
        Role.Dual,
        "127.0.0.1",
        21990,
        "tok",
        None,
        None,
        Instant.EPOCH,
        maxConcurrent = 4
      ),
      "p-eu_west"
    )

    // The upgraded manager boots.
    sup.restore()
    b.liveIds = Some(Set(shared))
    sup.reconcile().unsafeRunSync()
    val fresh = "quack--acme--acme-default-eu--west--1"
    b.specs.map(_.nodeId).toList shouldBe List(fresh)
    sup.get(holder).get.nodes.map(_.nodeId) shouldBe List(shared)
    sup.get(other).get.nodes.map(_.nodeId) shouldBe List(fresh)
    st.listNodes("p-eu_west").map(_.nodeId) shouldBe List(shared)
    st.listNodes("p-west").map(_.nodeId) shouldBe List(fresh)

    // And neither restarts the other any more.
    b.liveIds = Some(Set(shared, fresh))
    val started = b.specs.size
    sup.reconcile().unsafeRunSync()
    sup.reconcile().unsafeRunSync()
    b.specs.size shouldBe started
    b.stopped shouldBe empty

  it should "leave two pools of one database differing by `_` and `-` alike: only a new name parts them" in:
    val dashed     = PoolKey("acme", "acme_default", "eu-west")
    val underscore = PoolKey("acme", "acme_default", "eu_west")
    PoolSupervisor.nodeId(dashed, 1) shouldBe PoolSupervisor.nodeId(underscore, 1)
    PoolSupervisor.nodeId(dashed, 1) shouldBe "quack--acme--acme-default--eu-west--1"

  "PoolSupervisor.createPool" should "refuse a name the rule refuses, whoever asks, writing nothing" in:
    val (sup, b, st) = freshSupervisorWithStore()
    List("__br_x", "__merge", "_x", "x_", "a__b", "a--b", "a_-b", "my pool", "1a", "a/b", "p" * 64)
      .foreach { name =>
        val refused = intercept[PoolSupervisor.InvalidPoolName] {
          sup
            .createPool(PoolKey("acme", "acme_default", name), RoleDistribution(0, 0, 1))
            .unsafeRunSync()
        }
        withClue(name)(refused.getMessage should include(s"'$name'"))
      }
    st.snapshot().pools shouldBe Nil
    b.specs shouldBe empty

  it should "take a name the manager makes itself, only by the path that says so" in:
    val (sup, b, st) = freshSupervisorWithStore()
    val branchPool   = PoolKey("acme", "acme_default", "__br_ab12cd34")
    sup.createPool(branchPool, RoleDistribution(0, 0, 1), internalName = true).unsafeRunSync()
    st.snapshot().pools.map(_.name) shouldBe List("__br_ab12cd34")
    b.specs.map(_.nodeId) shouldBe List(PoolSupervisor.nodeId(branchPool, 1))

  it should "accept a hyphen, and refuse a pool that reads the same as another of its database" in:
    val (sup, _, st) = freshSupervisorWithStore()
    sup
      .createTenantDb(
        "acme",
        "other",
        TenantDbKind.InMemory,
        Map.empty,
        dataPath = "",
        writerTrusted = true
      )
      .unsafeRunSync()
    val dist = RoleDistribution(0, 0, 1)
    sup.createPool(PoolKey("acme", "acme_default", "eu-west"), dist).unsafeRunSync()
    val refused = intercept[PoolSupervisor.PoolReadsAlike] {
      sup.createPool(PoolKey("acme", "acme_default", "eu_west"), dist).unsafeRunSync()
    }
    refused.other shouldBe "eu-west"
    refused.getMessage should include("'eu_west'")
    refused.getMessage should include("'eu-west'")
    st.snapshot().pools.map(_.name) shouldBe List("eu-west")
    // In the other order too.
    sup.createPool(PoolKey("acme", "acme_default", "us_east"), dist).unsafeRunSync()
    val other = intercept[PoolSupervisor.PoolReadsAlike] {
      sup.createPool(PoolKey("acme", "acme_default", "us-east"), dist).unsafeRunSync()
    }
    other.other shouldBe "us_east"
    // In another database of the tenant they are different pools, with different ids.
    sup.createPool(PoolKey("acme", "acme_other", "eu_west"), dist).unsafeRunSync()
    sup.get(PoolKey("acme", "acme_other", "eu_west")).get.nodes.map(_.nodeId) shouldBe
      List("quack--acme--acme-other--eu-west--1")
    // What the store holds counts, whichever replica or release wrote it.
    st.upsertPool(
      ai.starlake.quack.model.Pool(
        id = "p-peer",
        tenantId = "acme",
        tenantDbId = sup.findTenantDb("acme", "acme_other").get.id,
        name = "from_a_peer",
        size = 0,
        distribution = RoleDistribution(0, 0, 0)
      )
    )
    intercept[PoolSupervisor.PoolReadsAlike] {
      sup.createPool(PoolKey("acme", "acme_other", "from-a-peer"), dist).unsafeRunSync()
    }.other shouldBe "from_a_peer"

  it should "queue two replicas creating such a pair on the converted name, and refuse the second" in:
    // Both replicas read the store, not each other's memory, and the lock is the only thing between
    // the first one's check and its write.
    val atFirstWrite = new java.util.concurrent.CountDownLatch(1)
    val letItWrite   = new java.util.concurrent.CountDownLatch(1)
    val held         = new java.util.concurrent.atomic.AtomicBoolean(false)
    val st           = new InMemoryControlPlaneStore():
      override def upsertPool(p: ai.starlake.quack.model.Pool): Unit =
        if p.name == "eu-west" && held.compareAndSet(false, true) then
          atFirstWrite.countDown()
          letItWrite.await(20, java.util.concurrent.TimeUnit.SECONDS)
        super.upsertPool(p)
    val locks   = PoolLocker.inProcess()
    def replica = new PoolSupervisor(new CapturingBackend, new NodeLoadTracker, st, locks = locks)
    val first   = replica
    first.createTenant(Tenant("acme")).unsafeRunSync()
    first
      .createTenantDb(
        "acme",
        "default",
        TenantDbKind.InMemory,
        Map.empty,
        dataPath = "",
        writerTrusted = true
      )
      .unsafeRunSync()
    val second = replica
    second.restore()
    val dist = RoleDistribution(0, 0, 1)
    val a    = first.createPool(PoolKey("acme", "acme_default", "eu-west"), dist).unsafeToFuture()
    atFirstWrite.await(20, java.util.concurrent.TimeUnit.SECONDS) shouldBe true
    val b = second
      .createPool(PoolKey("acme", "acme_default", "eu_west"), dist)
      .attempt
      .unsafeToFuture()
    // It must be queued behind the lock, not past its check with nothing yet to see.
    Thread.sleep(700)
    b.isCompleted shouldBe false
    letItWrite.countDown()
    scala.concurrent.Await.result(a, 20.seconds).map(_.nodeId) shouldBe
      List("quack--acme--acme-default--eu-west--1")
    scala.concurrent.Await.result(b, 20.seconds) match
      case Left(refused: PoolSupervisor.PoolReadsAlike) => refused.other shouldBe "eu-west"
      case other => fail(s"the second create should be refused, got $other")
    st.snapshot().pools.map(_.name) shouldBe List("eu-west")

  "PoolSupervisor.createTenant" should "refuse a tenant id the rule refuses, whoever asks" in:
    val (sup, _) = freshSupervisorWithBackend()
    // A new tenant's name holds no underscore at all, so these never reach the node id rule.
    List("a__b", "a_", "a_b").foreach { id =>
      sup.createTenant(Tenant(id)).unsafeRunSync() match
        case Left(err: ai.starlake.quack.ondemand.SupervisorError.InvalidName) =>
          withClue(id)(err.message should include(s"'$id'"))
        case other => fail(s"$id: $other")
    }
    sup.createTenant(Tenant("ab")).unsafeRunSync().isRight shouldBe true

  "PoolSupervisor.createTenantDb" should "refuse a database name the rule refuses, whoever asks" in:
    val (sup, _, _) = freshSupervisorWithStore()
    List("_x", "x_", "a__b", "acme__b", "acme_a__b").foreach { name =>
      sup
        .createTenantDb(
          "acme",
          name,
          TenantDbKind.InMemory,
          Map.empty,
          dataPath = "",
          writerTrusted = true
        )
        .unsafeRunSync() match
        case Left(err: ai.starlake.quack.ondemand.SupervisorError.InvalidName) =>
          withClue(name)(err.message should include("'--'"))
        case other => fail(s"$name: $other")
    }
    sup
      .createTenantDb(
        "acme",
        "a_b",
        TenantDbKind.InMemory,
        Map.empty,
        dataPath = "",
        writerTrusted = true
      )
      .unsafeRunSync()
      .map(_.name) shouldBe Right("acme_a_b")
    // The composed name's own prefix does not count against the suffix.
    sup
      .createTenantDb(
        "acme",
        "acme_c",
        TenantDbKind.InMemory,
        Map.empty,
        dataPath = "",
        writerTrusted = true
      )
      .unsafeRunSync()
      .map(_.name) shouldBe Right("acme_c")

  it should "let a tenant made before the rule go on making databases of legal names" in:
    val st  = new InMemoryControlPlaneStore()
    val sup = new PoolSupervisor(new CapturingBackend, new NodeLoadTracker, st)
    st.createTenantWithBuiltins(
      Tenant("a__b"),
      ai.starlake.quack.ondemand.state.BuiltinRbac.rowsFor("a__b")
    )
    sup.restore()
    sup
      .createTenantDb(
        "a__b",
        "sales",
        TenantDbKind.InMemory,
        Map.empty,
        dataPath = "",
        writerTrusted = true
      )
      .unsafeRunSync()
      .map(_.name) shouldBe Right("a__b_sales")

  "A pool made before the rule" should "go on running, on an id that cannot read like another's" in:
    val (sup, b, st) = freshSupervisorWithStore()
    st.upsertPool(
      ai.starlake.quack.model.Pool(
        id = "p-old",
        tenantId = "acme",
        tenantDbId = sup.findTenantDb("acme", "acme_default").get.id,
        name = "a__b",
        size = 1,
        distribution = RoleDistribution(0, 0, 1)
      )
    )
    sup.restore()
    sup.reconcile().unsafeRunSync()
    val old = PoolKey("acme", "acme_default", "a__b")
    b.specs.map(_.nodeId) shouldBe List(PoolSupervisor.nodeId(old, 1))
    b.specs.head.nodeId should fullyMatch regex ".*-[0-9a-f]{16}-1"
    sup.get(old).get.nodes.size shouldBe 1

  "reconcile heal" should "fall back to the flat distribution in spawnFromDistribution when the cached cohort plan disagrees with the authoritative target" in:
    // Fix 2 makes the empty-pool spawn gate (state.nodes.isEmpty && distribution.total > 0) fire
    // off the authoritative, store-refreshed distribution -- but spawnFromDistribution's PLAN
    // still comes from the poolRows cache's authored cohorts, which restore() only refreshes on
    // a full rehydrate. A store-only distribution bump (peer scale-up, or any write this
    // replica's poolRows cache hasn't caught up to) leaves the gate authoritative while the plan
    // stays stale, so cohortPlan.size (from the old cohorts) would silently disagree with the new
    // target -- including going to 0, per the reviewer's repro. Assert the fallback: a flat,
    // placement-less spawn to the authoritative total instead.
    val (sup, b, st) = freshSupervisorWithStore()
    val td           = st.snapshot().tenantDbs.head
    // Seed a pool row directly in the store with an authored single-node cohort and NO node rows
    // (the "fresh YAML bootstrap" shape spawnFromDistribution exists for), then restore() to
    // rehydrate `pools` + `poolRows` from it in one consistent shot.
    st.upsertPool(
      ai.starlake.quack.model.Pool(
        id = "p-cohort-mismatch",
        tenantId = td.tenantId,
        tenantDbId = td.id,
        name = key.pool,
        size = 1,
        distribution = RoleDistribution(0, 0, 1),
        cohorts = List(
          ai.starlake.quack.model.PoolCohort(
            ai.starlake.quack.model.NodePlacement.empty,
            RoleDistribution(0, 0, 1)
          )
        )
      )
    )
    sup.restore()
    sup.get(key).map(_.nodes) shouldBe Some(Nil) // zero nodes, as authored

    // Now bump ONLY the persisted row's distribution, exactly the way a peer's write (or any
    // update this replica's poolRows cache missed) would -- poolRows keeps the stale 1-node
    // cohort, the store row now targets 3.
    val persisted = st.snapshot().pools.head
    st.upsertPool(persisted.copy(size = 3, distribution = RoleDistribution(0, 0, 3)))

    sup.reconcile().unsafeRunSync()

    // GREEN (fixed): the authoritative target (3) wins over the stale cohort plan (1) instead of
    // silently spawning 1 node's worth (or 0, if the sizes disagreed the other way).
    sup.get(key).get.nodes.size shouldBe 3
    b.specs.size shouldBe 3
    st.listNodes("p-cohort-mismatch").size shouldBe 3

  "PoolSupervisor.scale" should "clear a stale draining flag when a drained node id is respawned" in {
    // Repro for "node stuck in draining after drain + rescale": draining a node
    // (force=false) sets draining=true and deletes its store row but leaves the
    // tracker entry behind. Rescaling up reuses the freed node id, so the fresh
    // node must NOT inherit the old draining=true flag. scale's spawn path has to
    // reset the tracker entry the way createPool/reconcile do.
    val backend = new CapturingBackend
    val tracker = new NodeLoadTracker
    val sup     = new PoolSupervisor(backend, tracker, new InMemoryControlPlaneStore())
    sup.createTenant(Tenant("acme")).unsafeRunSync()
    sup
      .createTenantDb(
        "acme",
        "default",
        TenantDbKind.InMemory,
        Map.empty,
        dataPath = "",
        writerTrusted = true
      )
      .unsafeRunSync()
    val created = sup.createPool(key, RoleDistribution(0, 0, 1)).unsafeRunSync()
    val nodeId  = created.head.nodeId

    sup.stopPool(key, force = false).unsafeRunSync() // drain the node

    val respawned = sup.scale(key, 1, RoleDistribution(0, 0, 1), force = false).unsafeRunSync()
    respawned.map(_.nodeId) shouldBe List(nodeId)    // the drained id is reused
    tracker.snapshot(nodeId).draining shouldBe false // fresh node must start clean
  }

  it should "remove the tracker entry of a drained node once it is stopped" in {
    // The drained node's row leaves the store; its tracker entry must go too,
    // otherwise snapshotAll accumulates phantom draining=true entries for every
    // node id ever drained.
    val backend = new CapturingBackend
    val tracker = new NodeLoadTracker
    val sup     = new PoolSupervisor(backend, tracker, new InMemoryControlPlaneStore())
    sup.createTenant(Tenant("acme")).unsafeRunSync()
    sup
      .createTenantDb(
        "acme",
        "default",
        TenantDbKind.InMemory,
        Map.empty,
        dataPath = "",
        writerTrusted = true
      )
      .unsafeRunSync()
    val nodeId = sup.createPool(key, RoleDistribution(0, 0, 1)).unsafeRunSync().head.nodeId

    sup.stopPool(key, force = false).unsafeRunSync()
    tracker.snapshotAll.keySet should not contain nodeId
  }

  "PoolSupervisor.deletePool" should "remove the tracker entries of its drained nodes" in {
    val backend = new CapturingBackend
    val tracker = new NodeLoadTracker
    val sup     = new PoolSupervisor(backend, tracker, new InMemoryControlPlaneStore())
    sup.createTenant(Tenant("acme")).unsafeRunSync()
    sup
      .createTenantDb(
        "acme",
        "default",
        TenantDbKind.InMemory,
        Map.empty,
        dataPath = "",
        writerTrusted = true
      )
      .unsafeRunSync()
    val ids = sup.createPool(key, RoleDistribution(0, 1, 1)).unsafeRunSync().map(_.nodeId)

    sup.deletePool(key, force = false).unsafeRunSync()
    ids.foreach(id => tracker.snapshotAll.keySet should not contain id)
  }

  // ---------- Tenant CRUD ----------

  "PoolSupervisor.createTenant" should "register a new tenant" in:
    val (sup, _) = freshSupervisorWithBackend()
    val res      = sup.createTenant(Tenant("foo")).unsafeRunSync()
    res.isRight shouldBe true
    val t = res.toOption.get
    t.id shouldBe "foo"
    t.displayName shouldBe "foo"
    t.id should not be empty
    sup.getTenant("foo").map(_.displayName) shouldBe Some("foo")
    sup.listTenants().map(_.displayName) shouldBe List("foo")

  it should "reject a duplicate tenant name" in:
    val (sup, _) = freshSupervisorWithBackend()
    sup.createTenant(Tenant("foo")).unsafeRunSync()
    val res = sup.createTenant(Tenant("foo")).unsafeRunSync()
    res.left.toOption.map(_.message).getOrElse("") should include("already exists")

  "PoolSupervisor.setTenantDisabled" should "stop the tenant's nodes, keep its pools as they were, and start them again on enable" in:
    val (sup, b, st) = freshSupervisorWithStore()
    sup.createPool(key, RoleDistribution(0, 0, 1)).unsafeRunSync()
    sup.get(key).get.nodes should have size 1
    val before = st.policyVersions()("acme")

    sup.setTenantDisabled("acme", disabled = true).unsafeRunSync().isRight shouldBe true
    sup.tenantDisabled("acme") shouldBe true
    sup.get(key).get.nodes shouldBe empty
    b.stopped should not be empty
    // The pool's own state is untouched: re-enabling brings it back as it was.
    sup.get(key).get.distribution.total shouldBe 1
    sup.get(key).get.suspended shouldBe false
    // Open sessions follow the policy version, which the flag moves.
    st.policyVersions()("acme") should be > before

    // Reconcile starts nothing while the tenant stays disabled.
    sup.reconcile().unsafeRunSync()
    sup.get(key).get.nodes shouldBe empty

    sup.setTenantDisabled("acme", disabled = false).unsafeRunSync().isRight shouldBe true
    sup.get(key).get.nodes should have size 1

  it should "start no node of a disabled tenant, whatever asks for one" in:
    val (sup, b, _) = freshSupervisorWithStore()
    sup.createPool(key, RoleDistribution(0, 0, 1)).unsafeRunSync()
    sup.suspendPool(key, "rest").unsafeRunSync().isRight shouldBe true
    sup.setTenantDisabled("acme", disabled = true).unsafeRunSync()
    val started = b.specs.size

    // One refusal where every pool node starts: a resume and a create both meet it.
    sup.resumePool(key, "rest").attempt.unsafeRunSync()
    val other = PoolKey("acme", "acme_default", "other")
    intercept[PoolSupervisor.TenantDisabledOff](
      sup.createPool(other, RoleDistribution(0, 0, 1)).unsafeRunSync()
    )
    b.specs.size shouldBe started
    sup.get(key).map(_.nodes) shouldBe Some(Nil)

  "PoolSupervisor.deleteTenant" should "remove a tenant with no tenant-dbs" in:
    val (sup, _) = freshSupervisorWithBackend()
    sup.createTenant(Tenant("foo")).unsafeRunSync()
    sup.deleteTenant("foo").unsafeRunSync() shouldBe Right(())
    sup.getTenant("foo") shouldBe None

  it should "delete the tenant's users with it, and recreating the name brings none back (#265)" in:
    val st  = new InMemoryControlPlaneStore()
    val sup = new PoolSupervisor(new CapturingBackend, new NodeLoadTracker, st)
    sup.createTenant(Tenant("foo")).unsafeRunSync()
    sup.createTenant(Tenant("bar")).unsafeRunSync()
    val alice = st.upsertUserWithHash(Some("foo"), "alice", "h", "user")
    st.upsertUserWithHash(Some("bar"), "bob", "h", "user")

    sup.deleteTenant("foo").unsafeRunSync() shouldBe Right(())
    st.getUserById(alice) shouldBe None
    sup.listUsers(Some("bar")).map(_.username) shouldBe List("bob")

    sup.createTenant(Tenant("foo")).unsafeRunSync()
    sup.listUsers(Some("foo")) shouldBe Nil

  it should "refuse to delete a tenant that still has pools" in:
    val sup = freshSupervisor()
    sup.createPool(key, RoleDistribution(0, 0, 1)).unsafeRunSync()
    val out = sup.deleteTenant("acme").unsafeRunSync()
    out.swap.toOption.get shouldBe a[SupervisorError.Conflict]
    out.left.toOption.map(_.message).getOrElse("") should include("stop them first")
    sup.getTenant("acme") shouldBe defined

  it should "refuse the delete (Conflict, not a store exception) when a stray pool row exists only in the store, not yet in memory" in:
    // Symmetric with deleteTenantDb's stray-row regression: a DB-only pool row (crash orphan, or
    // a peer replica's fresh pool the LISTEN/NOTIFY hasn't propagated yet) must not pass an
    // in-memory-only guard and then blow up on store.deleteTenantDb's FK RESTRICT partway through
    // deleteTenant's per-tenant-db loop -- that would be both a bodyless 500 and a non-atomic
    // partial deletion (some tenant-dbs gone, others not, tenant itself still there).
    val (sup, _, st) = freshSupervisorWithStore()
    val td           = st.snapshot().tenantDbs.head
    // Seed the stray pool row directly via the store -- never through sup.createPool, so the
    // in-memory poolRows cache never sees it.
    st.upsertPool(
      ai.starlake.quack.model.Pool(
        id = "stray-pool-id",
        tenantId = td.tenantId,
        tenantDbId = td.id,
        name = "stray",
        size = 1,
        distribution = RoleDistribution(0, 0, 1)
      )
    )

    val out = sup.deleteTenant("acme").unsafeRunSync()
    out.swap.toOption.get shouldBe a[SupervisorError.Conflict]
    out.swap.toOption.get.message should include("stop them first")
    sup.getTenant("acme") shouldBe defined
    // Nothing partially torn down: the tenant-db row is untouched.
    st.snapshot().tenantDbs.map(_.id) should contain(td.id)

  it should "cascade-delete tenant-dbs (no pools) when deleting the tenant" in:
    val (sup, _) = freshSupervisorWithBackend()
    sup.createTenant(Tenant("foo")).unsafeRunSync()
    sup
      .createTenantDb("foo", "default", TenantDbKind.InMemory, Map.empty, "", writerTrusted = true)
      .unsafeRunSync()
    sup.deleteTenant("foo").unsafeRunSync() shouldBe Right(())
    sup.listTenantDbsByTenant("foo") shouldBe empty
    sup.getTenant("foo") shouldBe None

  it should "return Left for an unknown tenant" in:
    val (sup, _) = freshSupervisorWithBackend()
    sup.deleteTenant("ghost").unsafeRunSync().isLeft shouldBe true

  // ---------- Explicit createTenantDb + bootstrap chain ----------

  "PoolSupervisor.createTenantDb" should "compose `${tenant}_${suffix}` and persist the tenant-db row" in:
    val (sup, _) = freshSupervisorWithBackend()
    sup.createTenant(Tenant("tpch")).unsafeRunSync()
    val out = sup
      .createTenantDb(
        tenantName = "tpch",
        suffix = "tpch1",
        kind = TenantDbKind.InMemory,
        metastore = Map.empty,
        dataPath = "",
        writerTrusted = true
      )
      .unsafeRunSync()
    out.isRight shouldBe true
    out.toOption.get.name shouldBe "tpch_tpch1"
    sup.listTenantDbsByTenant("tpch").map(_.name) shouldBe List("tpch_tpch1")

  it should "reject a duplicate tenant-db inside the same tenant" in:
    val (sup, _) = freshSupervisorWithBackend()
    sup.createTenant(Tenant("tpch")).unsafeRunSync()
    sup
      .createTenantDb("tpch", "tpch1", TenantDbKind.InMemory, Map.empty, "", writerTrusted = true)
      .unsafeRunSync()
    val again = sup
      .createTenantDb("tpch", "tpch1", TenantDbKind.InMemory, Map.empty, "", writerTrusted = true)
      .unsafeRunSync()
    again.isLeft shouldBe true
    again.swap.toOption.get.message should include("already exists")

  it should "reject a tenant-db when the tenant doesn't exist" in:
    val (sup, _) = freshSupervisorWithBackend()
    val out      = sup
      .createTenantDb("ghost", "prod", TenantDbKind.InMemory, Map.empty, "", writerTrusted = true)
      .unsafeRunSync()
    out.isLeft shouldBe true

  "bootstrap chain" should "thread createTenant -> createTenantDb -> createPool" in:
    val (sup, backend) = freshSupervisorWithBackend()
    sup.createTenant(Tenant("tpch")).unsafeRunSync()
    sup
      .createTenantDb(
        "tpch",
        "tpch1",
        kind = TenantDbKind.DuckDbFile,
        metastore = Map("dbName" -> "tpch_tpch1", "schemaName" -> "main"),
        dataPath = "/data/tpch_tpch1",
        writerTrusted = true
      )
      .unsafeRunSync()
    val poolKey = PoolKey("tpch", "tpch_tpch1", "sales")
    sup.createPool(poolKey, RoleDistribution(0, 1, 1)).unsafeRunSync()
    backend.specs.size shouldBe 2
    backend.specs.head.metastore("schemaName") shouldBe "main"
    sup.listTenantDbsByTenant("tpch").map(_.name) shouldBe List("tpch_tpch1")

  // ---------- DbAdmin invocation ----------

  /** Capturing DbAdmin: every CREATE / DROP call is recorded so tests can assert ordering + name
    * composition without a live Postgres.
    */
  private final class RecordingDbAdmin extends DbAdmin:
    val created = scala.collection.mutable.ListBuffer.empty[String]
    val dropped = scala.collection.mutable.ListBuffer.empty[String]
    def createDatabase(name: String): Either[String, Unit]   = { created += name; Right(()) }
    def dropDatabase(name: String): Either[String, Unit]     = { dropped += name; Right(()) }
    def holdsAnything(name: String): Either[String, Boolean] = Right(false)

  /** A row of the server [[supWithAdmin]] names as QoD's own. */
  private val adminRowMeta = Map(
    "pgHost"     -> "h",
    "pgPort"     -> "0",
    "pgUser"     -> "u",
    "pgPassword" -> "s",
    "schemaName" -> "main"
  )

  private def supWithAdmin(): (PoolSupervisor, RecordingDbAdmin) =
    val admin = new RecordingDbAdmin
    val sup   = new PoolSupervisor(
      fakeBackend(),
      new NodeLoadTracker,
      new InMemoryControlPlaneStore(),
      // The rows below name this host and port: QoD's own server.
      defaultMetastore = Map("pgHost" -> "h", "pgPort" -> "0"),
      dbAdmin = admin
    )
    (sup, admin)

  "PoolSupervisor.createTenantDb" should "invoke DbAdmin.createDatabase with the composed name" in:
    val (sup, admin) = supWithAdmin()
    sup.createTenant(Tenant("tpch")).unsafeRunSync()
    val out = sup
      .createTenantDb(
        "tpch",
        "tpch1",
        TenantDbKind.DuckLake,
        Map(
          "pgHost"     -> "h",
          "pgPort"     -> "0",
          "pgUser"     -> "u",
          "pgPassword" -> "s",
          "dbName"     -> "ignored",
          "schemaName" -> "main"
        ),
        "/data/tpch_tpch1",
        writerTrusted = true
      )
      .unsafeRunSync()
    out.isRight shouldBe true
    admin.created.toList shouldBe List("tpch_tpch1")
    admin.dropped.toList shouldBe Nil

  it should "auto-populate metastore.dbName with the composed name" in:
    val (sup, _) = supWithAdmin()
    sup.createTenant(Tenant("tpch")).unsafeRunSync()
    val td = sup
      .createTenantDb(
        "tpch",
        "prod",
        TenantDbKind.DuckLake,
        Map(
          "pgHost"     -> "h",
          "pgPort"     -> "0",
          "pgUser"     -> "u",
          "pgPassword" -> "s",
          "dbName"     -> "ignored",
          "schemaName" -> "main"
        ),
        "/data/tpch_prod",
        writerTrusted = true
      )
      .unsafeRunSync()
      .toOption
      .get
    td.metastore("dbName") shouldBe "tpch_prod"
    td.metastore("schemaName") shouldBe "main"

  private val sparseDefaults = Map(
    // Port 1 fails the DuckLake pre-init TCP connect immediately when a test does not inject it.
    "pgHost"     -> "localhost",
    "pgPort"     -> "1",
    "pgUser"     -> "postgres",
    "pgPassword" -> "pw",
    "dbName"     -> "qod",
    "schemaName" -> "main",
    "dataPath"   -> "/data/ducklake"
  )

  private def sparseFixture(): PoolSupervisor =
    val sup = new PoolSupervisor(
      new CapturingBackend,
      new NodeLoadTracker,
      new InMemoryControlPlaneStore(),
      defaultMetastore = sparseDefaults
    )
    sup.createTenant(Tenant("acme")).unsafeRunSync()
    sup

  "createTenantDb (sparse metastore)" should
    "accept a ducklake create with no pg keys when defaults cover them" in {
      val sup = sparseFixture()
      val out = sup
        .createTenantDb(
          "acme",
          "prod",
          TenantDbKind.DuckLake,
          Map.empty,
          "/data/acme_prod",
          writerTrusted = true
        )
        .unsafeRunSync()
      out.isRight shouldBe true
      // Sparse row: only the auto-injected dbName is stored, so the database follows
      // later QOD_PG_* changes instead of freezing a copy of the credentials.
      out.toOption.get.metastore shouldBe Map("dbName" -> "acme_prod")
      val eff = sup.effectiveMetastoreFor("acme", "acme_prod")
      eff("pgHost") shouldBe "localhost"
      eff("pgPassword") shouldBe "pw"
      eff("dbName") shouldBe "acme_prod"
      eff("dataPath") shouldBe "/data/acme_prod"
    }

  it should "let a partial override win over the defaults" in {
    val sup = sparseFixture()
    sup
      .createTenantDb(
        "acme",
        "prod",
        TenantDbKind.DuckLake,
        Map("pgPassword" -> "tenant-secret"),
        "/data/acme_prod",
        writerTrusted = true
      )
      .unsafeRunSync()
      .isRight shouldBe true
    val eff = sup.effectiveMetastoreFor("acme", "acme_prod")
    eff("pgPassword") shouldBe "tenant-secret"
    eff("pgHost") shouldBe "localhost"
  }

  it should "still reject when a key is missing from both the request and the defaults" in {
    val sup = new PoolSupervisor(
      new CapturingBackend,
      new NodeLoadTracker,
      new InMemoryControlPlaneStore(),
      defaultMetastore = sparseDefaults.updated("pgPassword", " ")
    )
    sup.createTenant(Tenant("acme")).unsafeRunSync()
    val out = sup
      .createTenantDb(
        "acme",
        "prod",
        TenantDbKind.DuckLake,
        Map.empty,
        "/data/acme_prod",
        writerTrusted = true
      )
      .unsafeRunSync()
    out.isLeft shouldBe true
    val msg = out.swap.toOption.get.message
    msg should include("pgPassword")
    msg should not include "pgHost"
  }

  /** Captures both arguments the initializer seam receives. The `encrypted` half matters more than
    * the map: DuckLake stamps a catalog's encryption once, at the creating ATTACH, and it can never
    * be changed afterwards, so dropping or hardcoding the flag on the way in is a permanent,
    * unfixable defect that no later test could catch.
    */
  private def capturingInitializer()
      : (scala.collection.mutable.ListBuffer[(Map[String, String], Boolean)], PoolSupervisor) =
    val captured = scala.collection.mutable.ListBuffer.empty[(Map[String, String], Boolean)]
    val sup      = new PoolSupervisor(
      new CapturingBackend,
      new NodeLoadTracker,
      new InMemoryControlPlaneStore(),
      defaultMetastore = sparseDefaults,
      duckLakeInitializer = (m, e, _) => captured += ((m, e))
    )
    sup.createTenant(Tenant("acme")).unsafeRunSync()
    (captured, sup)

  it should "pass manager defaults merged with the sparse row to DuckLakeInitializer" in {
    val (captured, sup) = capturingInitializer()
    sup
      .createTenantDb(
        "acme",
        "prod",
        TenantDbKind.DuckLake,
        Map("schemaName" -> "tenant_schema"),
        "/data/acme_prod",
        writerTrusted = true
      )
      .unsafeRunSync()
      .isRight shouldBe true
    captured.toList shouldBe List(
      sparseDefaults
        .updated("schemaName", "tenant_schema")
        .updated("dbName", "acme_prod")
        .updated("dataPath", "/data/acme_prod") -> false
    )
  }

  it should "pass encrypted = true through to DuckLakeInitializer" in {
    val (captured, sup) = capturingInitializer()
    sup
      .createTenantDb(
        "acme",
        "prod",
        TenantDbKind.DuckLake,
        Map.empty,
        "/data/acme_prod",
        encrypted = true,
        writerTrusted = true
      )
      .unsafeRunSync()
      .isRight shouldBe true
    captured.toList.map(_._2) shouldBe List(true)
  }

  it should "pass encrypted = false through to DuckLakeInitializer" in {
    val (captured, sup) = capturingInitializer()
    sup
      .createTenantDb(
        "acme",
        "prod",
        TenantDbKind.DuckLake,
        Map.empty,
        "/data/acme_prod",
        encrypted = false,
        writerTrusted = true
      )
      .unsafeRunSync()
      .isRight shouldBe true
    captured.toList.map(_._2) shouldBe List(false)
  }

  // ---------- DuckLake init outcomes: a catalog lock timeout is retry-later ----------

  /** A supervisor whose initializer seam records the dbName of every call and throws whatever
    * `failing` holds for that dbName (nothing: success). Never reaches a real Postgres.
    */
  private type Calls = java.util.concurrent.ConcurrentLinkedQueue[String]

  private def scriptedInitializer(): (TrieMap[String, Throwable], Calls, PoolSupervisor) =
    val failing = TrieMap.empty[String, Throwable]
    val calls   = new Calls()
    val sup     = new PoolSupervisor(
      new CapturingBackend,
      new NodeLoadTracker,
      new InMemoryControlPlaneStore(),
      defaultMetastore = sparseDefaults,
      duckLakeInitializer = (m, _, _) =>
        val db = m.getOrElse("dbName", "")
        calls.add(db)
        failing.get(db).foreach(t => throw t)
    )
    sup.createTenant(Tenant("acme")).unsafeRunSync()
    (failing, calls, sup)

  private def lakeDb(sup: PoolSupervisor, name: String): TenantDb =
    sup
      .createTenantDb(
        "acme",
        name,
        TenantDbKind.DuckLake,
        Map.empty,
        s"/data/acme_$name",
        writerTrusted = true
      )
      .unsafeRunSync()
      .toOption
      .get

  private def lockTimeout(db: String) =
    DuckLakeInitializer.CatalogLockTimeoutException(
      s"DuckLake catalog '$db': a catalog table lock was not granted",
      new java.sql.SQLException("canceling statement due to lock timeout")
    )

  "ensureDuckLakeInitialized" should "mark a lock-timed-out tenant-db pending, never blocked, and init the rest" in {
    val (failing, calls, sup) = scriptedInitializer()
    val a                     = lakeDb(sup, "a")
    val b                     = lakeDb(sup, "b")
    failing.put("acme_a", lockTimeout("acme_a"))
    calls.clear()

    sup.ensureDuckLakeInitialized().unsafeRunSync()

    calls.toArray.toSet shouldBe Set("acme_a", "acme_b")
    sup.isDuckLakeInitPendingForTest(a.id) shouldBe true
    sup.isDataPathBlockedForTest(a.id) shouldBe false
    sup.isDuckLakeInitPendingForTest(b.id) shouldBe false
  }

  it should "still block, not retry, a tenant-db whose catalog disagrees with its row" in {
    val (failing, _, sup) = scriptedInitializer()
    val a                 = lakeDb(sup, "a")
    failing.put(
      "acme_a",
      DuckLakeInitializer.DataPathMismatchException("tenant-db acme_a: mismatch")
    )
    sup.ensureDuckLakeInitialized().unsafeRunSync()
    sup.isDataPathBlockedForTest(a.id) shouldBe true
    sup.isDuckLakeInitPendingForTest(a.id) shouldBe false
  }

  it should "report a blocked database with the fix its derived dataPath calls for" in {
    // The row names no dataPath, so it is derived from the default (/data/ducklake) as
    // /data/acme_c; the catalog was created by an installation whose root sat elsewhere.
    // A create refuses an empty DuckLake dataPath, but a manifest import (the demo bootstrap)
    // stores one: write the row as it would, then restore.
    val failing = TrieMap.empty[String, Throwable]
    val store   = new InMemoryControlPlaneStore()
    val sup     = new PoolSupervisor(
      new CapturingBackend,
      new NodeLoadTracker,
      store,
      defaultMetastore = sparseDefaults,
      duckLakeInitializer =
        (m, _, _) => failing.get(m.getOrElse("dbName", "")).foreach(t => throw t)
    )
    sup.createTenant(Tenant("acme")).unsafeRunSync()
    val created = sup
      .createTenantDb(
        "acme",
        "c",
        TenantDbKind.DuckLake,
        Map.empty,
        "/data/acme_c",
        writerTrusted = true
      )
      .unsafeRunSync()
      .toOption
      .get
    val poolKey = PoolKey("acme", "acme_c", "bi")
    sup.createPool(poolKey, RoleDistribution(0, 0, 1)).unsafeRunSync()
    val c = created.copy(dataPath = "")
    store.upsertTenantDb(c)
    sup.restore()
    failing.put(
      "acme_c",
      DuckLakeInitializer.DataPathMismatchException(
        "mismatch",
        effective = "/data/acme_c",
        recorded = "/repo/ducklake/acme_c/"
      )
    )

    sup.ensureDuckLakeInitialized().unsafeRunSync()

    sup.isDataPathBlockedForTest(c.id) shouldBe true
    val detail = sup.poolBlockReason(poolKey).getOrElse(fail("no block reason"))
    detail should include("QOD_DUCKLAKE_DATA_PATH = /data/ducklake")
    detail should include("restart the manager with QOD_DUCKLAKE_DATA_PATH=/repo/ducklake/ducklake")
    detail should include(
      "qod database update --tenant acme --name acme_c --metastore dataPath=/repo/ducklake/acme_c/"
    )
    val problems = sup.startupProblems()
    problems.map(p => (p.tenant, p.database, p.kind, p.pools)) shouldBe List(
      ("acme", "acme_c", PoolSupervisor.StartupProblem.Kind.Blocked, List("bi"))
    )
    problems.head.fixes.head should startWith("restart the manager with QOD_DUCKLAKE_DATA_PATH=")
  }

  it should "report a failed init, keep its pools runnable and retry it once its delay has passed" in {
    val (failing, calls, sup) = scriptedInitializer()
    val a                     = lakeDb(sup, "a")
    sup.createPool(PoolKey("acme", "acme_a", "bi"), RoleDistribution(0, 0, 1)).unsafeRunSync()
    failing.put("acme_a", new java.io.IOException("Read-only file system: ~/.duckdb/extensions"))
    calls.clear()

    sup.ensureDuckLakeInitialized().unsafeRunSync()

    sup.isDataPathBlockedForTest(a.id) shouldBe false
    sup.isDuckLakeInitPendingForTest(a.id) shouldBe false
    val first = sup.initFailureForTest(a.id).getOrElse(fail("no failure recorded"))
    first.repeats shouldBe 0
    first.delayMs shouldBe PoolSupervisor.InitFailure.FirstDelayMs
    val problems = sup.startupProblems()
    problems.map(p => (p.database, p.kind, p.pools)) shouldBe List(
      ("acme_a", PoolSupervisor.StartupProblem.Kind.InitFailed, List("bi"))
    )
    problems.head.reason should include("Read-only file system")
    problems.head.reason should include("not migrated")

    // Not due yet: nothing runs. Due: it runs again, fails the same way and waits twice as long.
    calls.clear()
    sup.retryPendingDuckLakeInitAt(first.nextAttemptMs - 1, () => true)
    calls.toArray.toList shouldBe Nil
    sup.retryPendingDuckLakeInitAt(first.nextAttemptMs, () => true)
    calls.toArray.toList shouldBe List("acme_a")
    val second = sup.initFailureForTest(a.id).get
    second.repeats shouldBe 1
    second.delayMs shouldBe 2 * PoolSupervisor.InitFailure.FirstDelayMs

    // Healed: the next due attempt succeeds and the problem is gone.
    failing.remove("acme_a")
    sup.retryPendingDuckLakeInitAt(second.nextAttemptMs, () => true)
    sup.initFailureForTest(a.id) shouldBe None
    sup.startupProblems() shouldBe Nil
  }

  "InitFailure.next" should "double the delay up to its cap while the message repeats, and start over on a new one" in {
    import PoolSupervisor.InitFailure
    val f0 = InitFailure.next(None, "boom", 0L)
    f0 shouldBe InitFailure("boom", InitFailure.FirstDelayMs, InitFailure.FirstDelayMs, 0)
    val capped = (1 to 10).foldLeft(f0)((f, _) => InitFailure.next(Some(f), "boom", 0L))
    capped.delayMs shouldBe InitFailure.MaxDelayMs
    capped.repeats shouldBe 10
    InitFailure.next(Some(capped), "other", 5L) shouldBe
      InitFailure("other", 5L + InitFailure.FirstDelayMs, InitFailure.FirstDelayMs, 0)
  }

  "createTenantDb" should "record a failed DuckLake pre-init as a problem and still create the database" in {
    val (failing, _, sup) = scriptedInitializer()
    failing.put("acme_c", new java.sql.SQLException("Connection refused\n\nCandidate hosts: a, b"))
    val c = lakeDb(sup, "c")
    sup.initFailureForTest(c.id).map(_.message) shouldBe Some("SQLException: Connection refused")
    sup.deleteTenantDb("acme", "acme_c").unsafeRunSync().isRight shouldBe true
    sup.initFailureForTest(c.id) shouldBe None
  }

  "startupProblems" should "list federation failures after blocks, both for a database with both" in {
    val (_, _, sup) = scriptedInitializer()
    val a           = lakeDb(sup, "a")
    val b           = lakeDb(sup, "b")
    sup.failFederationForTest(a.id, "env var 'QOD_PG_PASSWORD' not set for secret 'PG_PASSWORD'")
    sup.failFederationForTest(b.id, "boom")
    sup.blockDataPathForTest(b.id, "blocked (test)")

    val problems = sup.startupProblems()
    problems.map(p => (p.database, p.kind)) shouldBe List(
      ("acme_b", PoolSupervisor.StartupProblem.Kind.Blocked),
      ("acme_a", PoolSupervisor.StartupProblem.Kind.Federation),
      ("acme_b", PoolSupervisor.StartupProblem.Kind.Federation)
    )
    problems(1).reason should include("QOD_PG_PASSWORD")
  }

  it should "forget a deleted database's problems" in {
    val (_, _, sup) = scriptedInitializer()
    val a           = lakeDb(sup, "a")
    sup.failFederationForTest(a.id, "boom")
    sup.deleteTenantDb("acme", "acme_a").unsafeRunSync().isRight shouldBe true
    sup.startupProblems() shouldBe Nil
  }

  "dataPathBlockReason" should "pin a row whose metastore names other keys without dropping them" in {
    val td = TenantDb(
      id = "x",
      tenantId = "acme",
      name = "sales",
      kind = TenantDbKind.DuckLake,
      metastore = Map("pgHost" -> "db.internal", "pgPassword" -> "secret"),
      dataPath = ""
    )
    val r = PoolSupervisor.dataPathBlockReason(
      td,
      "acme",
      "/Users/me/Library/Application Support/qod/ducklake/data",
      "/Users/me/Library/Application Support/qod/ducklake/sales",
      "/srv/lake/sales"
    )
    r.fixes.head shouldBe "restart the manager with QOD_DUCKLAKE_DATA_PATH=/srv/lake/data"
    r.fixes(1) should include(
      "--metastore dataPath=/srv/lake/sales --metastore pgHost=db.internal"
    )
    (r.fixes(1) should not).include("secret")
    r.reason should include("(QOD_DUCKLAKE_DATA_PATH = /Users/me/Library/Application Support/")
  }

  it should "offer no env fix when no default root derives the recorded path" in {
    val td = TenantDb("x", "acme", "sales", TenantDbKind.DuckLake, Map.empty, "")
    val r  = PoolSupervisor.dataPathBlockReason(td, "acme", "/a/data", "/a/sales", "/b/other")
    r.fixes.exists(_.contains("QOD_DUCKLAKE_DATA_PATH=")) shouldBe false
    r.fixes.head should include("--metastore dataPath=/b/other")
  }

  it should "point a metastore dataPath at the recorded path, and quote one with spaces" in {
    val td = TenantDb(
      "x",
      "acme",
      "sales",
      TenantDbKind.DuckLake,
      Map("dataPath" -> "/old/sales"),
      ""
    )
    val r =
      PoolSupervisor.dataPathBlockReason(td, "acme", "/a/data", "/old/sales", "/new dir/sales")
    r.reason should startWith("its metastore dataPath /old/sales")
    r.fixes.head should include("--metastore 'dataPath=/new dir/sales'")
  }

  it should "name only separate control planes for a create-time dataPath" in {
    val td = TenantDb("x", "acme", "sales", TenantDbKind.DuckLake, Map.empty, "/fixed/sales")
    val r  = PoolSupervisor.dataPathBlockReason(td, "acme", "/a/data", "/fixed/sales", "/b/sales")
    r.fixes shouldBe List(
      "if two installations share this control plane (a dev checkout and the qod launcher), " +
        "give each its own with QOD_PG_DBNAME"
    )
  }

  it should "neither block nor retry on any other init failure" in {
    val (failing, _, sup) = scriptedInitializer()
    val a                 = lakeDb(sup, "a")
    failing.put("acme_a", new java.sql.SQLException("connection refused"))
    sup.ensureDuckLakeInitialized().unsafeRunSync()
    sup.isDataPathBlockedForTest(a.id) shouldBe false
    sup.isDuckLakeInitPendingForTest(a.id) shouldBe false
  }

  "retryPendingDuckLakeInit" should "re-run only the pending inits and clear one once it succeeds" in {
    val (failing, calls, sup) = scriptedInitializer()
    val a                     = lakeDb(sup, "a")
    lakeDb(sup, "b")
    failing.put("acme_a", lockTimeout("acme_a"))
    sup.ensureDuckLakeInitialized().unsafeRunSync()

    calls.clear()
    sup.retryPendingDuckLakeInit(() => true).unsafeRunSync()
    calls.toArray.toList shouldBe List("acme_a")
    sup.isDuckLakeInitPendingForTest(a.id) shouldBe true // still timing out

    failing.remove("acme_a")
    sup.retryPendingDuckLakeInit(() => true).unsafeRunSync()
    sup.isDuckLakeInitPendingForTest(a.id) shouldBe false

    calls.clear()
    sup.retryPendingDuckLakeInit(() => true).unsafeRunSync()
    calls.isEmpty shouldBe true
  }

  it should "forget a pending tenant-db once it is deleted" in {
    val (failing, calls, sup) = scriptedInitializer()
    val a                     = lakeDb(sup, "a")
    failing.put("acme_a", lockTimeout("acme_a"))
    sup.ensureDuckLakeInitialized().unsafeRunSync()
    sup.deleteTenantDb("acme", "acme_a").unsafeRunSync().isRight shouldBe true
    sup.isDuckLakeInitPendingForTest(a.id) shouldBe false
    calls.clear()
    sup.retryPendingDuckLakeInit(() => true).unsafeRunSync()
    calls.isEmpty shouldBe true
  }

  it should "leave a row whose retry failed after a lock timeout to that failure's delay" in {
    val (failing, calls, sup) = scriptedInitializer()
    val a                     = lakeDb(sup, "a")
    failing.put("acme_a", lockTimeout("acme_a"))
    sup.ensureDuckLakeInitialized().unsafeRunSync()
    sup.isDuckLakeInitPendingForTest(a.id) shouldBe true

    failing.put("acme_a", new java.sql.SQLException("connection refused"))
    val nowMs = System.currentTimeMillis()
    sup.retryPendingDuckLakeInitAt(nowMs, () => true)
    sup.isDuckLakeInitPendingForTest(a.id) shouldBe false
    sup.initFailureForTest(a.id).isDefined shouldBe true
    // Within the failure's delay, no retry runs.
    calls.clear()
    sup.retryPendingDuckLakeInitAt(nowMs + 1000, () => true)
    calls.isEmpty shouldBe true
  }

  "reconcileLoop" should "retry a pending DuckLake init on its passes, behind its gate" in {
    val (failing, calls, sup) = scriptedInitializer()
    val a                     = lakeDb(sup, "a")
    failing.put("acme_a", lockTimeout("acme_a"))
    sup.ensureDuckLakeInitialized().unsafeRunSync()

    // A follower (gate closed) never runs the init.
    calls.clear()
    val follower = sup.reconcileLoop(20.millis, gate = () => false).start.unsafeRunSync()
    Thread.sleep(200)
    follower.cancel.unsafeRunSync()
    calls.isEmpty shouldBe true

    // The leader's loop retries until the read holding the lock is gone.
    failing.remove("acme_a")
    val leader     = sup.reconcileLoop(20.millis).start.unsafeRunSync()
    val deadlineMs = System.currentTimeMillis() + 3000
    while sup.isDuckLakeInitPendingForTest(a.id) && System.currentTimeMillis() < deadlineMs do
      Thread.sleep(10)
    leader.cancel.unsafeRunSync()
    sup.isDuckLakeInitPendingForTest(a.id) shouldBe false
  }

  // ---------- the leader's DuckLake init pass: per database, once per process ----------

  /** A supervisor whose DuckLake initializer records each call's dbName, throws what `failing`
    * holds for it and, for a dbName in `held`, waits until the test opens its latch (30 s at most).
    * `paths`, `heldPaths`, `enteredPaths` and `failingPaths` do the same by the call's dataPath.
    * `duties` are the leader duties as Main composes them around this supervisor; `dutiesRan`
    * counts their completed runs (the last step's).
    */
  private final class InitPassFixture:
    val backend      = new CapturingBackend
    val store        = new InMemoryControlPlaneStore()
    val calls        = new Calls()
    val failing      = TrieMap.empty[String, Throwable]
    val held         = TrieMap.empty[String, java.util.concurrent.CountDownLatch]
    val entered      = TrieMap.empty[String, Unit]
    val paths        = new Calls()
    val heldPaths    = TrieMap.empty[String, java.util.concurrent.CountDownLatch]
    val enteredPaths = TrieMap.empty[String, Unit]
    val failingPaths = TrieMap.empty[String, Throwable]
    val dutiesRan    = new java.util.concurrent.atomic.AtomicInteger
    val sup          = new PoolSupervisor(
      backend,
      new NodeLoadTracker,
      store,
      defaultMetastore = sparseDefaults,
      duckLakeInitializer = (m, _, _) =>
        val db   = m.getOrElse("dbName", "")
        val path = m.getOrElse("dataPath", "")
        calls.add(db)
        paths.add(path)
        held.get(db).foreach { latch =>
          entered.put(db, ())
          latch.await(30, java.util.concurrent.TimeUnit.SECONDS)
        }
        heldPaths.get(path).foreach { latch =>
          enteredPaths.put(path, ())
          latch.await(30, java.util.concurrent.TimeUnit.SECONDS)
        }
        failing.get(db).foreach(t => throw t)
        failingPaths.get(path).foreach(t => throw t)
    )
    sup.createTenant(Tenant("acme")).unsafeRunSync()

    def lake(name: String): TenantDb = lakeDb(sup, name)

    val duties: ai.starlake.quack.boot.LeaderDuties = ai.starlake.quack.boot.LeaderDuties.inOrder(
      bootstrap = IO.unit,
      restoreMark = IO.pure(0L),
      restore = _ => IO.pure(true),
      provision = IO.unit,
      planDuckLakeInit = sup.planDuckLakeInit(),
      initDuckLake = inTerm => sup.runPlannedDuckLakeInit(inTerm),
      discover = IO.unit,
      reconcile = sup.reconcile(),
      seedRevoked = IO(dutiesRan.incrementAndGet()).void
    )

  private def awaitThat(what: String)(cond: => Boolean): Unit =
    val deadlineNs = System.nanoTime() + 10_000_000_000L
    while !cond && System.nanoTime() < deadlineNs do Thread.sleep(2)
    withClue(s"waited 10 s for $what: ")(cond shouldBe true)

  "The leader's DuckLake init pass" should
    "reconcile the other databases' pools while one catalog's init is held" in {
      val f    = new InitPassFixture
      val keyA = PoolKey("acme", "acme_a", "pa")
      val keyZ = PoolKey("acme", "acme_z", "pz")
      f.lake("a")
      val z = f.lake("z")
      f.sup.createPool(keyA, RoleDistribution(0, 0, 1)).unsafeRunSync()
      f.sup.createPool(keyZ, RoleDistribution(0, 0, 1)).unsafeRunSync()
      val release = new java.util.concurrent.CountDownLatch(1)
      f.held.put("acme_z", release)
      f.calls.clear() // the creates' own inits
      val runner = ai.starlake.quack.boot.LeaderDutiesRunner
        .highlyAvailable(() => Some(1L), new ai.starlake.quack.boot.LeaderWake)
      val gate = () => runner.reconcileMayRun

      try
        runner
          .refreshLoop(duties = f.duties, refresh = IO.unit, period = 5.millis)
          .background
          .flatMap(_ => f.sup.reconcileLoop(5.millis, gate).background)
          .use(_ =>
            IO.blocking {
              // The pass inits acme_a first (by name), then holds in acme_z's init.
              awaitThat("acme_z's init to be held")(f.entered.contains("acme_z"))
              f.calls.toArray.toList shouldBe List("acme_a", "acme_z")
              f.sup.plannedDuckLakeInitForTest shouldBe List(z.id)
              val aBefore = f.backend.startsOf(keyA)
              val zBefore = f.backend.startsOf(keyZ)
              // CapturingBackend's nodes always read dead, so each pass respawns acme_a's node:
              // two respawns mean a whole pass ran after the hold began.
              awaitThat("two passes to respawn acme_a's node")(
                f.backend.startsOf(keyA) >= aBefore + 2
              )
              f.backend.startsOf(keyZ) shouldBe zBefore
              f.dutiesRan.get shouldBe 0
              release.countDown()
              awaitThat("acme_z's node to be respawned once its init ran")(
                f.backend.startsOf(keyZ) > zBefore
              )
              awaitThat("the duties to complete")(f.dutiesRan.get == 1)
              f.sup.plannedDuckLakeInitForTest shouldBe Nil
            }
          )
          .unsafeRunSync()
      finally release.countDown()
    }

  it should "start no further init once the replica is demoted during the pass" in {
    val f    = new InitPassFixture
    val keyC = PoolKey("acme", "acme_c", "pc")
    f.lake("a")
    f.lake("b")
    val c = f.lake("c")
    f.sup.createPool(keyC, RoleDistribution(0, 0, 1)).unsafeRunSync()
    val release = new java.util.concurrent.CountDownLatch(1)
    f.held.put("acme_b", release)
    f.calls.clear() // the creates' own inits
    val term   = new java.util.concurrent.atomic.AtomicReference[Option[Long]](Some(1L))
    val runner = ai.starlake.quack.boot.LeaderDutiesRunner
      .highlyAvailable(() => term.get, new ai.starlake.quack.boot.LeaderWake)
    val ticks  = new java.util.concurrent.atomic.AtomicInteger
    val cStart = f.backend.startsOf(keyC)

    try
      runner
        .refreshLoop(
          duties = f.duties,
          refresh = IO(ticks.incrementAndGet()).void,
          period = 5.millis
        )
        .background
        .use(_ =>
          IO.blocking {
            awaitThat("acme_b's init to be held")(f.entered.contains("acme_b"))
            term.set(None) // demoted while acme_b's catalog is initialized
            val before = ticks.get
            release.countDown()
            awaitThat("the run in flight to end, then a follower's tick")(
              ticks.get >= before + 2
            )
            // acme_c's init never started, and stays planned; no later duty ran.
            f.calls.toArray.toList shouldBe List("acme_a", "acme_b")
            f.sup.plannedDuckLakeInitForTest shouldBe List(c.id)
            f.dutiesRan.get shouldBe 0
            f.backend.startsOf(keyC) shouldBe cStart
            // The next term plans again and attempts only what it still owes.
            f.calls.clear()
            term.set(Some(2L))
            awaitThat("term 2's duties")(f.dutiesRan.get == 1)
            f.calls.toArray.toList shouldBe List("acme_c")
            f.sup.plannedDuckLakeInitForTest shouldBe Nil
          }
        )
        .unsafeRunSync()
    finally release.countDown()
  }

  it should "skip an unchanged catalog in a later term and init a changed or failed one again" in {
    val f = new InitPassFixture
    f.lake("a")
    val b = f.lake("b")
    f.lake("c")
    val d = f.lake("d")
    val e = f.lake("e")
    f.failing.put("acme_c", new java.sql.SQLException("connection refused"))
    f.calls.clear()
    val term   = new java.util.concurrent.atomic.AtomicReference[Option[Long]](Some(1L))
    val runner = ai.starlake.quack.boot.LeaderDutiesRunner
      .highlyAvailable(() => term.get, new ai.starlake.quack.boot.LeaderWake)

    runner
      .refreshLoop(duties = f.duties, refresh = IO.unit, period = 5.millis)
      .background
      .use(_ =>
        IO.blocking {
          awaitThat("term 1's duties")(f.dutiesRan.get == 1)
          f.calls.toArray.toList shouldBe List("acme_a", "acme_b", "acme_c", "acme_d", "acme_e")
          f.calls.clear()
          // A peer changes b's metastore, d's data path and e's encryption flag, which a restore
          // reads; c's init failed in term 1.
          f.store.upsertTenantDb(b.copy(metastore = b.metastore.updated("catalogAlias", "lake_b")))
          f.store.upsertTenantDb(d.copy(dataPath = "/data/acme_d_moved"))
          f.store.upsertTenantDb(e.copy(encrypted = !e.encrypted))
          f.sup.restore()
          term.set(Some(2L))
          awaitThat("term 2's duties")(f.dutiesRan.get == 2)
          f.calls.toArray.toList shouldBe List("acme_b", "acme_c", "acme_d", "acme_e")
          // Term 3: b, d and e are now current too; only the still failing c runs again.
          f.calls.clear()
          term.set(Some(3L))
          awaitThat("term 3's duties")(f.dutiesRan.get == 3)
          f.calls.toArray.toList shouldBe List("acme_c")
        }
      )
      .unsafeRunSync()
  }

  it should "release a database's pools in the same term once its init failed or timed out" in {
    val f    = new InitPassFixture
    val keyA = PoolKey("acme", "acme_a", "pa")
    val keyB = PoolKey("acme", "acme_b", "pb")
    val a    = f.lake("a")
    val b    = f.lake("b")
    f.sup.createPool(keyA, RoleDistribution(0, 0, 1)).unsafeRunSync()
    f.sup.createPool(keyB, RoleDistribution(0, 0, 1)).unsafeRunSync()
    f.failing.put("acme_a", new java.sql.SQLException("connection refused"))
    f.failing.put("acme_b", lockTimeout("acme_b"))
    val aBefore = f.backend.startsOf(keyA)
    val bBefore = f.backend.startsOf(keyB)
    val runner  = ai.starlake.quack.boot.LeaderDutiesRunner
      .highlyAvailable(() => Some(1L), new ai.starlake.quack.boot.LeaderWake)

    runner
      .refreshLoop(duties = f.duties, refresh = IO.unit, period = 1.hour)
      .background
      .use(_ =>
        IO.blocking {
          awaitThat("term 1's duties")(f.dutiesRan.get == 1)
          f.sup.initFailureForTest(a.id).isDefined shouldBe true
          f.sup.isDuckLakeInitPendingForTest(b.id) shouldBe true
          f.sup.plannedDuckLakeInitForTest shouldBe Nil
          // The term's own reconcile, after the pass, started both pools again.
          f.backend.startsOf(keyA) should be > aBefore
          f.backend.startsOf(keyB) should be > bBefore
        }
      )
      .unsafeRunSync()
  }

  it should "never start the pools of a planned database that its own init blocks meanwhile" in {
    val f    = new InitPassFixture
    val keyX = PoolKey("acme", "acme_x", "px")
    val x    = f.lake("x")
    f.sup.createPool(keyX, RoleDistribution(0, 0, 1)).unsafeRunSync()
    f.failing.put(
      "acme_x",
      DuckLakeInitializer.EncryptionMismatchException("acme_x: catalog encrypted, row not")
    )
    f.sup.planDuckLakeInit().unsafeRunSync()
    f.sup.plannedDuckLakeInitForTest shouldBe List(x.id)

    // The interleaving, made deterministic: the pass reads x's block (none yet), then x's whole
    // init runs (it writes the block, then x leaves the plan), then the pass carries on.
    val partition = f.sup.reconcilePartition { key =>
      val blockedThen = f.sup.isDataPathBlockedForTest(x.id)
      if key == keyX then f.sup.runPlannedDuckLakeInit(inTerm = () => true).unsafeRunSync()
      blockedThen
    }

    f.sup.isDataPathBlockedForTest(x.id) shouldBe true
    f.sup.plannedDuckLakeInitForTest shouldBe Nil
    partition.runnable.map(_._1) should not contain keyX
    partition.waiting.map(_._1) shouldBe List(keyX)
    // The next pass reads it blocked.
    val before = f.backend.startsOf(keyX)
    f.sup.reconcile().unsafeRunSync()
    f.backend.startsOf(keyX) shouldBe before
  }

  /** Moves `td`'s data path to `path` the way a peer's update reaches this replica: the store, then
    * a restore.
    */
  private def movePath(f: InitPassFixture, td: TenantDb, path: String): Unit =
    f.store.upsertTenantDb(td.copy(dataPath = path))
    f.sup.restore()

  /** Runs the planned init pass on a fiber of its own; `body` gets a wait for its end (10 s). */
  private def withPass(f: InitPassFixture, latches: java.util.concurrent.CountDownLatch*)(
      body: (() => Unit) => Unit
  ): Unit =
    val pass = f.sup.runPlannedDuckLakeInit(inTerm = () => true).start.unsafeRunSync()
    try body(() => pass.joinWithNever.timeout(10.seconds).unsafeRunSync())
    finally
      latches.foreach(_.countDown())
      pass.cancel.timeout(10.seconds).unsafeRunSync()

  it should "keep a database's pools held when its init finished for an earlier row, and init " +
    "the current row in the same pass" in {
      val f    = new InitPassFixture
      val keyX = PoolKey("acme", "acme_x", "px")
      val x    = f.lake("x")
      f.sup.createPool(keyX, RoleDistribution(0, 0, 1)).unsafeRunSync()
      val v1        = x.dataPath
      val v2        = "/data/acme_x_v2"
      val releaseV1 = new java.util.concurrent.CountDownLatch(1)
      val releaseV2 = new java.util.concurrent.CountDownLatch(1)
      f.heldPaths.put(v1, releaseV1)
      f.heldPaths.put(v2, releaseV2)
      f.paths.clear() // the create's own init
      f.sup.planDuckLakeInit().unsafeRunSync()
      f.sup.plannedDuckLakeInitForTest shouldBe List(x.id)

      withPass(f, releaseV1, releaseV2) { awaitPass =>
        awaitThat("v1's init to be held")(f.enteredPaths.contains(v1))
        movePath(f, x, v2)
        releaseV1.countDown() // v1's init succeeds, for a row that has moved
        awaitThat("v2's init to be held")(f.enteredPaths.contains(v2))
        // v1's success was dropped: the database is still owed an init and its pool held.
        f.sup.plannedDuckLakeInitForTest shouldBe List(x.id)
        f.sup.reconcilePartition(_ => false).waiting.map(_._1) shouldBe List(keyX)
        val held = f.backend.startsOf(keyX)
        f.sup.reconcile().unsafeRunSync()
        f.backend.startsOf(keyX) shouldBe held
        releaseV2.countDown()
        awaitPass()
      }

      f.paths.toArray.toList shouldBe List(v1, v2)
      f.sup.plannedDuckLakeInitForTest shouldBe Nil
      val before = f.backend.startsOf(keyX)
      f.sup.reconcile().unsafeRunSync()
      f.backend.startsOf(keyX) should be > before
      // v2's init is the one recorded: a later plan owes nothing.
      f.sup.planDuckLakeInit().unsafeRunSync()
      f.sup.plannedDuckLakeInitForTest shouldBe Nil
    }

  it should "not block the current row when an init for an earlier row is refused" in {
    val f    = new InitPassFixture
    val keyX = PoolKey("acme", "acme_x", "px")
    val x    = f.lake("x")
    f.sup.createPool(keyX, RoleDistribution(0, 0, 1)).unsafeRunSync()
    val v1        = x.dataPath
    val v2        = "/data/acme_x_v2"
    val releaseV1 = new java.util.concurrent.CountDownLatch(1)
    val releaseV2 = new java.util.concurrent.CountDownLatch(1)
    f.heldPaths.put(v1, releaseV1)
    f.heldPaths.put(v2, releaseV2)
    f.failingPaths.put(
      v1,
      DuckLakeInitializer.EncryptionMismatchException("acme_x: catalog encrypted, row not")
    )
    f.paths.clear()
    f.sup.planDuckLakeInit().unsafeRunSync()

    withPass(f, releaseV1, releaseV2) { awaitPass =>
      awaitThat("v1's init to be held")(f.enteredPaths.contains(v1))
      movePath(f, x, v2)
      releaseV1.countDown() // v1's init is refused, for a row that has moved
      awaitThat("v2's init to be held")(f.enteredPaths.contains(v2))
      // Before v2's init ends: v1's refusal recorded nothing for the row.
      f.sup.isDataPathBlockedForTest(x.id) shouldBe false
      f.sup.isDuckLakeInitPendingForTest(x.id) shouldBe false
      f.sup.initFailureForTest(x.id) shouldBe None
      f.sup.plannedDuckLakeInitForTest shouldBe List(x.id)
      releaseV2.countDown()
      awaitPass()
    }

    f.paths.toArray.toList shouldBe List(v1, v2)
    f.sup.isDataPathBlockedForTest(x.id) shouldBe false
    f.sup.plannedDuckLakeInitForTest shouldBe Nil
    val before = f.backend.startsOf(keyX)
    f.sup.reconcile().unsafeRunSync()
    f.backend.startsOf(keyX) should be > before
  }

  it should "keep a row that keeps changing held until an init of its current row has run" in {
    val f    = new InitPassFixture
    val keyX = PoolKey("acme", "acme_x", "px")
    val x    = f.lake("x")
    f.sup.createPool(keyX, RoleDistribution(0, 0, 1)).unsafeRunSync()
    val v1        = x.dataPath
    val v2        = "/data/acme_x_v2"
    val v3        = "/data/acme_x_v3"
    val releaseV1 = new java.util.concurrent.CountDownLatch(1)
    val releaseV2 = new java.util.concurrent.CountDownLatch(1)
    val releaseV3 = new java.util.concurrent.CountDownLatch(1)
    f.heldPaths.put(v1, releaseV1)
    f.heldPaths.put(v2, releaseV2)
    f.heldPaths.put(v3, releaseV3)
    f.paths.clear()
    f.sup.planDuckLakeInit().unsafeRunSync()

    withPass(f, releaseV1, releaseV2, releaseV3) { awaitPass =>
      awaitThat("v1's init to be held")(f.enteredPaths.contains(v1))
      movePath(f, x, v2)
      releaseV1.countDown()
      awaitThat("v2's init to be held")(f.enteredPaths.contains(v2))
      movePath(f, x.copy(dataPath = v2), v3)
      releaseV2.countDown() // v2's init succeeds, for a row that has moved again
      awaitThat("v3's init to be held")(f.enteredPaths.contains(v3))
      // Neither earlier init released the database: its pool is still held.
      f.sup.plannedDuckLakeInitForTest shouldBe List(x.id)
      f.sup.isDuckLakeInitPendingForTest(x.id) shouldBe false
      f.sup.reconcilePartition(_ => false).waiting.map(_._1) shouldBe List(keyX)
      val held = f.backend.startsOf(keyX)
      f.sup.reconcile().unsafeRunSync()
      f.backend.startsOf(keyX) shouldBe held
      releaseV3.countDown()
      awaitPass()
    }

    f.paths.toArray.toList shouldBe List(v1, v2, v3)
    f.sup.plannedDuckLakeInitForTest shouldBe Nil
    f.sup.isDuckLakeInitPendingForTest(x.id) shouldBe false
    val before = f.backend.startsOf(keyX)
    f.sup.reconcile().unsafeRunSync()
    f.backend.startsOf(keyX) should be > before
    f.sup.planDuckLakeInit().unsafeRunSync()
    f.sup.plannedDuckLakeInitForTest shouldBe Nil
  }

  it should "record neither a lock timeout nor a failure of an init for an earlier row" in {
    val stale = List[(String, String => Throwable)](
      "a lock timeout" -> (db => lockTimeout(db)),
      "a failure"      -> (_ => new java.sql.SQLException("connection refused"))
    )
    stale.foreach { case (what, error) =>
      withClue(s"$what: ") {
        val f    = new InitPassFixture
        val keyX = PoolKey("acme", "acme_x", "px")
        val x    = f.lake("x")
        f.sup.createPool(keyX, RoleDistribution(0, 0, 1)).unsafeRunSync()
        val v1        = x.dataPath
        val v2        = "/data/acme_x_v2"
        val releaseV1 = new java.util.concurrent.CountDownLatch(1)
        val releaseV2 = new java.util.concurrent.CountDownLatch(1)
        f.heldPaths.put(v1, releaseV1)
        f.heldPaths.put(v2, releaseV2)
        f.failingPaths.put(v1, error("acme_x"))
        f.paths.clear()
        f.sup.planDuckLakeInit().unsafeRunSync()

        withPass(f, releaseV1, releaseV2) { awaitPass =>
          awaitThat("v1's init to be held")(f.enteredPaths.contains(v1))
          movePath(f, x, v2)
          releaseV1.countDown() // v1's init ends badly, for a row that has moved
          awaitThat("v2's init to be held")(f.enteredPaths.contains(v2))
          // Before v2's init ends: v1's outcome recorded nothing for the row.
          f.sup.isDuckLakeInitPendingForTest(x.id) shouldBe false
          f.sup.initFailureForTest(x.id) shouldBe None
          f.sup.isDataPathBlockedForTest(x.id) shouldBe false
          f.sup.plannedDuckLakeInitForTest shouldBe List(x.id)
          releaseV2.countDown()
          awaitPass()
        }

        f.paths.toArray.toList shouldBe List(v1, v2)
        f.sup.isDuckLakeInitPendingForTest(x.id) shouldBe false
        f.sup.initFailureForTest(x.id) shouldBe None
        f.sup.plannedDuckLakeInitForTest shouldBe Nil
        f.sup.planDuckLakeInit().unsafeRunSync()
        f.sup.plannedDuckLakeInitForTest shouldBe Nil
      }
    }
  }

  it should "attempt a row that changes as its init's outcome is recorded, in the same pass" in {
    val f    = new InitPassFixture
    val keyX = PoolKey("acme", "acme_x", "px")
    val x    = f.lake("x")
    f.sup.createPool(keyX, RoleDistribution(0, 0, 1)).unsafeRunSync()
    val v1 = x.dataPath
    val v2 = "/data/acme_x_v2"
    f.paths.clear()
    f.sup.planDuckLakeInit().unsafeRunSync()
    // Once v1's success is recorded, before the plan moves, the row moves to v2.
    f.sup.afterInitRecordForTest =
      id => if id == x.id && f.paths.toArray.toList == List(v1) then movePath(f, x, v2)
    try f.sup.runPlannedDuckLakeInit(inTerm = () => true).timeout(10.seconds).unsafeRunSync()
    finally f.sup.afterInitRecordForTest = _ => ()

    f.paths.toArray.toList shouldBe List(v1, v2)
    f.sup.plannedDuckLakeInitForTest shouldBe Nil
    f.sup.planDuckLakeInit().unsafeRunSync()
    f.sup.plannedDuckLakeInitForTest shouldBe Nil
  }

  it should "keep a database planned and its pools held when recording its init's outcome " +
    "throws" in {
      val f    = new InitPassFixture
      val keyX = PoolKey("acme", "acme_x", "px")
      val x    = f.lake("x")
      f.sup.createPool(keyX, RoleDistribution(0, 0, 1)).unsafeRunSync()
      val v1 = x.dataPath
      f.paths.clear()
      f.sup.planDuckLakeInit().unsafeRunSync()
      f.sup.afterInitRecordForTest = _ => throw new IllegalStateException("the record failed")
      val failed =
        try
          f.sup
            .runPlannedDuckLakeInit(inTerm = () => true)
            .timeout(10.seconds)
            .attempt
            .unsafeRunSync()
        finally f.sup.afterInitRecordForTest = _ => ()
      failed.left.map(_.getMessage) shouldBe Left("the record failed")
      f.sup.plannedDuckLakeInitForTest shouldBe List(x.id)
      f.sup.reconcilePartition(_ => false).waiting.map(_._1) shouldBe List(keyX)
      // The leader duties run the pass again on their next tick.
      f.sup.runPlannedDuckLakeInit(inTerm = () => true).timeout(10.seconds).unsafeRunSync()
      f.paths.toArray.toList shouldBe List(v1, v1)
      f.sup.plannedDuckLakeInitForTest shouldBe Nil
      f.sup.reconcilePartition(_ => false).waiting shouldBe Nil
    }

  "retryPendingDuckLakeInit" should "hold a row while its retry runs, and retry its current row " +
    "in the same call when the retry ran for an earlier row" in {
      val f    = new InitPassFixture
      val keyX = PoolKey("acme", "acme_x", "px")
      val x    = f.lake("x")
      f.sup.createPool(keyX, RoleDistribution(0, 0, 1)).unsafeRunSync()
      val v1 = x.dataPath
      val v2 = "/data/acme_x_v2"
      f.failingPaths.put(v1, lockTimeout("acme_x"))
      f.sup.ensureDuckLakeInitialized().unsafeRunSync()
      f.sup.isDuckLakeInitPendingForTest(x.id) shouldBe true
      f.sup.plannedDuckLakeInitForTest shouldBe Nil
      f.failingPaths.remove(v1)
      val releaseV1 = new java.util.concurrent.CountDownLatch(1)
      val releaseV2 = new java.util.concurrent.CountDownLatch(1)
      f.heldPaths.put(v1, releaseV1)
      f.heldPaths.put(v2, releaseV2)
      f.paths.clear()

      val retry = IO
        .blocking(f.sup.retryPendingDuckLakeInitAt(System.currentTimeMillis(), () => true))
        .start
        .unsafeRunSync()
      try
        awaitThat("v1's retry to be held")(f.enteredPaths.contains(v1))
        // While its retry runs, the database's pools are held.
        f.sup.reconcilePartition(_ => false).waiting.map(_._1) shouldBe List(keyX)
        movePath(f, x, v2)
        releaseV1.countDown() // v1's retry succeeds, for a row that has moved
        awaitThat("v2's retry to be held, in the same call")(f.enteredPaths.contains(v2))
        f.sup.isDuckLakeInitPendingForTest(x.id) shouldBe true
        f.sup.reconcilePartition(_ => false).waiting.map(_._1) shouldBe List(keyX)
        val held = f.backend.startsOf(keyX)
        f.sup.reconcile().unsafeRunSync()
        f.backend.startsOf(keyX) shouldBe held
        releaseV2.countDown()
        retry.joinWithNever.timeout(10.seconds).unsafeRunSync()
      finally
        releaseV1.countDown()
        releaseV2.countDown()
        retry.cancel.timeout(10.seconds).unsafeRunSync()

      f.paths.toArray.toList shouldBe List(v1, v2)
      f.sup.isDuckLakeInitPendingForTest(x.id) shouldBe false
      f.sup.reconcilePartition(_ => false).waiting shouldBe Nil
      val before = f.backend.startsOf(keyX)
      f.sup.reconcile().unsafeRunSync()
      f.backend.startsOf(keyX) should be > before
    }

  it should "keep holding a row whose retry's record throws, and retry it on the next call" in {
    val f    = new InitPassFixture
    val keyX = PoolKey("acme", "acme_x", "px")
    val x    = f.lake("x")
    f.sup.createPool(keyX, RoleDistribution(0, 0, 1)).unsafeRunSync()
    val v1 = x.dataPath
    f.failingPaths.put(v1, lockTimeout("acme_x"))
    f.sup.ensureDuckLakeInitialized().unsafeRunSync()
    f.failingPaths.remove(v1)
    f.paths.clear()
    f.sup.afterInitRecordForTest = _ => throw new IllegalStateException("the record failed")
    val failed =
      try scala.util.Try(f.sup.retryPendingDuckLakeInitAt(System.currentTimeMillis(), () => true))
      finally f.sup.afterInitRecordForTest = _ => ()
    failed.failed.map(_.getMessage).toOption shouldBe Some("the record failed")
    f.sup.reconcilePartition(_ => false).waiting.map(_._1) shouldBe List(keyX)
    f.sup.retryPendingDuckLakeInitAt(System.currentTimeMillis(), () => true)
    f.paths.toArray.toList shouldBe List(v1, v1)
    f.sup.isDuckLakeInitPendingForTest(x.id) shouldBe false
    f.sup.reconcilePartition(_ => false).waiting shouldBe Nil
  }

  it should "drop the pending or failed init of a row the init no longer serves, without " +
    "running it" in {
      val owed = List[(String, Throwable)](
        "a lock timeout" -> lockTimeout("acme_x"),
        "a failure"      -> new java.sql.SQLException("connection refused")
      )
      owed.foreach { case (what, error) =>
        withClue(s"$what: ") {
          val f  = new InitPassFixture
          val x  = f.lake("x")
          val v1 = x.dataPath
          f.failingPaths.put(v1, error)
          f.sup.ensureDuckLakeInitialized().unsafeRunSync()
          val owes =
            f.sup.isDuckLakeInitPendingForTest(x.id) || f.sup.initFailureForTest(x.id).isDefined
          owes shouldBe true
          f.failingPaths.remove(v1)
          // Its local data path is blocked once local files are off: no init may run for it.
          f.backend.allowsLocal = false
          f.paths.clear()
          f.sup.retryPendingDuckLakeInitAt(Long.MaxValue, () => true)
          f.paths.toArray.toList shouldBe Nil
          f.sup.isDuckLakeInitPendingForTest(x.id) shouldBe false
          f.sup.initFailureForTest(x.id) shouldBe None
          f.sup.retryPendingDuckLakeInitAt(Long.MaxValue, () => true)
          f.paths.toArray.toList shouldBe Nil
        }
      }
    }

  it should "keep a row held while an earlier term's retry still runs, the next term's planned " +
    "init leaving the database to that retry without waiting for it" in {
      val f    = new InitPassFixture
      val keyX = PoolKey("acme", "acme_x", "px")
      val x    = f.lake("x")
      f.sup.createPool(keyX, RoleDistribution(0, 0, 1)).unsafeRunSync()
      val v1 = x.dataPath
      val v2 = "/data/acme_x_v2"
      f.failingPaths.put(v1, lockTimeout("acme_x"))
      f.sup.ensureDuckLakeInitialized().unsafeRunSync()
      f.sup.isDuckLakeInitPendingForTest(x.id) shouldBe true
      f.failingPaths.remove(v1)
      val releaseRetry = new java.util.concurrent.CountDownLatch(1)
      f.heldPaths.put(v1, releaseRetry)
      f.paths.clear()

      // Term 1's retry starts on v1 and is held there.
      val retry = IO
        .blocking(f.sup.retryPendingDuckLakeInitAt(System.currentTimeMillis(), () => true))
        .start
        .unsafeRunSync()
      try
        awaitThat("the retry's v1 init to be held")(f.enteredPaths.contains(v1))
        // Only the retry's call waits: an init of v1 that starts now finishes at once.
        f.heldPaths.remove(v1)
        // The replica leads again: term 2 plans the database and runs its pass.
        f.sup.planDuckLakeInit().unsafeRunSync()
        f.sup.plannedDuckLakeInitForTest shouldBe List(x.id)
        withPass(f, releaseRetry) { awaitPass =>
          // The pass ends without waiting for the retry and without an init of its own.
          awaitPass()
          f.sup.plannedDuckLakeInitForTest shouldBe Nil
          f.paths.toArray.toList shouldBe List(v1)
          f.sup.reconcilePartition(_ => false).waiting.map(_._1) shouldBe List(keyX)
          // A peer moves the row while the retry still runs for v1.
          movePath(f, x, v2)
          // No init of v2 has run: the database's pools stay held.
          f.sup.reconcilePartition(_ => false).waiting.map(_._1) shouldBe List(keyX)
          val held = f.backend.startsOf(keyX)
          f.sup.reconcile().unsafeRunSync()
          f.backend.startsOf(keyX) shouldBe held
          releaseRetry.countDown()
          retry.joinWithNever.timeout(10.seconds).unsafeRunSync()
        }
      finally
        releaseRetry.countDown()
        retry.cancel.timeout(10.seconds).unsafeRunSync()

      // The retry ran again with the current row.
      f.paths.toArray.toList shouldBe List(v1, v2)
      f.sup.plannedDuckLakeInitForTest shouldBe Nil
      f.sup.isDuckLakeInitPendingForTest(x.id) shouldBe false
      f.sup.reconcilePartition(_ => false).waiting shouldBe Nil
      val before = f.backend.startsOf(keyX)
      f.sup.reconcile().unsafeRunSync()
      f.backend.startsOf(keyX) should be > before
    }

  it should "run no init of a changed row once its gate closes, and leave it owed to the next " +
    "call its gate opens" in {
      val f    = new InitPassFixture
      val keyX = PoolKey("acme", "acme_x", "px")
      val x    = f.lake("x")
      f.sup.createPool(keyX, RoleDistribution(0, 0, 1)).unsafeRunSync()
      val v1 = x.dataPath
      val v2 = "/data/acme_x_v2"
      f.failingPaths.put(v1, lockTimeout("acme_x"))
      f.sup.ensureDuckLakeInitialized().unsafeRunSync()
      f.failingPaths.remove(v1)
      val releaseV1 = new java.util.concurrent.CountDownLatch(1)
      f.heldPaths.put(v1, releaseV1)
      f.paths.clear()
      val leads = new java.util.concurrent.atomic.AtomicBoolean(true)

      val retry = IO
        .blocking(f.sup.retryPendingDuckLakeInitAt(System.currentTimeMillis(), () => leads.get))
        .start
        .unsafeRunSync()
      try
        awaitThat("v1's retry to be held")(f.enteredPaths.contains(v1))
        movePath(f, x, v2)
        leads.set(false) // the replica loses the lead while v1's init runs
        releaseV1.countDown()
        retry.joinWithNever.timeout(10.seconds).unsafeRunSync()
      finally
        releaseV1.countDown()
        retry.cancel.timeout(10.seconds).unsafeRunSync()

      // No init of v2 as a follower; what is owed stays: the hold and the pending mark.
      f.paths.toArray.toList shouldBe List(v1)
      f.sup.isDuckLakeInitPendingForTest(x.id) shouldBe true
      f.sup.reconcilePartition(_ => false).waiting.map(_._1) shouldBe List(keyX)
      // A closed gate starts nothing on a later call either.
      f.sup.retryPendingDuckLakeInitAt(System.currentTimeMillis(), () => leads.get)
      f.paths.toArray.toList shouldBe List(v1)
      // The next call its gate opens runs the current row.
      leads.set(true)
      f.sup.retryPendingDuckLakeInitAt(System.currentTimeMillis(), () => leads.get)
      f.paths.toArray.toList shouldBe List(v1, v2)
      f.sup.isDuckLakeInitPendingForTest(x.id) shouldBe false
      f.sup.reconcilePartition(_ => false).waiting shouldBe Nil
    }

  it should "hold a database whose planned init finds a retry holding its attempt lock, even " +
    "once that retry has settled, until the next retry has run" in {
      val f    = new InitPassFixture
      val keyX = PoolKey("acme", "acme_x", "px")
      val x    = f.lake("x")
      f.sup.createPool(keyX, RoleDistribution(0, 0, 1)).unsafeRunSync()
      val v1 = x.dataPath
      f.failingPaths.put(v1, lockTimeout("acme_x"))
      f.sup.ensureDuckLakeInitialized().unsafeRunSync()
      f.failingPaths.remove(v1)
      val releaseRetry = new java.util.concurrent.CountDownLatch(1)
      f.heldPaths.put(v1, releaseRetry)
      f.paths.clear()
      val threads = java.lang.management.ManagementFactory.getThreadMXBean
      val pass    = new java.util.concurrent.atomic.AtomicReference[Thread]()
      // In the retry's settle step (it holds the attempt lock and the row lock), the term's pass
      // starts; it finds the attempt lock taken and waits for the row lock, which the step releases
      // only after the retry's own hold is gone.
      f.sup.afterInitRecordForTest = _ =>
        f.sup.afterInitRecordForTest = _ => ()
        val t = new Thread(() =>
          f.sup.runPlannedDuckLakeInit(inTerm = () => true).timeout(10.seconds).unsafeRunSync()
        )
        pass.set(t)
        t.start()
        val me                   = Thread.currentThread().getId
        val deadlineNs           = System.nanoTime() + 10_000_000_000L
        def blockedOnMe: Boolean =
          threads
            .getThreadInfo(threads.getAllThreadIds)
            .exists(i =>
              i != null && i.getThreadState == Thread.State.BLOCKED && i.getLockOwnerId == me
            )
        while !blockedOnMe && System.nanoTime() < deadlineNs do Thread.sleep(2)
        withClue("waited 10 s for the pass to wait for the row lock: ")(blockedOnMe shouldBe true)
      // A reconcile pass reading between the pass's two writes still finds the pool held.
      val betweenWrites =
        new java.util.concurrent.atomic.AtomicReference[Option[List[PoolKey]]](None)
      f.sup.betweenHoldAndDequeueForTest =
        _ => betweenWrites.set(Some(f.sup.reconcilePartition(_ => false).waiting.map(_._1)))

      val retry = IO
        .blocking(f.sup.retryPendingDuckLakeInitAt(System.currentTimeMillis(), () => true))
        .start
        .unsafeRunSync()
      try
        awaitThat("the retry's v1 init to be held")(f.enteredPaths.contains(v1))
        f.sup.planDuckLakeInit().unsafeRunSync()
        f.sup.plannedDuckLakeInitForTest shouldBe List(x.id)
        releaseRetry.countDown()
        retry.joinWithNever.timeout(10.seconds).unsafeRunSync()
        Option(pass.get).foreach(_.join(10000))
      finally
        f.sup.afterInitRecordForTest = _ => ()
        f.sup.betweenHoldAndDequeueForTest = _ => ()
        releaseRetry.countDown()
        retry.cancel.timeout(10.seconds).unsafeRunSync()

      Option(pass.get).exists(_.isAlive) shouldBe false
      betweenWrites.get shouldBe Some(List(keyX))
      // The pass ran no init, left the plan and held the database for a retry.
      f.paths.toArray.toList shouldBe List(v1)
      f.sup.plannedDuckLakeInitForTest shouldBe Nil
      f.sup.reconcilePartition(_ => false).waiting.map(_._1) shouldBe List(keyX)
      // The next retry initializes the current row and releases the pools.
      f.sup.retryPendingDuckLakeInitAt(System.currentTimeMillis(), () => true)
      f.paths.toArray.toList shouldBe List(v1, v1)
      f.sup.reconcilePartition(_ => false).waiting shouldBe Nil
    }

  it should "read its gate again once it holds the database's attempt lock" in {
    val f    = new InitPassFixture
    val keyX = PoolKey("acme", "acme_x", "px")
    val x    = f.lake("x")
    f.sup.createPool(keyX, RoleDistribution(0, 0, 1)).unsafeRunSync()
    val v1 = x.dataPath
    f.failingPaths.put(v1, lockTimeout("acme_x"))
    f.sup.ensureDuckLakeInitialized().unsafeRunSync()
    f.failingPaths.remove(v1)
    val releaseFirst = new java.util.concurrent.CountDownLatch(1)
    f.heldPaths.put(v1, releaseFirst)
    f.paths.clear()
    val leads = new java.util.concurrent.atomic.AtomicBoolean(true)

    // A first retry holds the attempt lock, its init of v1 held.
    val first = IO
      .blocking(f.sup.retryPendingDuckLakeInitAt(System.currentTimeMillis(), () => true))
      .start
      .unsafeRunSync()
    val second = new java.util.concurrent.atomic.AtomicReference[
      cats.effect.FiberIO[Unit]
    ]()
    try
      awaitThat("the first retry's v1 init to be held")(f.enteredPaths.contains(v1))
      // A second retry, its gate open, waits for that lock.
      second.set(
        IO.blocking(f.sup.retryPendingDuckLakeInitAt(System.currentTimeMillis(), () => leads.get))
          .start
          .unsafeRunSync()
      )
      awaitThat("the second retry to wait for the attempt lock")(
        f.sup.initAttemptWaitingForTest(x.id)
      )
      leads.set(false) // the replica loses the lead while the second retry waits
      releaseFirst.countDown()
      first.joinWithNever.timeout(10.seconds).unsafeRunSync()
      second.get.joinWithNever.timeout(10.seconds).unsafeRunSync()
    finally
      releaseFirst.countDown()
      first.cancel.timeout(10.seconds).unsafeRunSync()
      Option(second.get).foreach(_.cancel.timeout(10.seconds).unsafeRunSync())

    // Only the first retry's init ran.
    f.paths.toArray.toList shouldBe List(v1)
  }

  it should "read its gate again right before the init, after waiting for the row lock" in {
    val f    = new InitPassFixture
    val keyX = PoolKey("acme", "acme_x", "px")
    val x    = f.lake("x")
    f.sup.createPool(keyX, RoleDistribution(0, 0, 1)).unsafeRunSync()
    val v1 = x.dataPath
    f.failingPaths.put(v1, lockTimeout("acme_x"))
    f.sup.ensureDuckLakeInitialized().unsafeRunSync()
    f.failingPaths.remove(v1)
    f.paths.clear()
    val leads   = new java.util.concurrent.atomic.AtomicBoolean(true)
    val locked  = new java.util.concurrent.CountDownLatch(1)
    val unlock  = new java.util.concurrent.CountDownLatch(1)
    val threads = java.lang.management.ManagementFactory.getThreadMXBean
    // The test holds the row lock, as a row change would.
    val holder = new Thread(() =>
      f.sup.withTenantDbRowLockForTest {
        locked.countDown()
        unlock.await(30, java.util.concurrent.TimeUnit.SECONDS)
        ()
      }
    )
    holder.start()
    locked.await(10, java.util.concurrent.TimeUnit.SECONDS) shouldBe true
    val retry = IO
      .blocking(f.sup.retryPendingDuckLakeInitAt(System.currentTimeMillis(), () => leads.get))
      .start
      .unsafeRunSync()
    try
      awaitThat("the retry to wait for the row lock")(
        threads
          .getThreadInfo(threads.getAllThreadIds)
          .exists(i =>
            i != null && i.getThreadState == Thread.State.BLOCKED &&
              i.getLockOwnerId == holder.getId
          )
      )
      leads.set(false) // the replica loses the lead while the retry waits
      unlock.countDown()
      retry.joinWithNever.timeout(10.seconds).unsafeRunSync()
    finally
      unlock.countDown()
      retry.cancel.timeout(10.seconds).unsafeRunSync()
      holder.join(10000)

    // No init as a follower; the database stays owed and held for the next open tick.
    f.paths.toArray.toList shouldBe Nil
    f.sup.isDuckLakeInitPendingForTest(x.id) shouldBe true
    f.sup.reconcilePartition(_ => false).waiting.map(_._1) shouldBe List(keyX)
    leads.set(true)
    f.sup.retryPendingDuckLakeInitAt(System.currentTimeMillis(), () => leads.get)
    f.paths.toArray.toList shouldBe List(v1)
    f.sup.reconcilePartition(_ => false).waiting shouldBe Nil
  }

  "The planned DuckLake init pass" should
    "read its term again right before the init, after waiting for the row lock" in {
      val f    = new InitPassFixture
      val keyX = PoolKey("acme", "acme_x", "px")
      val x    = f.lake("x")
      f.sup.createPool(keyX, RoleDistribution(0, 0, 1)).unsafeRunSync()
      f.sup.planDuckLakeInit().unsafeRunSync()
      f.sup.plannedDuckLakeInitForTest shouldBe List(x.id)
      f.paths.clear()
      val inTerm  = new java.util.concurrent.atomic.AtomicBoolean(true)
      val locked  = new java.util.concurrent.CountDownLatch(1)
      val unlock  = new java.util.concurrent.CountDownLatch(1)
      val threads = java.lang.management.ManagementFactory.getThreadMXBean
      // The test holds the row lock, as a row change would.
      val holder = new Thread(() =>
        f.sup.withTenantDbRowLockForTest {
          locked.countDown()
          unlock.await(30, java.util.concurrent.TimeUnit.SECONDS)
          ()
        }
      )
      holder.start()
      locked.await(10, java.util.concurrent.TimeUnit.SECONDS) shouldBe true
      val pass = f.sup.runPlannedDuckLakeInit(inTerm = () => inTerm.get).start.unsafeRunSync()
      try
        awaitThat("the pass to wait for the row lock")(
          threads
            .getThreadInfo(threads.getAllThreadIds)
            .exists(i =>
              i != null && i.getThreadState == Thread.State.BLOCKED &&
                i.getLockOwnerId == holder.getId
            )
        )
        inTerm.set(false) // the term ends while the pass waits
        unlock.countDown()
        pass.joinWithNever.timeout(10.seconds).unsafeRunSync()
      finally
        unlock.countDown()
        pass.cancel.timeout(10.seconds).unsafeRunSync()
        holder.join(10000)

      // No init after the term ended; the database stays planned and its pool held.
      f.paths.toArray.toList shouldBe Nil
      f.sup.plannedDuckLakeInitForTest shouldBe List(x.id)
      f.sup.reconcilePartition(_ => false).waiting.map(_._1) shouldBe List(keyX)
      // The next term's pass inits it.
      f.sup.runPlannedDuckLakeInit(inTerm = () => true).unsafeRunSync()
      f.paths.toArray.toList shouldBe List(x.dataPath)
      f.sup.plannedDuckLakeInitForTest shouldBe Nil
    }

  "updateTenantDb" should
    "keep the block an init of its own new row records once the row is written" in {
      val f    = new InitPassFixture
      val keyX = PoolKey("acme", "acme_x", "px")
      val x    = f.lake("x")
      f.sup.createPool(keyX, RoleDistribution(0, 0, 1)).unsafeRunSync()
      f.sup.planDuckLakeInit().unsafeRunSync()
      f.sup.plannedDuckLakeInitForTest shouldBe List(x.id)
      // Every init of x is refused for good; the first one (the row's v1) is held.
      val releaseV1 = new java.util.concurrent.CountDownLatch(1)
      f.held.put("acme_x", releaseV1)
      f.failing.put(
        "acme_x",
        DuckLakeInitializer.EncryptionMismatchException("acme_x: catalog encrypted, row not")
      )
      val atSeam       = new java.util.concurrent.CountDownLatch(1)
      val resumeUpdate = new java.util.concurrent.CountDownLatch(1)
      f.sup.afterUpdateRowWriteForTest = id =>
        if id == x.id then
          atSeam.countDown()
          resumeUpdate.await(30, java.util.concurrent.TimeUnit.SECONDS)
          ()

      val pass = f.sup.runPlannedDuckLakeInit(inTerm = () => true).start.unsafeRunSync()
      val upd  = new java.util.concurrent.atomic.AtomicReference[
        cats.effect.FiberIO[Either[SupervisorError, TenantDbUpdateResult]]
      ](null)
      try
        awaitThat("v1's init to be held")(f.entered.contains("acme_x"))
        // A node-affecting update writes v2 and stops right after the row write.
        upd.set(
          f.sup
            .updateTenantDb(
              "acme",
              "acme_x",
              TenantDbPatch(
                metastore = Some(x.metastore.updated("catalogAlias", "lake_x")),
                writerTrusted = true
              )
            )
            .start
            .unsafeRunSync()
        )
        atSeam.await(10, java.util.concurrent.TimeUnit.SECONDS) shouldBe true
        // v1's init ends for a row that changed (dropped); the pass inits v2, which is refused.
        releaseV1.countDown()
        pass.joinWithNever.timeout(10.seconds).unsafeRunSync()
        f.sup.isDataPathBlockedForTest(x.id) shouldBe true
        f.sup.plannedDuckLakeInitForTest shouldBe Nil
        resumeUpdate.countDown()
        upd.get.joinWithNever.timeout(10.seconds).unsafeRunSync().isRight shouldBe true
      finally
        f.sup.afterUpdateRowWriteForTest = _ => ()
        releaseV1.countDown()
        resumeUpdate.countDown()
        pass.cancel.timeout(10.seconds).unsafeRunSync()
        Option(upd.get).foreach(_.cancel.timeout(10.seconds).unsafeRunSync())

      // The current row's block stands, and a reconcile pass starts none of its pool's nodes.
      f.sup.isDataPathBlockedForTest(x.id) shouldBe true
      f.backend.liveIds = Some(Set.empty) // every node reads dead: reconcile would respawn
      val before = f.backend.startsOf(keyX)
      f.sup.reconcile().unsafeRunSync()
      f.backend.startsOf(keyX) shouldBe before
    }

  it should "keep two identical updates from clearing the block an init of their row recorded" in {
    val f    = new InitPassFixture
    val keyX = PoolKey("acme", "acme_x", "px")
    val x    = f.lake("x")
    f.sup.createPool(keyX, RoleDistribution(0, 0, 1)).unsafeRunSync()
    f.sup.planDuckLakeInit().unsafeRunSync()
    f.sup.plannedDuckLakeInitForTest shouldBe List(x.id)
    // Every init of x is refused for good; the first one (the row's v1) is held.
    val releaseV1 = new java.util.concurrent.CountDownLatch(1)
    f.held.put("acme_x", releaseV1)
    f.failing.put(
      "acme_x",
      DuckLakeInitializer.EncryptionMismatchException("acme_x: catalog encrypted, row not")
    )
    // The first update to reach the row write (B) stops there; it read v1.
    val first   = new java.util.concurrent.atomic.AtomicBoolean(true)
    val atSeam  = new java.util.concurrent.CountDownLatch(1)
    val resumeB = new java.util.concurrent.CountDownLatch(1)
    f.sup.beforeUpdateRowWriteForTest = id =>
      if id == x.id && first.getAndSet(false) then
        atSeam.countDown()
        resumeB.await(30, java.util.concurrent.TimeUnit.SECONDS)
        ()
    val patch = TenantDbPatch(
      metastore = Some(x.metastore.updated("catalogAlias", "lake_x")),
      writerTrusted = true
    )

    val pass = f.sup.runPlannedDuckLakeInit(inTerm = () => true).start.unsafeRunSync()
    val updB = new java.util.concurrent.atomic.AtomicReference[
      cats.effect.FiberIO[Either[SupervisorError, TenantDbUpdateResult]]
    ](null)
    try
      awaitThat("v1's init to be held")(f.entered.contains("acme_x"))
      updB.set(f.sup.updateTenantDb("acme", "acme_x", patch).start.unsafeRunSync())
      atSeam.await(10, java.util.concurrent.TimeUnit.SECONDS) shouldBe true
      // A, the identical update, publishes v2 in full.
      f.sup.updateTenantDb("acme", "acme_x", patch).unsafeRunSync().isRight shouldBe true
      // v1's init ends for a row that changed (dropped); the pass inits v2, which is refused.
      releaseV1.countDown()
      pass.joinWithNever.timeout(10.seconds).unsafeRunSync()
      f.sup.isDataPathBlockedForTest(x.id) shouldBe true
      f.sup.plannedDuckLakeInitForTest shouldBe Nil
      // B writes the very row v2's init was refused for.
      resumeB.countDown()
      updB.get.joinWithNever.timeout(10.seconds).unsafeRunSync().isRight shouldBe true
    finally
      f.sup.beforeUpdateRowWriteForTest = _ => ()
      releaseV1.countDown()
      resumeB.countDown()
      pass.cancel.timeout(10.seconds).unsafeRunSync()
      Option(updB.get).foreach(_.cancel.timeout(10.seconds).unsafeRunSync())

    f.sup.isDataPathBlockedForTest(x.id) shouldBe true
    f.backend.liveIds = Some(Set.empty) // every node reads dead: reconcile would respawn
    val before = f.backend.startsOf(keyX)
    f.sup.reconcile().unsafeRunSync()
    f.backend.startsOf(keyX) shouldBe before
  }

  "createTenantDb" should "keep the pending mark of its lock-timed-out init from a retry" in {
    val enteredUpsert = new java.util.concurrent.CountDownLatch(1)
    val releaseUpsert = new java.util.concurrent.CountDownLatch(1)
    val armed         = new java.util.concurrent.atomic.AtomicBoolean(false)
    val store         = new InMemoryControlPlaneStore():
      override def upsertTenantDb(td: TenantDb): Unit =
        if armed.get && td.name == "acme_y" then
          enteredUpsert.countDown()
          releaseUpsert.await(30, java.util.concurrent.TimeUnit.SECONDS)
        super.upsertTenantDb(td)
    val timingOut = new java.util.concurrent.atomic.AtomicBoolean(true)
    val calls     = new Calls()
    val sup       = new PoolSupervisor(
      new CapturingBackend,
      new NodeLoadTracker,
      store,
      defaultMetastore = sparseDefaults,
      duckLakeInitializer = (m, _, _) =>
        val db = m.getOrElse("dbName", "")
        calls.add(db)
        if db == "acme_y" && timingOut.get then throw lockTimeout("acme_y")
    )
    sup.createTenant(Tenant("acme")).unsafeRunSync()
    armed.set(true)
    val create = IO
      .blocking(
        sup
          .createTenantDb(
            "acme",
            "y",
            TenantDbKind.DuckLake,
            Map.empty,
            "/data/acme_y",
            writerTrusted = true
          )
          .unsafeRunSync()
      )
      .start
      .unsafeRunSync()
    val y =
      try
        enteredUpsert.await(10, java.util.concurrent.TimeUnit.SECONDS) shouldBe true
        // A retry while the create writes its row to the store.
        sup.retryPendingDuckLakeInitAt(System.currentTimeMillis(), () => true)
        releaseUpsert.countDown()
        create.joinWithNever.timeout(10.seconds).unsafeRunSync().toOption.get
      finally
        releaseUpsert.countDown()
        create.cancel.timeout(10.seconds).unsafeRunSync()

    sup.isDuckLakeInitPendingForTest(y.id) shouldBe true
    // The next retry runs the init of the created row.
    timingOut.set(false)
    calls.clear()
    sup.retryPendingDuckLakeInitAt(System.currentTimeMillis(), () => true)
    calls.toArray.toList shouldBe List("acme_y")
    sup.isDuckLakeInitPendingForTest(y.id) shouldBe false
  }

  it should
    "record its timed-out init when the managed prefix write fails after the row is committed" in {
      val store = new InMemoryControlPlaneStore():
        override def insertManagedPrefix(
            id: String,
            tenant: String,
            tenantDbName: String,
            prefix: String,
            createdAt: java.time.Instant
        ): Unit = throw new RuntimeException("managed prefix write failed")
      val timingOut = new java.util.concurrent.atomic.AtomicBoolean(true)
      val calls     = new java.util.concurrent.atomic.AtomicInteger
      val sup       = new PoolSupervisor(
        fakeBackend(),
        new NodeLoadTracker,
        store,
        defaultMetastore = Map.empty,
        dbAdmin = new RecordingDbAdmin,
        managedStore = Some(managedCfg()),
        duckLakeInitializer = (_, _, _) =>
          calls.incrementAndGet()
          if timingOut.get then throw lockTimeout("acme_sales")
      )
      sup.createTenant(Tenant("acme")).unsafeRunSync()
      val out = sup
        .createTenantDb(
          "acme",
          "sales",
          TenantDbKind.DuckLake,
          managedMeta,
          dataPath = "",
          managedStorage = true,
          writerTrusted = true
        )
        .attempt
        .unsafeRunSync()
      // The create answers the prefix write's error, but the row was committed.
      out.swap.toOption.map(_.getMessage) shouldBe Some("managed prefix write failed")
      val td = sup.findTenantDb("acme", "acme_sales").get
      sup.isDuckLakeInitPendingForTest(td.id) shouldBe true
      // The next open retry runs the init.
      timingOut.set(false)
      calls.set(0)
      sup.retryPendingDuckLakeInitAt(System.currentTimeMillis(), () => true)
      calls.get shouldBe 1
      sup.isDuckLakeInitPendingForTest(td.id) shouldBe false
    }

  "metastoreDefaults" should "expose the raw configured defaults" in {
    sparseFixture().metastoreDefaults shouldBe sparseDefaults
  }

  // ---------- Managed object storage (createTenantDb / deleteTenantDb) ----------

  private def managedCfg(): ai.starlake.quack.ManagedObjectStoreConfig =
    ai.starlake.quack.ManagedObjectStoreConfig(
      enabled = true,
      bucket = "qod-managed",
      accessKeyId = "AK",
      secretAccessKey = "SK"
    )

  /** Managed creates go through the DuckLake arm, so they need the RecordingDbAdmin stub the other
    * DuckLake create tests use; the DuckLake pre-init itself fails against the fake metastore and
    * falls through to the swallow-and-retry arm, exactly as in those tests.
    */
  private def supManaged(
      cfg: Option[ai.starlake.quack.ManagedObjectStoreConfig]
  ): (PoolSupervisor, InMemoryControlPlaneStore) =
    val st  = new InMemoryControlPlaneStore()
    val sup = new PoolSupervisor(
      fakeBackend(),
      new NodeLoadTracker,
      st,
      defaultMetastore = Map.empty,
      dbAdmin = new RecordingDbAdmin,
      managedStore = cfg
    )
    (sup, st)

  private val managedMeta = Map(
    "pgHost"     -> "h",
    "pgPort"     -> "0",
    "pgUser"     -> "u",
    "pgPassword" -> "s",
    "dbName"     -> "ignored",
    "schemaName" -> "main"
  )

  "PoolSupervisor.createTenantDb (managed)" should "resolve an id-keyed managed dataPath and fill objectStore from config" in:
    val (sup, st) = supManaged(Some(managedCfg()))
    sup.createTenant(Tenant("acme")).unsafeRunSync()
    val td = sup
      .createTenantDb(
        "acme",
        "sales",
        TenantDbKind.DuckLake,
        managedMeta,
        dataPath = "",
        managedStorage = true,
        writerTrusted = true
      )
      .unsafeRunSync()
      .toOption
      .get
    td.dataPath should fullyMatch regex "s3://qod-managed/acme_sales-[0-9a-f]{8}/"
    td.dataPath shouldBe s"s3://qod-managed/acme_sales-${td.id.stripPrefix("td-").take(8)}/"
    td.objectStore("s3_access_key_id") shouldBe "AK"
    td.objectStore("s3_secret_access_key") shouldBe "SK"
    td.objectStore("s3_region") shouldBe "us-east-1"
    td.objectStore("s3_url_style") shouldBe "path"
    td.objectStore.contains("s3_endpoint") shouldBe false
    val row = st.managedPrefix(td.id)
    row shouldBe defined
    row.get.tenant shouldBe "acme"
    row.get.tenantDbName shouldBe "acme_sales"
    row.get.prefix shouldBe td.dataPath
    row.get.deletedAt shouldBe None

  it should "refuse managed create when unconfigured" in:
    val (sup, st) = supManaged(None)
    sup.createTenant(Tenant("acme")).unsafeRunSync()
    val out = sup
      .createTenantDb(
        "acme",
        "sales",
        TenantDbKind.DuckLake,
        managedMeta,
        dataPath = "",
        managedStorage = true,
        writerTrusted = true
      )
      .unsafeRunSync()
    out.swap.toOption.get shouldBe a[SupervisorError.InvalidArgument]
    out.swap.toOption.get.message should include("QOD_MANAGED_STORE_ENABLED")
    sup.listTenantDbsByTenant("acme") shouldBe empty

  it should "refuse managed create when the config block is disabled" in:
    val (sup, _) = supManaged(Some(managedCfg().copy(enabled = false)))
    sup.createTenant(Tenant("acme")).unsafeRunSync()
    val out = sup
      .createTenantDb(
        "acme",
        "sales",
        TenantDbKind.DuckLake,
        managedMeta,
        dataPath = "",
        managedStorage = true,
        writerTrusted = true
      )
      .unsafeRunSync()
    out.swap.toOption.get shouldBe a[SupervisorError.InvalidArgument]

  it should "give a recreated database a fresh prefix" in:
    val (sup, st) = supManaged(Some(managedCfg()))
    sup.createTenant(Tenant("acme")).unsafeRunSync()
    val first = sup
      .createTenantDb(
        "acme",
        "sales",
        TenantDbKind.DuckLake,
        managedMeta,
        dataPath = "",
        managedStorage = true,
        writerTrusted = true
      )
      .unsafeRunSync()
      .toOption
      .get
    sup.deleteTenantDb("acme", "acme_sales").unsafeRunSync() shouldBe Right(())
    val second = sup
      .createTenantDb(
        "acme",
        "sales",
        TenantDbKind.DuckLake,
        managedMeta,
        dataPath = "",
        managedStorage = true,
        writerTrusted = true
      )
      .unsafeRunSync()
      .toOption
      .get
    second.id should not be first.id
    second.dataPath should not be first.dataPath
    st.managedPrefix(first.id).get.deletedAt shouldBe defined
    st.managedPrefix(second.id).get.deletedAt shouldBe None

  "PoolSupervisor.deleteTenantDb (managed)" should "stamp eligibility per retainDays and immediately with the purge flag" in:
    val (sup, st) = supManaged(Some(managedCfg()))
    sup.createTenant(Tenant("acme")).unsafeRunSync()
    val first = sup
      .createTenantDb(
        "acme",
        "sales",
        TenantDbKind.DuckLake,
        managedMeta,
        dataPath = "",
        managedStorage = true,
        writerTrusted = true
      )
      .unsafeRunSync()
      .toOption
      .get
    sup.deleteTenantDb("acme", "acme_sales").unsafeRunSync() shouldBe Right(())
    val retained = st.managedPrefix(first.id).get
    val deleted  = retained.deletedAt.get
    retained.purgeEligibleAt.get shouldBe deleted.plus(7, java.time.temporal.ChronoUnit.DAYS)
    retained.purgedAt shouldBe None

    val second = sup
      .createTenantDb(
        "acme",
        "sales",
        TenantDbKind.DuckLake,
        managedMeta,
        dataPath = "",
        managedStorage = true,
        writerTrusted = true
      )
      .unsafeRunSync()
      .toOption
      .get
    sup
      .deleteTenantDb("acme", "acme_sales", purgeManagedData = true)
      .unsafeRunSync() shouldBe Right(())
    val purged = st.managedPrefix(second.id).get
    purged.purgeEligibleAt.get shouldBe purged.deletedAt.get
    // The first incarnation's window is untouched by the second's immediate purge.
    st.managedPrefix(first.id).get.purgeEligibleAt.get shouldBe
      deleted.plus(7, java.time.temporal.ChronoUnit.DAYS)

  it should "leave a BYO database alone when purgeManagedData is set" in:
    val (sup, st) = supManaged(Some(managedCfg()))
    sup.createTenant(Tenant("acme")).unsafeRunSync()
    val td = sup
      .createTenantDb(
        "acme",
        "byo",
        TenantDbKind.DuckLake,
        managedMeta,
        dataPath = "/data/acme_byo",
        writerTrusted = true
      )
      .unsafeRunSync()
      .toOption
      .get
    st.managedPrefix(td.id) shouldBe None
    sup
      .deleteTenantDb("acme", "acme_byo", purgeManagedData = true)
      .unsafeRunSync() shouldBe Right(())
    st.managedPrefix(td.id) shouldBe None

  "PoolSupervisor.deleteTenant (managed)" should "stamp deletedAt and purgeEligibleAt on the managed prefix row during the cascade delete" in:
    // deleteTenant's per-tenant-db loop calls stampManagedPrefixDeleted itself (it does not
    // route through deleteTenantDb) -- pin that the cascade leaves the same tombstone behind
    // so a managed prefix is never stranded un-eligible for purge.
    val (sup, st) = supManaged(Some(managedCfg()))
    sup.createTenant(Tenant("acme")).unsafeRunSync()
    val td = sup
      .createTenantDb(
        "acme",
        "sales",
        TenantDbKind.DuckLake,
        managedMeta,
        dataPath = "",
        managedStorage = true,
        writerTrusted = true
      )
      .unsafeRunSync()
      .toOption
      .get
    sup.deleteTenant("acme").unsafeRunSync() shouldBe Right(())
    val row     = st.managedPrefix(td.id).get
    val deleted = row.deletedAt.get
    row.purgeEligibleAt.get shouldBe deleted.plus(7, java.time.temporal.ChronoUnit.DAYS)

  "PoolSupervisor.deleteTenantDb" should "invoke DbAdmin.dropDatabase after the row is gone" in:
    val (sup, admin) = supWithAdmin()
    sup.createTenant(Tenant("tpch")).unsafeRunSync()
    sup
      .createTenantDb(
        "tpch",
        "tpch1",
        TenantDbKind.DuckLake,
        adminRowMeta,
        "/data/tpch_tpch1",
        writerTrusted = true
      )
      .unsafeRunSync()
    sup.deleteTenantDb("tpch", "tpch_tpch1").unsafeRunSync() shouldBe Right(())
    admin.dropped.toList shouldBe List("tpch_tpch1")
    sup.listTenantDbsByTenant("tpch") shouldBe empty

  it should "refuse the delete when a pool still points at the tenant-db" in:
    val (sup, admin) = supWithAdmin()
    sup.createTenant(Tenant("acme")).unsafeRunSync()
    sup
      .createTenantDb("acme", "default", TenantDbKind.InMemory, Map.empty, "", writerTrusted = true)
      .unsafeRunSync()
    sup.createPool(key, RoleDistribution(0, 0, 1)).unsafeRunSync()
    val out = sup.deleteTenantDb("acme", "acme_default").unsafeRunSync()
    out.swap.toOption.get shouldBe a[SupervisorError.Conflict]
    out.swap.toOption.get.message should include("stop them first")
    admin.dropped.toList shouldBe Nil

  it should "refuse the delete (Conflict, not a store exception) when a stray pool row exists only in the store, not yet in memory" in:
    // A DB-only stray pool row is a crash orphan or a peer replica's fresh pool the
    // LISTEN/NOTIFY hasn't propagated yet. Before this fix the guard read only the in-memory
    // poolRows cache, missed it, and store.deleteTenantDb(td.id) blew up on the
    // qodstate_pool.tenant_db_id FK RESTRICT -- a bodyless 500 instead of an honest 409.
    val (sup, admin, st) = {
      val admin = new RecordingDbAdmin
      val st    = new InMemoryControlPlaneStore()
      val sup   = new PoolSupervisor(
        fakeBackend(),
        new NodeLoadTracker,
        st,
        defaultMetastore = Map.empty,
        dbAdmin = admin
      )
      sup.createTenant(Tenant("acme")).unsafeRunSync()
      sup
        .createTenantDb(
          "acme",
          "default",
          TenantDbKind.InMemory,
          Map.empty,
          "",
          writerTrusted = true
        )
        .unsafeRunSync()
      (sup, admin, st)
    }
    val td = st.snapshot().tenantDbs.head
    // Seed the stray pool row directly via the store -- never through sup.createPool, so the
    // in-memory poolRows cache never sees it.
    st.upsertPool(
      ai.starlake.quack.model.Pool(
        id = "stray-pool-id",
        tenantId = td.tenantId,
        tenantDbId = td.id,
        name = "stray",
        size = 1,
        distribution = RoleDistribution(0, 0, 1)
      )
    )

    val out = sup.deleteTenantDb("acme", "acme_default").unsafeRunSync()
    out shouldBe a[Left[_, _]]
    out.swap.toOption.get shouldBe a[SupervisorError.Conflict]
    out.swap.toOption.get.message should include("stop them first")
    admin.dropped.toList shouldBe Nil
    // Row untouched: no FK exception was raised or swallowed.
    st.snapshot().tenantDbs.map(_.id) should contain(td.id)

  it should "still delete when there are no pools at all (happy path unaffected)" in:
    val (sup, admin) = supWithAdmin()
    sup.createTenant(Tenant("acme")).unsafeRunSync()
    sup
      .createTenantDb(
        "acme",
        "default",
        TenantDbKind.DuckLake,
        adminRowMeta,
        "/data/acme_default",
        writerTrusted = true
      )
      .unsafeRunSync()
    sup.deleteTenantDb("acme", "acme_default").unsafeRunSync() shouldBe Right(())
    admin.dropped.toList shouldBe List("acme_default")

  // ---------- Per-tenant-db metastore + dataPath ----------

  "PoolSupervisor.createPool" should "pass the tenant-db's metastore into the NodeSpec" in:
    val (sup, backend) = freshSupervisorWithBackend()
    sup.createTenant(Tenant("acme")).unsafeRunSync()
    sup
      .createTenantDb(
        "acme",
        "default",
        TenantDbKind.DuckDbFile,
        Map(
          "pgHost"     -> "tenant-host",
          "pgPort"     -> "5432",
          "shared"     -> "tenant-val",
          "dbName"     -> "acme_default",
          "schemaName" -> "main"
        ),
        dataPath = "/data/acme_default",
        writerTrusted = true
      )
      .unsafeRunSync()
    sup.createPool(key, RoleDistribution(0, 0, 1)).unsafeRunSync()
    val spec = backend.specs.head
    spec.metastore("pgHost") shouldBe "tenant-host"
    spec.metastore("pgPort") shouldBe "5432"
    spec.metastore("shared") shouldBe "tenant-val"
    // Backend-seam pin for the backend-overlay fix: the dataPath the
    // CapturingBackend actually receives on NodeSpec.metastore must be the
    // tenant-db's own field, not something a backend-level defaults overlay
    // could have swapped in or resurrected.
    spec.metastore("dataPath") shouldBe "/data/acme_default"

  "PoolSupervisor.effectiveMetastoreFor" should "return the tenant-db's dataPath when multiple tenant-dbs coexist" in:
    val sup = new PoolSupervisor(
      new CapturingBackend,
      new NodeLoadTracker,
      new InMemoryControlPlaneStore(),
      defaultMetastore = Map("dataPath" -> "/data/global")
    )
    sup.createTenant(Tenant("eu")).unsafeRunSync()
    sup.createTenant(Tenant("us")).unsafeRunSync()
    sup
      .createTenantDb(
        "eu",
        "default",
        TenantDbKind.DuckDbFile,
        Map("dataPath" -> "/data/eu-west", "dbName" -> "eu_default", "schemaName" -> "main"),
        "/data/eu-west",
        writerTrusted = true
      )
      .unsafeRunSync()
    sup
      .createTenantDb(
        "us",
        "default",
        TenantDbKind.DuckDbFile,
        Map("dataPath" -> "s3://us-east-data/", "dbName" -> "us_default", "schemaName" -> "main"),
        "s3://us-east-data/",
        writerTrusted = true
      )
      .unsafeRunSync()
    sup.effectiveMetastoreFor("eu", "eu_default")("dataPath") shouldBe "/data/eu-west"
    sup.effectiveMetastoreFor("us", "us_default")("dataPath") shouldBe "s3://us-east-data/"

  /** Supervisor whose store already carries `(tenant acme, tenant-db)`, hydrated through
    * `restore()`. Needed for the tenant-db shapes `createTenantDb`'s validator refuses at the REST
    * boundary (a duckdb-file row with no dataPath at all, a memory row carrying an explicit
    * metastore) but that DO reach the in-memory cache via manifest import, config import, or a
    * legacy persisted row.
    */
  private def supWithSeededTenantDb(
      defaults: Map[String, String],
      kind: TenantDbKind,
      metastore: Map[String, String],
      dataPath: String,
      tdName: String = "acme_default"
  ): (PoolSupervisor, CapturingBackend) =
    val st      = new InMemoryControlPlaneStore()
    val backend = new CapturingBackend
    val sup     = new PoolSupervisor(
      backend,
      new NodeLoadTracker,
      st,
      defaultMetastore = defaults
    )
    st.upsertTenant(Tenant("acme", "acme"))
    st.upsertTenantDb(
      ai.starlake.quack.model.TenantDb(
        id = "td-seed",
        tenantId = "acme",
        name = tdName,
        kind = kind,
        metastore = metastore,
        dataPath = dataPath
      )
    )
    sup.restore()
    (sup, backend)

  /** Manager default: a DuckLake DIRECTORY plus the bootstrap tenant-db's own naming. Inheriting
    * any of it into a duckdb-file / memory tenant-db is the bug the cases below pin.
    */
  private val bugDefaults: Map[String, String] =
    Map("dataPath" -> "./ducklake/tpch", "dbName" -> "tpch", "schemaName" -> "main")

  it should "honor the duckdb-file tenant-db's dataPath FIELD instead of the default directory" in:
    // Regression: the ATTACH in spawn-quack-node.sh's duckdb-file branch expects a .duckdb FILE.
    // Inheriting the manager default (a DuckLake directory) made every node fail with
    // "Is a directory" and never acquire its catalog.
    val sup = new PoolSupervisor(
      new CapturingBackend,
      new NodeLoadTracker,
      new InMemoryControlPlaneStore(),
      defaultMetastore = bugDefaults
    )
    sup.createTenant(Tenant("acme")).unsafeRunSync()
    sup
      .createTenantDb(
        "acme",
        "default",
        TenantDbKind.DuckDbFile,
        Map("dbName" -> "acme_default", "schemaName" -> "main"),
        dataPath = "/data/acme_default.duckdb",
        writerTrusted = true
      )
      .unsafeRunSync()
    val eff = sup.effectiveMetastoreFor("acme", "acme_default")
    eff("dataPath") shouldBe "/data/acme_default.duckdb"
    eff("dbName") shouldBe "acme_default"
    eff("schemaName") shouldBe "main"

  it should "default a duckdb-file tenant-db's dbName to the tenant-db name, not the default" in:
    val (sup, _) = supWithSeededTenantDb(
      bugDefaults,
      TenantDbKind.DuckDbFile,
      metastore = Map("schemaName" -> "main"),
      dataPath = "/data/acme_default.duckdb"
    )
    val eff = sup.effectiveMetastoreFor("acme", "acme_default")
    eff("dbName") shouldBe "acme_default"
    eff("dataPath") shouldBe "/data/acme_default.duckdb"

  it should "drop dataPath entirely for a duckdb-file tenant-db with no path anywhere" in:
    val (sup, _) = supWithSeededTenantDb(
      bugDefaults,
      TenantDbKind.DuckDbFile,
      metastore = Map("schemaName" -> "main"),
      dataPath = ""
    )
    val eff = sup.effectiveMetastoreFor("acme", "acme_default")
    eff.contains("dataPath") shouldBe false
    eff("dbName") shouldBe "acme_default"

  it should "let an explicit metastore dataPath/dbName win for a duckdb-file tenant-db" in:
    val (sup, _) = supWithSeededTenantDb(
      bugDefaults,
      TenantDbKind.DuckDbFile,
      metastore = Map(
        "dataPath"   -> "/explicit/file.duckdb",
        "dbName"     -> "explicit_db",
        "schemaName" -> "main"
      ),
      dataPath = ""
    )
    val eff = sup.effectiveMetastoreFor("acme", "acme_default")
    eff("dataPath") shouldBe "/explicit/file.duckdb"
    eff("dbName") shouldBe "explicit_db"

  it should "carry a memory tenant-db's dataPath through as the object-store scope" in:
    // A `memory` database of views over remote parquet needs ObjectStoreSecret's SCOPE, which
    // PoolSupervisor reads from the EFFECTIVE metastore's dataPath. Dropping it here left the
    // node with no CREATE SECRET and every remote read failing.
    val (sup, _) = supWithSeededTenantDb(
      bugDefaults,
      TenantDbKind.InMemory,
      metastore = Map.empty,
      dataPath = "s3://bucket/sales/"
    )
    val eff = sup.effectiveMetastoreFor("acme", "acme_default")
    eff("dataPath") shouldBe "s3://bucket/sales/"
    eff("dbName") shouldBe "memory"

  it should "still drop dataPath for a memory tenant-db that has none" in:
    val (sup, _) = supWithSeededTenantDb(
      bugDefaults,
      TenantDbKind.InMemory,
      metastore = Map.empty,
      dataPath = ""
    )
    val eff = sup.effectiveMetastoreFor("acme", "acme_default")
    eff.contains("dataPath") shouldBe false
    eff("dbName") shouldBe "memory"

  it should "resolve a memory tenant-db to the built-in `memory` catalog with no dataPath" in:
    // Regression: inheriting the default dbName made Main's health probe run
    // `CREATE SCHEMA IF NOT EXISTS tpch.main` on a node that only has the `memory` catalog,
    // so the probe failed on every tick and the node stayed permanently unroutable.
    val sup = new PoolSupervisor(
      new CapturingBackend,
      new NodeLoadTracker,
      new InMemoryControlPlaneStore(),
      defaultMetastore = bugDefaults
    )
    sup.createTenant(Tenant("legacy")).unsafeRunSync()
    sup
      .createTenantDb(
        "legacy",
        "default",
        TenantDbKind.InMemory,
        Map.empty,
        "",
        writerTrusted = true
      )
      .unsafeRunSync()
    val eff = sup.effectiveMetastoreFor("legacy", "legacy_default")
    eff.contains("dataPath") shouldBe false
    eff("dbName") shouldBe "memory"
    eff("schemaName") shouldBe "main"

  it should "let an explicit metastore dbName win for a memory tenant-db, still without dataPath" in:
    // A metastore-map "dataPath" entry alone (no row-level dataPath field) still doesn't leak:
    // only the tenant-db row's own dataPath is the object-store scope (see the InMemory arm of
    // effectiveMetastoreFor); this pins that the metastore map is never consulted for it.
    val (sup, _) = supWithSeededTenantDb(
      bugDefaults,
      TenantDbKind.InMemory,
      metastore = Map("dbName" -> "explicit_mem", "dataPath" -> "/ignored"),
      dataPath = ""
    )
    val eff = sup.effectiveMetastoreFor("acme", "acme_default")
    eff("dbName") shouldBe "explicit_mem"
    eff.contains("dataPath") shouldBe false

  it should "leave the DuckLake derivation untouched (sibling dataPath + composed dbName)" in:
    val (sup, _) = supWithSeededTenantDb(
      bugDefaults,
      TenantDbKind.DuckLake,
      metastore = Map(
        "pgHost"     -> "h",
        "pgPort"     -> "5432",
        "pgUser"     -> "u",
        "pgPassword" -> "s",
        "schemaName" -> "main"
      ),
      dataPath = ""
    )
    val eff = sup.effectiveMetastoreFor("acme", "acme_default")
    eff("dbName") shouldBe "acme_default"
    eff("dataPath") shouldBe "./ducklake/acme_default"

  it should "keep honoring an explicit DuckLake dataPath field" in:
    val (sup, _) = supWithSeededTenantDb(
      bugDefaults,
      TenantDbKind.DuckLake,
      metastore = Map(
        "pgHost"     -> "h",
        "pgPort"     -> "5432",
        "pgUser"     -> "u",
        "pgPassword" -> "s",
        "schemaName" -> "main"
      ),
      dataPath = "s3://bucket/acme_default"
    )
    sup.effectiveMetastoreFor("acme", "acme_default")("dataPath") shouldBe
      "s3://bucket/acme_default"

  // ---------- Backend seam: the residual metastore shape actually reaches NodeSpec ----------
  //
  // The tests above pin `effectiveMetastoreFor`'s output directly. The bug this fixes lived one
  // layer further out: both QuackBackend impls re-overlaid `defaultMetastore` on top of
  // `spec.metastore` inside `start()`, which could resurrect a key `effectiveMetastoreFor`
  // deliberately dropped before the backend ever saw it. These cases go through `createPool` so
  // `CapturingBackend.specs` records exactly what a real backend's `start(spec)` would receive.

  it should "carry NO dataPath key on the captured NodeSpec for a seeded pathless duckdb-file tenant-db" in:
    val (sup, backend) = supWithSeededTenantDb(
      bugDefaults,
      TenantDbKind.DuckDbFile,
      metastore = Map("schemaName" -> "main"),
      dataPath = ""
    )
    sup.createPool(key, RoleDistribution(0, 0, 1)).unsafeRunSync()
    val spec = backend.specs.head
    spec.metastore.contains("dataPath") shouldBe false
    spec.metastore("dbName") shouldBe "acme_default"

  it should "let the tenant-db's dataPath FIELD win over its metastore map entry on the captured NodeSpec" in:
    // Minor 4a from review: td.dataPath and td.metastore("dataPath") both set, to DIFFERENT
    // values. effectiveMetastoreFor's DuckDbFile branch checks td.dataPath first, so the field
    // must be what reaches the backend, not the map entry.
    val (sup, backend) = supWithSeededTenantDb(
      bugDefaults,
      TenantDbKind.DuckDbFile,
      metastore =
        Map("dataPath" -> "/map/loses.duckdb", "dbName" -> "acme_default", "schemaName" -> "main"),
      dataPath = "/field/wins.duckdb"
    )
    sup.createPool(key, RoleDistribution(0, 0, 1)).unsafeRunSync()
    val spec = backend.specs.head
    spec.metastore("dataPath") shouldBe "/field/wins.duckdb"

  // ---------- NodeSpec.objectStoreSql (per-db object-store CREATE SECRET) ----------

  "PoolSupervisor.createPool" should "produce a node spec with objectStoreSql for a tenant-db with objectStore + s3 dataPath" in:
    val (sup, backend) = freshSupervisorWithBackend()
    sup.createTenant(Tenant("acme")).unsafeRunSync()
    sup
      .createTenantDb(
        "acme",
        "objstore",
        TenantDbKind.DuckDbFile,
        Map("dataPath" -> "s3://bucket/db", "dbName" -> "acme_objstore", "schemaName" -> "main"),
        dataPath = "s3://bucket/db",
        objectStore = Map(
          "s3_access_key_id"     -> "k",
          "s3_secret_access_key" -> "s",
          "s3_region"            -> "us-east-1"
        ),
        writerTrusted = true
      )
      .unsafeRunSync()
    val objKey = PoolKey("acme", "acme_objstore", "sales")
    sup.createPool(objKey, RoleDistribution(0, 0, 1)).unsafeRunSync()
    val spec = backend.specs.head
    spec.objectStoreSql should include("CREATE OR REPLACE SECRET qod_db_store")
    spec.objectStoreSql should include("SCOPE ['s3://bucket/db']")

  it should "produce an empty objectStoreSql for a tenant-db with no objectStore" in:
    val (sup, backend) = freshSupervisorWithBackend()
    sup.createTenant(Tenant("acme")).unsafeRunSync()
    sup
      .createTenantDb(
        "acme",
        "default",
        TenantDbKind.InMemory,
        Map.empty,
        dataPath = "",
        writerTrusted = true
      )
      .unsafeRunSync()
    sup.createPool(key, RoleDistribution(0, 0, 1)).unsafeRunSync()
    backend.specs.head.objectStoreSql shouldBe ""

  it should "produce a node spec with objectStoreSql for an InMemory tenant-db with objectStore + s3 dataPath" in:
    val (sup, backend) = freshSupervisorWithBackend()
    sup.createTenant(Tenant("acme")).unsafeRunSync()
    sup
      .createTenantDb(
        "acme",
        "objmem",
        TenantDbKind.InMemory,
        Map.empty,
        dataPath = "s3://bucket/mem/",
        objectStore = Map(
          "s3_access_key_id"     -> "k",
          "s3_secret_access_key" -> "s",
          "s3_region"            -> "us-east-1"
        ),
        writerTrusted = true
      )
      .unsafeRunSync()
    val memKey = PoolKey("acme", "acme_objmem", "sales")
    sup.createPool(memKey, RoleDistribution(0, 0, 1)).unsafeRunSync()
    val spec = backend.specs.head
    spec.objectStoreSql should include("CREATE OR REPLACE SECRET qod_db_store")
    spec.objectStoreSql should include("SCOPE ['s3://bucket/mem/', 's3://bucket/mem__br_']")

  // ---------- maintenanceNodeSpec: no-donor s3 fallback ----------

  "PoolSupervisor.maintenanceNodeSpec" should "author objectStoreSql from the tenant-db's own objectStore when no serving pool exists (no donor)" in:
    val (sup, _) = freshSupervisorWithBackend()
    sup.createTenant(Tenant("acme")).unsafeRunSync()
    sup
      .createTenantDb(
        "acme",
        "objmaint",
        TenantDbKind.DuckDbFile,
        Map("dataPath" -> "s3://bucket/db", "dbName" -> "acme_objmaint", "schemaName" -> "main"),
        dataPath = "s3://bucket/db",
        objectStore = Map(
          "s3_access_key_id"     -> "k",
          "s3_secret_access_key" -> "s",
          "s3_region"            -> "us-east-1"
        ),
        writerTrusted = true
      )
      .unsafeRunSync()
    // No createPool call: no serving pool of this tenant-db exists, so maintenanceNodeSpec must
    // fall back to td.objectStore (not Map.empty) for its s3 field.
    val spec = sup.maintenanceNodeSpec("acme", "acme_objmaint").get
    spec.objectStoreSql should include("CREATE OR REPLACE SECRET qod_db_store")
    spec.objectStoreSql should include("SECRET 's'")
    spec.objectStoreSql should include("SCOPE ['s3://bucket/db']")

  it should "name its node as a Kubernetes API server accepts, and so should a merge" in:
    val (sup, _) = freshSupervisorWithBackend()
    sup.createTenant(Tenant("acme")).unsafeRunSync()
    // The API server's rule for a Service name, and the composed tenant-db at its longest.
    val serviceName = "[a-z]([-a-z0-9]*[a-z0-9])?"
    List("my_db", "n" * 58).foreach { suffix =>
      sup
        .createTenantDb("acme", suffix, TenantDbKind.InMemory, Map.empty, "", writerTrusted = true)
        .unsafeRunSync()
      val db    = s"acme_$suffix"
      val maint = sup.maintenanceNodeSpec("acme", db).get.nodeId
      withClue(maint) {
        maint should fullyMatch regex serviceName
        maint.length should be <= 63
      }
      val merge =
        sup.mergeNodeSpec("acme", db, s"${db.take(50)}__br_ab12cd34", "/var/x/").get.nodeId
      withClue(merge) {
        merge should fullyMatch regex serviceName
        // `merge-`, the id8, `-`, a Long: neither name, so a propose has no limit of a branch's.
        merge.length should be <= 35
      }
    }

  // ---------- effectiveSetForUser: column policies ----------

  "effectiveSetForUser" should "include column policies attached to the user's roles" in:
    val store = new InMemoryControlPlaneStore()
    val sup   = new PoolSupervisor(fakeBackend(), new NodeLoadTracker, store)
    val t     = sup.createTenant(Tenant("acme")).unsafeRunSync().toOption.get
    // createRole registers the role in the rbacResolver so effectiveSetForUser can resolve it.
    val role = sup.createRole(t.id, "analyst").unsafeRunSync().toOption.get
    // Insert the user directly (createUser requires a UserStore; for this test we bypass it).
    val user = RbacUser(id = "u-cp1", tenant = Some(t.id), username = "alice", kind = "user")
    store.upsertUserIdentity(user)
    // addUserRole goes through the supervisor so the effective-set cache is cleared.
    sup.addUserRole(user.id, role.id).unsafeRunSync()
    store.insertColumnPolicy(
      RoleColumnPolicy(
        id = "cp-1",
        roleId = role.id,
        catalogName = "*",
        schemaName = "tpch1",
        tableName = "customer",
        columnName = "c_email",
        action = "mask",
        transformSql = Some("'***'")
      )
    )
    val eff = sup.effectiveSetForUser(user.id)
    eff.map(_.columnPolicies.map(_.columnName)) shouldBe Some(List("c_email"))

  it should "key the cache on the JWT claim sets, not their hash codes" in:
    val store = new InMemoryControlPlaneStore()
    val sup   = new PoolSupervisor(fakeBackend(), new NodeLoadTracker, store)
    val t     = sup.createTenant(Tenant("acme")).unsafeRunSync().toOption.get
    val role  = sup.createRole(t.id, "Aa").unsafeRunSync().toOption.get
    val user  = RbacUser(id = "u-hash", tenant = Some(t.id), username = "carol", kind = "user")
    store.upsertUserIdentity(user)
    // Java string hashes collide for "Aa" / "BB", so the two claim sets share a hashCode.
    Set("Aa").hashCode shouldBe Set("BB").hashCode
    sup.effectiveSetForUser(user.id, jwtRoles = Set("Aa")).get.roles.map(_.id) should contain(
      role.id
    )
    sup.effectiveSetForUser(user.id, jwtRoles = Set("BB")).get.roles shouldBe empty

  // ---------- column policy mutators + cache invalidation ----------

  it should "invalidate the EffectiveSet cache when a column policy is created" in:
    val store = new InMemoryControlPlaneStore()
    val sup   = new PoolSupervisor(fakeBackend(), new NodeLoadTracker, store)
    val t     = sup.createTenant(Tenant("acme")).unsafeRunSync().toOption.get
    val role  = sup.createRole(t.id, "analyst").unsafeRunSync().toOption.get
    val user  = RbacUser(id = "u-cp2", tenant = Some(t.id), username = "bob", kind = "user")
    store.upsertUserIdentity(user)
    sup.addUserRole(user.id, role.id).unsafeRunSync()

    // Warm the cache with no policies.
    sup.effectiveSetForUser(user.id).map(_.columnPolicies) shouldBe Some(Nil)

    // Create via the supervisor (the path that must invalidate the cache).
    val created = sup
      .createColumnPolicy(role.id, "*", "tpch1", "customer", "c_email", "mask", Some("'***'"))
      .unsafeRunSync()
    created shouldBe a[Right[?, ?]]

    // Without cache invalidation we would still see Nil; with it the new policy is visible.
    sup.effectiveSetForUser(user.id).map(_.columnPolicies.map(_.columnName)) shouldBe
      Some(List("c_email"))

  // ---------- policy create: a blank catalog, schema or table matches no table ----------

  it should "refuse a column or row policy whose catalog, schema or table is blank" in:
    val store = new InMemoryControlPlaneStore()
    val sup   = new PoolSupervisor(fakeBackend(), new NodeLoadTracker, store)
    val t     = sup.createTenant(Tenant("acme")).unsafeRunSync().toOption.get
    val role  = sup.createRole(t.id, "analyst").unsafeRunSync().toOption.get
    def refusal(out: Either[SupervisorError, ?]): String =
      out.swap.toOption.get match
        case SupervisorError.InvalidArgument(m) => m
        case other                              => fail(s"expected InvalidArgument, got $other")
    for (cat, sch, tbl, field) <- List(
        ("  ", "tpch1", "customer", "catalogName"),
        ("*", "", "customer", "schemaName"),
        ("*", "tpch1", " ", "tableName")
      )
    do
      refusal(
        sup
          .createColumnPolicy(role.id, cat, sch, tbl, "c_email", "mask", Some("'***'"))
          .unsafeRunSync()
      ) should include(field)
      refusal(
        sup
          .createRowPolicy(role.id, cat, sch, tbl, "p", RowPolicyCommand.All, Some("1 = 1"), None)
          .unsafeRunSync()
      ) should include(field)
    store.listColumnPolicies(role.id) shouldBe Nil
    store.listRowPolicies(role.id) shouldBe Nil
    // '*' stays the way to cover every one.
    sup
      .createRowPolicy(role.id, "*", "*", "*", "p", RowPolicyCommand.All, Some("1 = 1"), None)
      .unsafeRunSync() shouldBe a[Right[?, ?]]

  // ---------- row policy create: comment-carrying predicates rejected ----------

  it should "reject a comment-carrying predicate at createRowPolicy (reviewer's repro)" in:
    val store = new InMemoryControlPlaneStore()
    val sup   = new PoolSupervisor(fakeBackend(), new NodeLoadTracker, store)
    val t     = sup.createTenant(Tenant("acme")).unsafeRunSync().toOption.get
    val role  = sup.createRole(t.id, "analyst").unsafeRunSync().toOption.get
    val out   = sup
      .createRowPolicy(
        role.id,
        "*",
        "tpch1",
        "customer",
        "p",
        RowPolicyCommand.All,
        Some("tenant = ${tenantId} -- scope to caller"),
        None
      )
      .unsafeRunSync()
    out shouldBe a[Left[?, ?]]
    out.swap.toOption.get shouldBe a[SupervisorError.InvalidArgument]

  // ---------- restore() propagates deletions (HA peer-delete convergence) ----------

  "restore()" should "drop a pool whose rows a peer deleted directly in the store" in:
    val store = new InMemoryControlPlaneStore()
    val sup   = new PoolSupervisor(fakeBackend(), new NodeLoadTracker, store)
    sup.createTenant(Tenant("acme")).unsafeRunSync()
    sup
      .createTenantDb(
        "acme",
        "default",
        TenantDbKind.InMemory,
        Map.empty,
        dataPath = "",
        writerTrusted = true
      )
      .unsafeRunSync()
    val poolKey = PoolKey("acme", "acme_default", "sales")
    sup.createPool(poolKey, RoleDistribution(0, 0, 1)).unsafeRunSync()
    sup.get(poolKey).isDefined shouldBe true

    // Simulate a peer's delete: remove the pool's node rows then the pool row
    // straight through the store (FK RESTRICT requires nodes first).
    val pid = sup.poolId(poolKey).get
    store.listNodes(pid).foreach(n => store.deleteNode(n.nodeId))
    store.deletePool(pid)

    sup.restore()
    sup.get(poolKey) shouldBe None
    sup.list().map(_.key) should not contain poolKey

  it should "fire onPoolTeardown so followers clear placement state on a peer-driven pool delete" in:
    val store   = new InMemoryControlPlaneStore()
    val cleared = scala.collection.mutable.ListBuffer.empty[PoolKey]
    val sup     = new PoolSupervisor(
      fakeBackend(),
      new NodeLoadTracker,
      store,
      onPoolTeardown = k => cleared += k
    )
    sup.createTenant(Tenant("acme")).unsafeRunSync()
    sup
      .createTenantDb(
        "acme",
        "default",
        TenantDbKind.InMemory,
        Map.empty,
        dataPath = "",
        writerTrusted = true
      )
      .unsafeRunSync()
    val poolKey = PoolKey("acme", "acme_default", "sales")
    sup.createPool(poolKey, RoleDistribution(0, 0, 1)).unsafeRunSync()

    // A boot-style restore() with nothing removed must fire nothing.
    sup.restore()
    cleared.toList shouldBe Nil

    // Peer deletes the pool straight through the store (nodes first for FK RESTRICT).
    val pid = sup.poolId(poolKey).get
    store.listNodes(pid).foreach(n => store.deleteNode(n.nodeId))
    store.deletePool(pid)

    sup.restore()
    cleared.toList should contain(poolKey)
    sup.get(poolKey) shouldBe None

  it should "drop a tenant a peer deleted directly in the store" in:
    val store = new InMemoryControlPlaneStore()
    val sup   = new PoolSupervisor(fakeBackend(), new NodeLoadTracker, store)
    sup.createTenant(Tenant("acme")).unsafeRunSync()
    sup.createTenant(Tenant("ghost")).unsafeRunSync()
    sup.getTenantById("ghost").isDefined shouldBe true

    // Peer deletes the childless tenant directly in the store.
    store.deleteTenant("ghost")

    sup.restore()
    sup.getTenantById("ghost") shouldBe None
    sup.listTenants().map(_.id) should not contain "ghost"

  "restore" should "seed operator quarantine flags into the load tracker" in:
    val store   = new InMemoryControlPlaneStore()
    val tracker = new NodeLoadTracker
    val sup     = new PoolSupervisor(fakeBackend(), tracker, store)
    sup.createTenant(Tenant("acme")).unsafeRunSync()
    sup
      .createTenantDb(
        "acme",
        "default",
        TenantDbKind.InMemory,
        Map.empty,
        dataPath = "",
        writerTrusted = true
      )
      .unsafeRunSync()
    val poolKey = PoolKey("acme", "acme_default", "sales")
    sup.createPool(poolKey, RoleDistribution(0, 0, 1)).unsafeRunSync()
    val nodeId = sup.get(poolKey).get.nodes.head.nodeId
    store.setNodeQuarantined(nodeId, true)
    sup.restore()
    tracker.snapshot(nodeId).quarantined shouldBe true
    store.setNodeQuarantined(nodeId, false)
    sup.restore()
    tracker.snapshot(nodeId).quarantined shouldBe false

  it should "read a node a peer moved as not checked, keeping its quarantine and its load" in:
    val store   = new InMemoryControlPlaneStore()
    val tracker = new NodeLoadTracker
    val sup     = new PoolSupervisor(fakeBackend(), tracker, store)
    sup.createTenant(Tenant("acme")).unsafeRunSync()
    sup
      .createTenantDb(
        "acme",
        "default",
        TenantDbKind.InMemory,
        Map.empty,
        dataPath = "",
        writerTrusted = true
      )
      .unsafeRunSync()
    val poolKey = PoolKey("acme", "acme_default", "sales")
    sup.createPool(poolKey, RoleDistribution(0, 0, 1)).unsafeRunSync()
    val node = sup.get(poolKey).get.nodes.head
    store.setNodeQuarantined(node.nodeId, true)
    tracker.probed(
      node,
      2L,
      Some(NodeUnhealthy.unreachable("127.0.0.1", 1)),
      listedAt = tracker.mark(),
      enforcing = None
    )
    tracker.onStart(node.nodeId)

    val elsewhere =
      node.copy(host = "10.0.0.9", port = node.port + 1, startedAt = node.startedAt.plusSeconds(60))
    store.upsertNode(elsewhere, sup.poolId(poolKey).get)
    sup.restore()

    val after = sup.snapshot(poolKey).get.loadOf(node.nodeId)
    after.routable shouldBe false
    after.unhealthy.map(_.code) shouldBe Some("not_checked")
    after.lastProbeAtMs shouldBe None
    after.quarantined shouldBe true
    after.inFlight shouldBe 1
    // Once this replica's probe answers for the new process, it is what routing reads.
    tracker.probed(elsewhere, 3L, None, listedAt = tracker.mark(), enforcing = Some(true))
    sup.snapshot(poolKey).get.loadOf(node.nodeId).healthy shouldBe true

  it should "keep the tracker entry of a node whose placement did not change" in:
    val store   = new InMemoryControlPlaneStore()
    val tracker = new NodeLoadTracker
    val sup     = new PoolSupervisor(fakeBackend(), tracker, store)
    sup.createTenant(Tenant("acme")).unsafeRunSync()
    sup
      .createTenantDb(
        "acme",
        "default",
        TenantDbKind.InMemory,
        Map.empty,
        dataPath = "",
        writerTrusted = true
      )
      .unsafeRunSync()
    val poolKey = PoolKey("acme", "acme_default", "sales")
    sup.createPool(poolKey, RoleDistribution(0, 0, 1)).unsafeRunSync()
    val node = sup.get(poolKey).get.nodes.head
    tracker.probed(node, 2L, None, listedAt = tracker.mark(), enforcing = Some(true))
    store.upsertNode(
      node.copy(lastSeen = Some(Instant.EPOCH), maxConcurrent = 7),
      sup.poolId(poolKey).get
    )
    sup.restore()
    sup.snapshot(poolKey).get.loadOf(node.nodeId).lastProbeAtMs shouldBe Some(2L)

  // ---------- membership: cross-tenant edges are rejected ----------

  "addUserRole" should "reject attaching a tenant-B role to a tenant-A user" in:
    val store = new InMemoryControlPlaneStore()
    val sup   = new PoolSupervisor(fakeBackend(), new NodeLoadTracker, store)
    val a     = sup.createTenant(Tenant("acme")).unsafeRunSync().toOption.get
    val b     = sup.createTenant(Tenant("globex")).unsafeRunSync().toOption.get
    val roleB = sup.createRole(b.id, "analyst").unsafeRunSync().toOption.get
    val userA = RbacUser(id = "u-a1", tenant = Some(a.id), username = "alice", kind = "user")
    store.upsertUserIdentity(userA)
    val res = sup.addUserRole(userA.id, roleB.id).unsafeRunSync()
    res.isLeft shouldBe true
    res.left.toOption.get.message should include("cross-tenant")
    sup.effectiveSetForUser(userA.id).map(_.permissions).getOrElse(Nil) shouldBe Nil

  it should "accept a same-tenant role membership" in:
    val store = new InMemoryControlPlaneStore()
    val sup   = new PoolSupervisor(fakeBackend(), new NodeLoadTracker, store)
    val a     = sup.createTenant(Tenant("acme")).unsafeRunSync().toOption.get
    val roleA = sup.createRole(a.id, "analyst").unsafeRunSync().toOption.get
    val userA = RbacUser(id = "u-a2", tenant = Some(a.id), username = "alice", kind = "user")
    store.upsertUserIdentity(userA)
    sup.addUserRole(userA.id, roleA.id).unsafeRunSync() shouldBe Right(())

  it should "reject attaching a tenant-scoped role to a superuser" in:
    val store = new InMemoryControlPlaneStore()
    val sup   = new PoolSupervisor(fakeBackend(), new NodeLoadTracker, store)
    val a     = sup.createTenant(Tenant("acme")).unsafeRunSync().toOption.get
    val roleA = sup.createRole(a.id, "analyst").unsafeRunSync().toOption.get
    val root  = RbacUser(id = "u-root", tenant = None, username = "root", kind = "admin")
    store.upsertUserIdentity(root)
    val res = sup.addUserRole(root.id, roleA.id).unsafeRunSync()
    res.isLeft shouldBe true
    res.left.toOption.get.message should include("cross-tenant")

  "addUserGroup" should "reject attaching a tenant-B group to a tenant-A user" in:
    val store  = new InMemoryControlPlaneStore()
    val sup    = new PoolSupervisor(fakeBackend(), new NodeLoadTracker, store)
    val a      = sup.createTenant(Tenant("acme")).unsafeRunSync().toOption.get
    val b      = sup.createTenant(Tenant("globex")).unsafeRunSync().toOption.get
    val groupB = sup.createGroup(b.id, "team").unsafeRunSync().toOption.get
    val userA  = RbacUser(id = "u-a3", tenant = Some(a.id), username = "alice", kind = "user")
    store.upsertUserIdentity(userA)
    val res = sup.addUserGroup(userA.id, groupB.id).unsafeRunSync()
    res.isLeft shouldBe true
    res.left.toOption.get.message should include("cross-tenant")

  it should "accept a same-tenant group membership" in:
    val store  = new InMemoryControlPlaneStore()
    val sup    = new PoolSupervisor(fakeBackend(), new NodeLoadTracker, store)
    val a      = sup.createTenant(Tenant("acme")).unsafeRunSync().toOption.get
    val groupA = sup.createGroup(a.id, "team").unsafeRunSync().toOption.get
    val userA  = RbacUser(id = "u-a4", tenant = Some(a.id), username = "alice", kind = "user")
    store.upsertUserIdentity(userA)
    sup.addUserGroup(userA.id, groupA.id).unsafeRunSync() shouldBe Right(())

  "addGroupRole" should "reject attaching a tenant-B role to a tenant-A group" in:
    val store  = new InMemoryControlPlaneStore()
    val sup    = new PoolSupervisor(fakeBackend(), new NodeLoadTracker, store)
    val a      = sup.createTenant(Tenant("acme")).unsafeRunSync().toOption.get
    val b      = sup.createTenant(Tenant("globex")).unsafeRunSync().toOption.get
    val groupA = sup.createGroup(a.id, "team").unsafeRunSync().toOption.get
    val roleB  = sup.createRole(b.id, "analyst").unsafeRunSync().toOption.get
    val res    = sup.addGroupRole(groupA.id, roleB.id).unsafeRunSync()
    res.isLeft shouldBe true
    res.left.toOption.get.message should include("cross-tenant")

  it should "accept a same-tenant group-role edge" in:
    val store  = new InMemoryControlPlaneStore()
    val sup    = new PoolSupervisor(fakeBackend(), new NodeLoadTracker, store)
    val a      = sup.createTenant(Tenant("acme")).unsafeRunSync().toOption.get
    val groupA = sup.createGroup(a.id, "team").unsafeRunSync().toOption.get
    val roleA  = sup.createRole(a.id, "analyst").unsafeRunSync().toOption.get
    sup.addGroupRole(groupA.id, roleA.id).unsafeRunSync() shouldBe Right(())

  // ---------- reconcile: quarantine flag must survive respawn ----------

  "PoolSupervisor.reconcileLoop" should "preserve operator quarantine when a quarantined node is respawned" in {
    val store   = new InMemoryControlPlaneStore()
    val tracker = new NodeLoadTracker
    val backend = new CapturingBackend
    val sup     = new PoolSupervisor(backend, tracker, store)
    sup.createTenant(Tenant("acme")).unsafeRunSync()
    sup
      .createTenantDb(
        "acme",
        "default",
        TenantDbKind.InMemory,
        Map.empty,
        dataPath = "",
        writerTrusted = true
      )
      .unsafeRunSync()
    sup.createPool(key, RoleDistribution(0, 0, 1)).unsafeRunSync()
    val nodeId        = sup.get(key).get.nodes.head.nodeId
    val beforeRespawn = backend.specs.size

    // Quarantine in both store and tracker, mirroring what the operator endpoint does.
    store.setNodeQuarantined(nodeId, true)
    tracker.setQuarantined(nodeId, true)

    // Let reconcile run; the node's socket is unreachable so it will be respawned.
    val fiber    = sup.reconcileLoop(20.millis).start.unsafeRunSync()
    val deadline = System.currentTimeMillis() + 3000L
    while (backend.specs.size < beforeRespawn + 1 && System.currentTimeMillis() < deadline)
      Thread.sleep(10)
    fiber.cancel.unsafeRunSync()

    backend.specs.size should be >= beforeRespawn + 1
    // After reconcile respawn the quarantine flag must still be set in the tracker
    // so the respawned node remains excluded from routing.
    tracker.snapshot(nodeId).quarantined shouldBe true
  }

  // ---------- per-database boot SQL (NodeSpec.tenantDbInitSql) ----------
  //
  // The tenant-db initSql executes BEFORE the catalog ATTACH (and after the
  // proxy and resource settings), so it must NOT be folded into extraSetupSql,
  // which spawn-quack-node.sh runs after the catalog ATTACH. It rides its own
  // NodeSpec.tenantDbInitSql field (a secret file) with its trust flag instead.

  "joinInitAndBlob" should "join two fragments of the manager's SQL, the first closed, skipping blanks" in {
    PoolSupervisor.joinInitAndBlob("SET b=2;", "ATTACH x;") shouldBe "SET b=2;\n;\nATTACH x;"
    PoolSupervisor.joinInitAndBlob("SET b=2;", "") shouldBe "SET b=2;"
    PoolSupervisor.joinInitAndBlob("", "ATTACH x;") shouldBe "ATTACH x;"
    PoolSupervisor.joinInitAndBlob("  ", "") shouldBe ""
  }

  // A federation blob can end in a `sql` source's text with no final `;`, or in a comment: the
  // statement after it (the merge node's branch attach) must start a statement of its own.
  it should "close a first fragment with no final semicolon, or ending in a comment, on its own line" in {
    PoolSupervisor.joinInitAndBlob("SET b=2", "ATTACH x;") shouldBe "SET b=2\n;\nATTACH x;"
    PoolSupervisor.joinInitAndBlob("SET b=2 -- two", "ATTACH x;") shouldBe
      "SET b=2 -- two\n;\nATTACH x;"
    PoolSupervisor.joinInitAndBlob("SET b=2;\n", "\n ATTACH x;") shouldBe "SET b=2;\n;\nATTACH x;"
  }

  // The merge node's init SQL is the donor pool's blob and the branch attach, through that join.
  "mergeNodeSpec" should "close the donor's federation blob before the branch attach" in {
    val blob = "-- BEGIN federation: fedx\nCREATE TABLE t AS SELECT 1\n-- END federation: fedx"
    val sup  = new PoolSupervisor(
      new CapturingBackend,
      new NodeLoadTracker,
      new InMemoryControlPlaneStore(),
      federationBlobOf = _ => IO.pure(Some(blob))
    )
    sup.createTenant(Tenant("acme")).unsafeRunSync()
    sup
      .createTenantDb(
        tenantName = "acme",
        suffix = "default",
        kind = TenantDbKind.InMemory,
        metastore = Map.empty,
        dataPath = "",
        writerTrusted = true
      )
      .unsafeRunSync()
    sup.createPool(key, RoleDistribution(0, 0, 1)).unsafeRunSync()
    val sql = sup
      .mergeNodeSpec("acme", "acme_default", "acme_default__br_ab12cd34", "/var/lake__br_ab12cd34/")
      .get
      .extraSetupSql
    sql should startWith(s"$blob\n;\nCREATE OR REPLACE TEMPORARY SECRET")
    sql should include("ATTACH 'ducklake:postgres:")
  }

  "createPool" should "ship each initSql on its own NodeSpec field, never in extraSetupSql" in {
    val b   = new CapturingBackend
    val sup = new PoolSupervisor(b, new NodeLoadTracker, new InMemoryControlPlaneStore())
    sup.createTenant(Tenant("acme")).unsafeRunSync()
    sup
      .createTenantDb(
        tenantName = "acme",
        suffix = "mem1",
        kind = TenantDbKind.InMemory,
        metastore = Map.empty,
        dataPath = "",
        initSql = "SET memory_limit = '2GB';",
        writerTrusted = true
      )
      .unsafeRunSync()
    val poolKey2 = PoolKey("acme", "acme_mem1", "bi")
    sup
      .createPool(poolKey2, RoleDistribution(0, 0, 1), initSql = "SET threads = 2;")
      .unsafeRunSync()
    val spec = b.specs.head
    spec.tenantDbInitSql shouldBe "SET memory_limit = '2GB';"
    spec.tenantDbInitTrusted shouldBe false
    spec.tenantPoolInitSql shouldBe "SET threads = 2;"
    spec.extraSetupSql shouldBe ""
  }

  "restore" should "carry the tenant-db initSql and its trust into PoolState" in {
    val store2 = new InMemoryControlPlaneStore()
    val sup2   = new PoolSupervisor(fakeBackend(), new NodeLoadTracker, store2)
    sup2.createTenant(Tenant("acme")).unsafeRunSync()
    sup2
      .createTenantDb(
        tenantName = "acme",
        suffix = "default",
        kind = TenantDbKind.InMemory,
        metastore = Map.empty,
        dataPath = "",
        initSql = "SET x=1;",
        initSqlTrusted = true,
        writerTrusted = true
      )
      .unsafeRunSync()
    sup2.createPool(key, RoleDistribution(0, 0, 1)).unsafeRunSync()
    sup2.restore()
    sup2.get(key).get.dbInitSql shouldBe "SET x=1;"
    sup2.get(key).get.dbInitSqlTrusted shouldBe true
  }

  it should "carry the tenant-db session defaults into PoolState (demo regression)" in {
    // Omitting these degraded every restored pool's SQL validation / policy
    // rewrite context to the metastore schemaName ("main"), so grants keyed on
    // the tenant-db's declared defaultSchema (e.g. tpch1) stopped matching
    // after a restart or NOTIFY-driven rehydration.
    val store2 = new InMemoryControlPlaneStore()
    val sup2   = new PoolSupervisor(fakeBackend(), new NodeLoadTracker, store2)
    sup2.createTenant(Tenant("acme")).unsafeRunSync()
    sup2
      .createTenantDb(
        tenantName = "acme",
        suffix = "default",
        kind = TenantDbKind.InMemory,
        metastore = Map.empty,
        dataPath = "",
        defaultDatabase = Some("memory"),
        defaultSchema = Some("tpch1"),
        writerTrusted = true
      )
      .unsafeRunSync()
    sup2.createPool(key, RoleDistribution(0, 0, 1)).unsafeRunSync()
    sup2.restore()
    sup2.get(key).get.defaultSchema shouldBe Some("tpch1")
  }

  // Pins that restore() carries both kindWire and the resolved federation blob
  // (extraSetupSql) through unchanged, on the same supervisor that created the pool.
  it should "preserve kindWire and extraSetupSql across restore()" in {
    val store2 = new InMemoryControlPlaneStore()
    val sup2   = new PoolSupervisor(
      fakeBackend(),
      new NodeLoadTracker,
      store2,
      federationBlobOf = _ => IO.pure(Some("ATTACH 'fed.db' AS fedx;"))
    )
    sup2.createTenant(Tenant("acme")).unsafeRunSync()
    sup2
      .createTenantDb(
        tenantName = "acme",
        suffix = "default",
        kind = TenantDbKind.InMemory,
        metastore = Map.empty,
        dataPath = "",
        writerTrusted = true
      )
      .unsafeRunSync()
    sup2.createPool(key, RoleDistribution(0, 0, 1)).unsafeRunSync()

    val before = sup2.get(key).get
    before.kindWire shouldBe "memory"
    before.extraSetupSql should include("ATTACH 'fed.db' AS fedx;")

    sup2.restore()
    val after = sup2.get(key).get

    after.kindWire shouldBe before.kindWire
    after.extraSetupSql shouldBe before.extraSetupSql
    // The already-fixed defaultSchema carry-through (see the test above) should also hold here.
    after.defaultSchema shouldBe before.defaultSchema
  }

  // The real bug reproduction: a same-supervisor restore() (above) can pass even without
  // re-resolving the blob, because the OLD PoolState is still sitting in the in-memory `pools`
  // map when restore() runs. A cold restart (or a fresh HA replica rehydrating off a NOTIFY) has
  // no such carry-forward - this builds a SECOND supervisor over the SAME store to reproduce it.
  it should "resolve the federation blob on a cold restore() (fresh supervisor, no in-memory carry-forward)" in {
    val store3 = new InMemoryControlPlaneStore()
    val supA   = new PoolSupervisor(
      fakeBackend(),
      new NodeLoadTracker,
      store3,
      federationBlobOf = _ => IO.pure(Some("ATTACH 'fed.db' AS fedx;"))
    )
    supA.createTenant(Tenant("acme")).unsafeRunSync()
    supA
      .createTenantDb(
        tenantName = "acme",
        suffix = "default",
        kind = TenantDbKind.InMemory,
        metastore = Map.empty,
        dataPath = "",
        writerTrusted = true
      )
      .unsafeRunSync()
    supA.createPool(key, RoleDistribution(0, 0, 1)).unsafeRunSync()

    val supB = new PoolSupervisor(
      fakeBackend(),
      new NodeLoadTracker,
      store3,
      federationBlobOf = _ => IO.pure(Some("ATTACH 'fed.db' AS fedx;"))
    )
    supB.restore()

    val restored = supB.get(key).get
    restored.kindWire shouldBe "memory"
    restored.extraSetupSql should include("ATTACH 'fed.db' AS fedx;")
  }

  it should "not fail restore() when federation blob resolution errors, falling back to empty extraSetupSql" in {
    val store4 = new InMemoryControlPlaneStore()
    val supA   = new PoolSupervisor(fakeBackend(), new NodeLoadTracker, store4)
    supA.createTenant(Tenant("acme")).unsafeRunSync()
    supA
      .createTenantDb(
        tenantName = "acme",
        suffix = "default",
        kind = TenantDbKind.InMemory,
        metastore = Map.empty,
        dataPath = "",
        writerTrusted = true
      )
      .unsafeRunSync()
    supA.createPool(key, RoleDistribution(0, 0, 1)).unsafeRunSync()

    val supB = new PoolSupervisor(
      fakeBackend(),
      new NodeLoadTracker,
      store4,
      federationBlobOf = _ => IO.raiseError(new RuntimeException("boom"))
    )
    noException should be thrownBy supB.restore()

    supB.get(key).get.extraSetupSql shouldBe ""
  }

  // ---------- #101: restore() skips blob resolution for non-federated tenant-dbs, bounded ----------
  //
  // federatedTenantDbIds narrows resolution to the tenant-dbs the caller (Main, wired to
  // FederatedSourceStore.tenantDbIdsWithSources) reports as actually having federated sources.
  // A td outside that set is never resolved at all - the same fallback as a resolution failure,
  // but silent, because "no federated sources" is the expected common case, not an error.

  it should "skip federation blob resolution for a tenant-db outside federatedTenantDbIds " +
    "(cold restore, no in-memory carry-forward to fall back on)" in {
      val store5 = new InMemoryControlPlaneStore()
      // Seed via a supervisor with NO filter (mirrors "resolve the federation blob on a cold
      // restore()" above), so the seed itself does not depend on the behavior under test.
      val supA = new PoolSupervisor(fakeBackend(), new NodeLoadTracker, store5)
      supA.createTenant(Tenant("acme")).unsafeRunSync()
      supA
        .createTenantDb(
          tenantName = "acme",
          suffix = "default",
          kind = TenantDbKind.InMemory,
          metastore = Map.empty,
          dataPath = "",
          writerTrusted = true
        )
        .unsafeRunSync()
      supA.createPool(key, RoleDistribution(0, 0, 1)).unsafeRunSync()

      var invoked = false
      val supB    = new PoolSupervisor(
        fakeBackend(),
        new NodeLoadTracker,
        store5,
        federationBlobOf = _ => IO { invoked = true; Some("ATTACH 'fed.db' AS fedx;") },
        federatedTenantDbIds = () => Some(Set.empty)
      )

      supB.restore()

      invoked shouldBe false
      supB.get(key).get.extraSetupSql shouldBe ""
    }

  it should "resolve federation blob for a tenant-db that IS a member of federatedTenantDbIds" in {
    val store6  = new InMemoryControlPlaneStore()
    var invoked = false
    val sup6    = new PoolSupervisor(
      fakeBackend(),
      new NodeLoadTracker,
      store6,
      federationBlobOf = _ => IO { invoked = true; Some("ATTACH 'fed.db' AS fedx;") },
      federatedTenantDbIds = () => None // not used to create the pool; set below post-hoc
    )
    sup6.createTenant(Tenant("acme")).unsafeRunSync()
    val tdId = sup6
      .createTenantDb(
        tenantName = "acme",
        suffix = "default",
        kind = TenantDbKind.InMemory,
        metastore = Map.empty,
        dataPath = "",
        writerTrusted = true
      )
      .unsafeRunSync()
      .toOption
      .get
      .id
    sup6.createPool(key, RoleDistribution(0, 0, 1)).unsafeRunSync()

    // Fresh (cold) supervisor over the same store, this time scoped to the real td id.
    val sup6b = new PoolSupervisor(
      fakeBackend(),
      new NodeLoadTracker,
      store6,
      federationBlobOf = _ => IO { invoked = true; Some("ATTACH 'fed.db' AS fedx;") },
      federatedTenantDbIds = () => Some(Set(tdId))
    )
    invoked = false
    sup6b.restore()

    invoked shouldBe true
    sup6b.get(key).get.extraSetupSql should include("ATTACH 'fed.db' AS fedx;")
  }

  it should "degrade a throwing federatedTenantDbIds supplier to resolving every tenant-db" in {
    val store7  = new InMemoryControlPlaneStore()
    var invoked = false
    val supA    = new PoolSupervisor(fakeBackend(), new NodeLoadTracker, store7)
    supA.createTenant(Tenant("acme")).unsafeRunSync()
    supA
      .createTenantDb(
        tenantName = "acme",
        suffix = "default",
        kind = TenantDbKind.InMemory,
        metastore = Map.empty,
        dataPath = "",
        writerTrusted = true
      )
      .unsafeRunSync()
    supA.createPool(key, RoleDistribution(0, 0, 1)).unsafeRunSync()

    val supB = new PoolSupervisor(
      fakeBackend(),
      new NodeLoadTracker,
      store7,
      federationBlobOf = _ => IO { invoked = true; Some("ATTACH 'fed.db' AS fedx;") },
      federatedTenantDbIds = () => throw new RuntimeException("boom")
    )
    noException should be thrownBy supB.restore()

    invoked shouldBe true
    supB.get(key).get.extraSetupSql should include("ATTACH 'fed.db' AS fedx;")
  }

  it should "not hang restore() when federationBlobOf never completes, bounded by blobResolveTimeout" in {
    val store8 = new InMemoryControlPlaneStore()
    val supA   = new PoolSupervisor(fakeBackend(), new NodeLoadTracker, store8)
    supA.createTenant(Tenant("acme")).unsafeRunSync()
    supA
      .createTenantDb(
        tenantName = "acme",
        suffix = "default",
        kind = TenantDbKind.InMemory,
        metastore = Map.empty,
        dataPath = "",
        writerTrusted = true
      )
      .unsafeRunSync()
    supA.createPool(key, RoleDistribution(0, 0, 1)).unsafeRunSync()

    val supB = new PoolSupervisor(
      fakeBackend(),
      new NodeLoadTracker,
      store8,
      federationBlobOf = _ => IO.never,
      blobResolveTimeout = 100.millis
    )
    noException should be thrownBy supB.restore()

    supB.get(key).get.extraSetupSql shouldBe ""
  }

  // ---------- spawn-time federation blob refresh ----------
  //
  // PoolState.extraSetupSql is a CACHE: createPool fills it and only restore() refreshed it, so a
  // federated source created / edited / disabled / deleted AFTER a pool's nodes first spawned
  // never reached a node respawned from that cached state (manual restart, reconcile respawn,
  // scale-up addition, resume) until a full manager boot. It was silent too: with no blob a `sql`
  // source is simply absent, no error anywhere.
  //
  // The distinguishing shape is a source that did NOT exist at first spawn. A test whose source
  // already exists at createPool time passes on the BROKEN code, because the stale cached blob
  // still contains it. Every test below therefore flips `cell` only after createPool has spawned.

  /** The answer `federationBlobOf` gives, swappable between spawns. */
  private final class BlobCell(var answer: IO[Option[String]] = IO.pure(None))

  private def fedSupervisor(
      cell: BlobCell,
      federatedIds: () => Option[Set[String]] = () => None
  ): (PoolSupervisor, CapturingBackend) =
    val b   = new CapturingBackend
    val sup = new PoolSupervisor(
      b,
      new NodeLoadTracker,
      new InMemoryControlPlaneStore(),
      federationBlobOf = _ => IO.defer(cell.answer),
      federatedTenantDbIds = federatedIds
    )
    sup.createTenant(Tenant("acme")).unsafeRunSync()
    sup
      .createTenantDb(
        "acme",
        "default",
        TenantDbKind.InMemory,
        Map.empty,
        dataPath = "",
        writerTrusted = true
      )
      .unsafeRunSync()
    (sup, b)

  "spawn-time federation blob" should "reach a node restarted after the source was created" in {
    val cell     = new BlobCell()
    val (sup, b) = fedSupervisor(cell)
    sup.createPool(key, RoleDistribution(0, 0, 1)).unsafeRunSync()
    // Precondition that makes this test discriminating: no source existed at first spawn.
    b.specs.head.extraSetupSql shouldBe ""

    cell.answer = IO.pure(Some("ATTACH ':memory:' AS zprobe;"))
    val nodeId = sup.get(key).get.nodes.head.nodeId
    sup.restartNode(key, nodeId).unsafeRunSync() shouldBe Right(())

    b.specs.last.extraSetupSql should include("AS zprobe;")
  }

  it should "reach a scale-up addition made after the source was created" in {
    val cell     = new BlobCell()
    val (sup, b) = fedSupervisor(cell)
    sup.createPool(key, RoleDistribution(0, 0, 1)).unsafeRunSync()
    b.specs.head.extraSetupSql shouldBe ""

    cell.answer = IO.pure(Some("ATTACH ':memory:' AS zprobe;"))
    sup.scale(key, targetSize = 2, RoleDistribution(0, 0, 2), force = false).unsafeRunSync()

    b.specs.last.extraSetupSql should include("AS zprobe;")
  }

  it should "reach a reconcile respawn of a node that died after the source was created" in {
    val cell     = new BlobCell()
    val (sup, b) = fedSupervisor(cell)
    b.spawnPid = None // k8s shape: liveNodeIds is the authoritative liveness answer
    sup.createPool(key, RoleDistribution(0, 0, 1)).unsafeRunSync()
    b.specs.head.extraSetupSql shouldBe ""

    cell.answer = IO.pure(Some("ATTACH ':memory:' AS zprobe;"))
    b.liveIds = Some(Set.empty) // the pod vanished with its node
    sup.reconcile().unsafeRunSync()

    b.specs.last.extraSetupSql should include("AS zprobe;")
  }

  it should "reach the nodes a resume respawns after the source was created" in {
    val cell     = new BlobCell()
    val (sup, b) = fedSupervisor(cell)
    sup.createPool(key, RoleDistribution(0, 0, 1)).unsafeRunSync()
    b.specs.head.extraSetupSql shouldBe ""
    sup.suspendPool(key, "rest").unsafeRunSync().isRight shouldBe true

    cell.answer = IO.pure(Some("ATTACH ':memory:' AS zprobe;"))
    sup.resumePool(key, "query").unsafeRunSync().isRight shouldBe true

    b.specs.last.extraSetupSql should include("AS zprobe;")
  }

  // Fallback DIRECTION. Deliberately asserts a DIFFERENT alias (`cached`) from the fresh-resolution
  // tests above (`zprobe`), so this test cannot stand in for one of those: a fix that only ever
  // fell back to the cached blob would pass here and fail every test above.
  it should "keep the pool's last-known-good blob when a fresh resolution fails" in {
    val cell     = new BlobCell(IO.pure(Some("ATTACH ':memory:' AS cached;")))
    val (sup, b) = fedSupervisor(cell)
    sup.createPool(key, RoleDistribution(0, 0, 1)).unsafeRunSync()
    b.specs.head.extraSetupSql should include("AS cached;")

    cell.answer = IO.raiseError(new RuntimeException("federation postgres down"))
    val nodeId = sup.get(key).get.nodes.head.nodeId
    sup.restartNode(key, nodeId).unsafeRunSync() shouldBe Right(())

    // Never an empty blob: losing every federation alias is worse than running one commit behind.
    b.specs.last.extraSetupSql should include("AS cached;")
  }

  it should "keep the last-known-good blob when a fresh resolution times out" in {
    val cell = new BlobCell(IO.pure(Some("ATTACH ':memory:' AS cached;")))
    val b    = new CapturingBackend
    val sup  = new PoolSupervisor(
      b,
      new NodeLoadTracker,
      new InMemoryControlPlaneStore(),
      federationBlobOf = _ => IO.defer(cell.answer),
      blobResolveTimeout = 100.millis
    )
    sup.createTenant(Tenant("acme")).unsafeRunSync()
    sup
      .createTenantDb(
        "acme",
        "default",
        TenantDbKind.InMemory,
        Map.empty,
        dataPath = "",
        writerTrusted = true
      )
      .unsafeRunSync()
    sup.createPool(key, RoleDistribution(0, 0, 1)).unsafeRunSync()

    cell.answer = IO.never
    val nodeId = sup.get(key).get.nodes.head.nodeId
    sup.restartNode(key, nodeId).unsafeRunSync() shouldBe Right(())

    b.specs.last.extraSetupSql should include("AS cached;")
  }

  // The other direction of "takes effect on the next spawn": deleting the LAST federated source
  // must drop its ATTACH, not pin it forever behind the fallback.
  it should "drop the blob when the last federated source is deleted" in {
    val cell     = new BlobCell(IO.pure(Some("ATTACH ':memory:' AS gone;")))
    val (sup, b) = fedSupervisor(cell)
    sup.createPool(key, RoleDistribution(0, 0, 1)).unsafeRunSync()
    b.specs.head.extraSetupSql should include("AS gone;")

    cell.answer = IO.pure(None) // FederationBlobBuilder.assemble with no enabled sources
    val nodeId = sup.get(key).get.nodes.head.nodeId
    sup.restartNode(key, nodeId).unsafeRunSync() shouldBe Right(())

    b.specs.last.extraSetupSql shouldBe ""
  }

  // federatedTenantDbIds is the same pre-filter restore() uses: a tenant-db outside the set has no
  // enabled sources at all, so its fresh blob is authoritatively EMPTY and no connection is opened.
  it should "spawn with an empty blob, without resolving, for a non-federated tenant-db" in {
    var invoked  = false
    val cell     = new BlobCell(IO { invoked = true; Some("ATTACH ':memory:' AS gone;") })
    val (sup, b) = fedSupervisor(cell, federatedIds = () => Some(Set.empty))
    sup.createPool(key, RoleDistribution(0, 0, 1)).unsafeRunSync()
    // createPool resolves unfiltered, so the pool starts with a cached blob to clobber.
    b.specs.head.extraSetupSql should include("AS gone;")
    invoked = false

    val nodeId = sup.get(key).get.nodes.head.nodeId
    sup.restartNode(key, nodeId).unsafeRunSync() shouldBe Right(())

    invoked shouldBe false
    b.specs.last.extraSetupSql shouldBe ""
  }

  // A throwing filter must degrade to "resolve anyway", never to "skip and keep the cached blob":
  // a broken pre-filter is not evidence that a tenant-db has no federated sources.
  it should "still resolve when the federatedTenantDbIds filter throws" in {
    val cell     = new BlobCell()
    val (sup, b) = fedSupervisor(cell, federatedIds = () => throw new RuntimeException("boom"))
    sup.createPool(key, RoleDistribution(0, 0, 1)).unsafeRunSync()
    b.specs.head.extraSetupSql shouldBe ""

    cell.answer = IO.pure(Some("ATTACH ':memory:' AS zprobe;"))
    val nodeId = sup.get(key).get.nodes.head.nodeId
    sup.restartNode(key, nodeId).unsafeRunSync() shouldBe Right(())

    b.specs.last.extraSetupSql should include("AS zprobe;")
  }

  // Cost guard: the reconcile loop runs every tick on every pool. A pass that spawns nothing must
  // not pay a federation round trip inside the per-pool advisory lock.
  it should "not resolve at all on a reconcile pass that spawns nothing" in {
    var invoked  = false
    val cell     = new BlobCell(IO { invoked = true; Some("ATTACH ':memory:' AS zprobe;") })
    val (sup, b) = fedSupervisor(cell)
    b.spawnPid = None
    sup.createPool(key, RoleDistribution(0, 0, 1)).unsafeRunSync()
    b.liveIds = Some(sup.get(key).get.nodes.map(_.nodeId).toSet) // everything alive; adopt only
    invoked = false

    sup.reconcile().unsafeRunSync()

    invoked shouldBe false
  }

  it should "not resolve on a pure scale-down, which spawns nothing" in {
    var invoked  = false
    val cell     = new BlobCell(IO { invoked = true; Some("ATTACH ':memory:' AS zprobe;") })
    val (sup, _) = fedSupervisor(cell)
    sup.createPool(key, RoleDistribution(0, 0, 2)).unsafeRunSync()
    invoked = false

    sup.scale(key, targetSize = 1, RoleDistribution(0, 0, 1), force = true).unsafeRunSync()

    invoked shouldBe false
  }

  // ---------- restore() carries the tenant-db's own kindWire (live-smoke regression) ----------
  //
  // Narrower sibling of the test above: that one also pins extraSetupSql. This one isolates
  // kindWire alone and drives it all the way through to the NodeSpec a real backend would
  // receive, matching the reported symptom: a restored duckdb-file pool's spawn hits the
  // spawn-quack-node.sh ducklake arm's `mkdir -p` on a FILE path ("File exists"), so the node never
  // becomes healthy and reconcile respawn-loops forever.
  it should "carry a duckdb-file tenant-db's kindWire onto the NodeSpec after restore() respawns it" in:
    val st      = new InMemoryControlPlaneStore()
    val backend = new CapturingBackend
    val sup     = new PoolSupervisor(backend, new NodeLoadTracker, st)
    st.upsertTenant(Tenant("acme", "acme"))
    st.upsertTenantDb(
      ai.starlake.quack.model.TenantDb(
        id = "td-seed",
        tenantId = "acme",
        name = "acme_default",
        kind = TenantDbKind.DuckDbFile,
        metastore = Map("dbName" -> "acme_default", "schemaName" -> "main"),
        dataPath = "/data/acme_default.duckdb"
      )
    )
    // Seed the pool row directly in the store with an authored single-node cohort and NO node
    // rows (the "fresh YAML bootstrap" shape spawnFromDistribution exists for), same as the
    // cohort-mismatch test above, so restore() + reconcile() drives a real spawn.
    st.upsertPool(
      ai.starlake.quack.model.Pool(
        id = "p-kindwire",
        tenantId = "acme",
        tenantDbId = "td-seed",
        name = key.pool,
        size = 1,
        distribution = RoleDistribution(0, 0, 1),
        cohorts = List(
          ai.starlake.quack.model.PoolCohort(
            ai.starlake.quack.model.NodePlacement.empty,
            RoleDistribution(0, 0, 1)
          )
        )
      )
    )

    sup.restore()
    sup.reconcile().unsafeRunSync()

    backend.specs.head.kindWire shouldBe "duckdb-file"

  "PoolSupervisor.maintenanceNodeSpec" should "fall back to the tenant-db's own kindWire when there is no donor pool" in:
    // Sibling of the "no donor" objectStoreSql test above: same donor-less shape, but on a
    // duckdb-file tenant-db, pinning that the fallback reads td.kind rather than hardcoding
    // "ducklake".
    val (sup, _) = freshSupervisorWithBackend()
    sup.createTenant(Tenant("acme")).unsafeRunSync()
    sup
      .createTenantDb(
        "acme",
        "kindmaint",
        TenantDbKind.DuckDbFile,
        Map("dbName" -> "acme_kindmaint", "schemaName" -> "main"),
        dataPath = "/data/acme_kindmaint.duckdb",
        writerTrusted = true
      )
      .unsafeRunSync()
    // No createPool call: no serving pool of this tenant-db exists, so maintenanceNodeSpec must
    // fall back to td.kind.wireValue (not the "ducklake" literal) for its kindWire field.
    val spec = sup.maintenanceNodeSpec("acme", "acme_kindmaint").get
    spec.kindWire shouldBe "duckdb-file"

  // ---------- updateTenantDb ----------

  /** Fresh supervisor + tenant acme + DuckDbFile tenant-db with pgPassword in metastore + one pool
    * with 2 dual nodes. Returns (supervisor, backend, composed db name).
    */
  private def updateTenantDbFixture(): (PoolSupervisor, CapturingBackend, String) =
    val b   = new CapturingBackend
    val sup = new PoolSupervisor(b, new NodeLoadTracker, new InMemoryControlPlaneStore())
    sup.createTenant(Tenant("acme")).unsafeRunSync()
    sup
      .createTenantDb(
        tenantName = "acme",
        suffix = "secret",
        kind = TenantDbKind.DuckDbFile,
        metastore =
          Map("dbName" -> "acme_secret", "schemaName" -> "main", "pgPassword" -> "secret1"),
        dataPath = "/tmp/test",
        writerTrusted = true
      )
      .unsafeRunSync()
    val dbPoolKey = PoolKey("acme", "acme_secret", "bi")
    sup.createPool(dbPoolKey, RoleDistribution(0, 0, 2)).unsafeRunSync()
    (sup, b, "acme_secret")

  "updateTenantDb" should "merge the patch, preserve redacted keys, and skip restart for metadata-only edits" in {
    val (sup, backend, dbName) = updateTenantDbFixture()
    val before                 = backend.stopped.size
    val out                    = sup
      .updateTenantDb(
        "acme",
        dbName,
        TenantDbPatch(
          defaultDatabase = Some("acme_secret"),
          defaultSchema = Some("")
        )
      )
      .unsafeRunSync()
      .toOption
      .get
    out.td.defaultDatabase shouldBe Some("acme_secret")
    out.td.defaultSchema shouldBe None                          // empty string clears
    out.td.metastore.get("pgPassword") shouldBe Some("secret1") // untouched section preserved
    out.restartedNodes shouldBe Nil                             // metadata-only: no restart
    backend.stopped.size shouldBe before
  }

  it should "replace an edited map but preserve pgPassword when the incoming map lacks it" in {
    val (sup, _, dbName) = updateTenantDbFixture()
    // Send the full required-key set (dbName + schemaName); pgPassword is omitted so it is preserved.
    val out = sup
      .updateTenantDb(
        "acme",
        dbName,
        TenantDbPatch(
          metastore =
            Some(Map("dbName" -> "acme_secret", "schemaName" -> "s2", "applicationName" -> "qod"))
        )
      )
      .unsafeRunSync()
      .toOption
      .get
    out.td.metastore.get("schemaName") shouldBe Some("s2")
    out.td.metastore.get("pgPassword") shouldBe Some("secret1") // preserved
    out.td.metastore.contains("applicationName") shouldBe true
  }

  it should "remove pgPassword when explicitly sent empty, and restart all nodes of the db" in {
    val (sup, backend, dbName) = updateTenantDbFixture()
    val before                 = backend.stopped.size
    // Send the full required-key set; pgPassword empty removes it explicitly.
    val out = sup
      .updateTenantDb(
        "acme",
        dbName,
        TenantDbPatch(
          metastore =
            Some(Map("dbName" -> "acme_secret", "schemaName" -> "s2", "pgPassword" -> "")),
          writerTrusted = true
        )
      )
      .unsafeRunSync()
      .toOption
      .get
    out.td.metastore.contains("pgPassword") shouldBe false
    out.restartedNodes.size shouldBe 2 // both nodes of the db's pool restarted
    out.failedRestarts shouldBe Nil
    backend.stopped.size shouldBe before + 2
  }

  it should "collect a raised restart failure and keep rolling the remaining nodes" in {
    val (sup, backend, dbName) = updateTenantDbFixture()
    val firstId                = sup.list().head.nodes.head.nodeId
    backend.failStops += firstId // k8s apiserver error: restartNode RAISES, not Left
    val out = sup
      .updateTenantDb(
        "acme",
        dbName,
        TenantDbPatch(
          metastore =
            Some(Map("dbName" -> "acme_secret", "schemaName" -> "s2", "applicationName" -> "qod"))
        )
      )
      .unsafeRunSync()
      .toOption
      .get
    out.failedRestarts.map(_._1) shouldBe List(firstId)
    out.restartedNodes.size shouldBe 1
  }

  it should "Left on unknown tenant-db" in {
    val (sup, _, _) = updateTenantDbFixture()
    sup.updateTenantDb("acme", "acme_nope", TenantDbPatch()).unsafeRunSync().isLeft shouldBe true
  }

  it should "clear a dataPath-blocked tenant-db's entry on a node-affecting edit" in {
    // Staleness-invalidation regression for the DuckLake dataPath guard: without this, a
    // tenant-db blocked at boot (DataPathMismatchException) would stay blocked forever even
    // after the operator fixes it via the documented remediation path, POST
    // /api/database/update, forcing an unnecessary manager restart.
    val (sup, _, dbName) = updateTenantDbFixture()
    val tdId             = sup.findTenantDb("acme", dbName).get.id
    sup.blockDataPathForTest(tdId, "dataPath mismatch (test)")
    sup.isDataPathBlockedForTest(tdId) shouldBe true

    val out = sup
      .updateTenantDb(
        "acme",
        dbName,
        TenantDbPatch(
          metastore = Some(Map("dbName" -> "acme_secret", "schemaName" -> "s2"))
        )
      )
      .unsafeRunSync()
    out.isRight shouldBe true

    sup.isDataPathBlockedForTest(tdId) shouldBe false
  }

  it should "reject a patch that drops a required metastore key" in {
    // DuckDbFile requires dbName and schemaName; sending only pgPassword loses both.
    val (sup, _, dbName) = updateTenantDbFixture()
    val out              = sup
      .updateTenantDb(
        "acme",
        dbName,
        TenantDbPatch(
          metastore = Some(Map("pgPassword" -> "x")),
          writerTrusted = true
        )
      )
      .unsafeRunSync()
    out.isLeft shouldBe true
    out.swap.toOption.get.message should include("drops required")
  }

  // ---------- updateTenantDb: the encryption key is create-time only ----------

  /** An encrypted duckdb-file tenant-db plus the key createTenantDb minted for it. Rotating that
    * key through database/update would leave the file on disk encrypted with the OLD key and the
    * control plane holding a key that opens nothing, so every one of these cases is about a
    * database that can still be opened afterwards.
    */
  private def encryptedFileFixture(): (PoolSupervisor, String, String) =
    val sup =
      new PoolSupervisor(new CapturingBackend, new NodeLoadTracker, new InMemoryControlPlaneStore())
    sup.createTenant(Tenant("acme")).unsafeRunSync()
    sup
      .createTenantDb(
        tenantName = "acme",
        suffix = "enc",
        kind = TenantDbKind.DuckDbFile,
        metastore = Map("dbName" -> "acme_enc", "schemaName" -> "main"),
        dataPath = "/tmp/acme_enc.duckdb",
        encrypted = true,
        writerTrusted = true
      )
      .unsafeRunSync()
      .isRight shouldBe true
    val stored = sup.findTenantDb("acme", "acme_enc").get.metastore(TenantDb.EncryptionKeyName)
    stored should not be empty
    (sup, "acme_enc", stored)

  "updateTenantDb" should "preserve the encryption key when the incoming metastore omits it" in {
    // The ordinary round-trip: responses redact encryptionKey, so no client can send it back.
    val (sup, dbName, stored) = encryptedFileFixture()
    val out                   = sup
      .updateTenantDb(
        "acme",
        dbName,
        TenantDbPatch(
          metastore = Some(Map("dbName" -> "acme_enc", "schemaName" -> "s2"))
        )
      )
      .unsafeRunSync()
    out.isRight shouldBe true
    out.toOption.get.td.metastore(TenantDb.EncryptionKeyName) shouldBe stored
  }

  it should "accept an update that resends the very same encryption key" in {
    val (sup, dbName, stored) = encryptedFileFixture()
    val out                   = sup
      .updateTenantDb(
        "acme",
        dbName,
        TenantDbPatch(
          metastore = Some(
            Map(
              "dbName"                   -> "acme_enc",
              "schemaName"               -> "main",
              TenantDb.EncryptionKeyName -> stored
            )
          )
        )
      )
      .unsafeRunSync()
    out.isRight shouldBe true
    out.toOption.get.td.metastore(TenantDb.EncryptionKeyName) shouldBe stored
  }

  it should "refuse an update that rotates the encryption key" in {
    val (sup, dbName, stored) = encryptedFileFixture()
    val out                   = sup
      .updateTenantDb(
        "acme",
        dbName,
        TenantDbPatch(
          metastore = Some(
            Map(
              "dbName"                   -> "acme_enc",
              "schemaName"               -> "main",
              TenantDb.EncryptionKeyName -> "some-other-key"
            )
          )
        )
      )
      .unsafeRunSync()
    out.isLeft shouldBe true
    out.swap.toOption.get.message should include("encryptionKey cannot be changed")
    // The stored row is untouched, so the file is still openable with the key it was created with.
    sup.findTenantDb("acme", dbName).get.metastore(TenantDb.EncryptionKeyName) shouldBe stored
  }

  it should "refuse an update that sends an empty encryption key" in {
    // An empty value is how mergeSecretKeys REMOVES a redacted key, which would leave an encrypted
    // row with no key at all: the node would then ATTACH with ENCRYPTION_KEY '' and fail forever.
    val (sup, dbName, stored) = encryptedFileFixture()
    val out                   = sup
      .updateTenantDb(
        "acme",
        dbName,
        TenantDbPatch(
          metastore = Some(
            Map("dbName" -> "acme_enc", "schemaName" -> "main", TenantDb.EncryptionKeyName -> "")
          )
        )
      )
      .unsafeRunSync()
    out.isLeft shouldBe true
    out.swap.toOption.get.message should include("encryptionKey cannot be changed")
    sup.findTenantDb("acme", dbName).get.metastore(TenantDb.EncryptionKeyName) shouldBe stored
  }

  it should "keep rejecting a duckdb-file patch that drops dbName even with manager defaults" in {
    val sup = sparseFixture()
    sup
      .createTenantDb(
        "acme",
        "file",
        TenantDbKind.DuckDbFile,
        Map("dbName" -> "acme_file", "schemaName" -> "main"),
        "/tmp/acme_file.duckdb",
        writerTrusted = true
      )
      .unsafeRunSync()
      .isRight shouldBe true
    val out = sup
      .updateTenantDb(
        "acme",
        "acme_file",
        TenantDbPatch(
          metastore = Some(Map("schemaName" -> "s2"))
        )
      )
      .unsafeRunSync()
    out.isLeft shouldBe true
    out.swap.toOption.get.message should include("dbName")
  }

  it should "let a ducklake patch drop a pg override, reverting to the manager default" in {
    val sup = sparseFixture()
    sup
      .createTenantDb(
        "acme",
        "prod",
        TenantDbKind.DuckLake,
        Map("pgHost" -> "tenant-host", "pgUser" -> "me", "pgPassword" -> "tenant-secret"),
        "/data/acme_prod",
        writerTrusted = true
      )
      .unsafeRunSync()
      .isRight shouldBe true
    sup.effectiveMetastoreFor("acme", "acme_prod")("pgHost") shouldBe "tenant-host"

    // Patch that omits pgHost and pgUser and empties the stored password (which would not follow
    // the row otherwise): with sparse semantics this reverts to the default instead of being
    // refused as a dropped required key.
    val out = sup
      .updateTenantDb(
        "acme",
        "acme_prod",
        TenantDbPatch(
          metastore = Some(Map("dbName" -> "acme_prod", "pgPassword" -> "")),
          writerTrusted = true
        )
      )
      .unsafeRunSync()
    out.isRight shouldBe true
    sup.effectiveMetastoreFor("acme", "acme_prod")("pgHost") shouldBe "localhost"
    sup.effectiveMetastoreFor("acme", "acme_prod")("pgPassword") shouldBe "pw"
  }

  it should "accept an explicit empty ducklake pgPassword and resolve the manager default" in {
    val sup = sparseFixture()
    sup
      .createTenantDb(
        "acme",
        "prod",
        TenantDbKind.DuckLake,
        Map("pgPassword" -> "tenant-secret"),
        "/data/acme_prod",
        writerTrusted = true
      )
      .unsafeRunSync()
      .isRight shouldBe true
    val out = sup
      .updateTenantDb(
        "acme",
        "acme_prod",
        TenantDbPatch(
          metastore = Some(Map("dbName" -> "acme_prod", "pgPassword" -> "")),
          writerTrusted = true
        )
      )
      .unsafeRunSync()
    out.isRight shouldBe true
    out.toOption.get.td.metastore.contains("pgPassword") shouldBe false
    sup.effectiveMetastoreFor("acme", "acme_prod")("pgPassword") shouldBe "pw"
  }

  it should "succeed when a patch drops only a non-required custom key" in {
    // A DuckDbFile db with an extra custom key; dropping it must not be rejected.
    val b   = new CapturingBackend
    val sup = new PoolSupervisor(b, new NodeLoadTracker, new InMemoryControlPlaneStore())
    sup.createTenant(Tenant("acme")).unsafeRunSync()
    sup
      .createTenantDb(
        tenantName = "acme",
        suffix = "custom",
        kind = TenantDbKind.DuckDbFile,
        metastore = Map("dbName" -> "acme_custom", "schemaName" -> "main", "appName" -> "qod"),
        dataPath = "/tmp/custom",
        writerTrusted = true
      )
      .unsafeRunSync()
    // Send the full required set; omit the non-required "appName" key.
    val out = sup
      .updateTenantDb(
        "acme",
        "acme_custom",
        TenantDbPatch(
          metastore = Some(Map("dbName" -> "acme_custom", "schemaName" -> "s2"))
        )
      )
      .unsafeRunSync()
    out.isRight shouldBe true
    out.toOption.get.td.metastore.get("appName") shouldBe None
    out.toOption.get.td.metastore("schemaName") shouldBe "s2"
  }

  it should
    "replace an edited objectStore map but preserve s3_secret_access_key when the incoming map " +
    "lacks it (redacted round-trip), and re-author objectStoreSql with the preserved secret" in {
      val b   = new CapturingBackend
      val sup = new PoolSupervisor(b, new NodeLoadTracker, new InMemoryControlPlaneStore())
      sup.createTenant(Tenant("acme")).unsafeRunSync()
      sup
        .createTenantDb(
          tenantName = "acme",
          suffix = "objstore2",
          kind = TenantDbKind.DuckDbFile,
          metastore = Map(
            "dataPath"   -> "s3://bucket/db",
            "dbName"     -> "acme_objstore2",
            "schemaName" -> "main"
          ),
          dataPath = "s3://bucket/db",
          objectStore = Map(
            "s3_access_key_id"     -> "k",
            "s3_secret_access_key" -> "topsecret",
            "s3_region"            -> "us-east-1"
          ),
          writerTrusted = true
        )
        .unsafeRunSync()
      val dbPoolKey = PoolKey("acme", "acme_objstore2", "bi")
      sup.createPool(dbPoolKey, RoleDistribution(0, 0, 1)).unsafeRunSync()

      // Simulate a GET (redacted: no s3_secret_access_key) round-tripped back on an edit that only
      // means to change s3_region, the way the UI's edit form does for a superuser
      // (DatabaseSection.tsx); anyone else sends the secret with the change.
      val out = sup
        .updateTenantDb(
          "acme",
          "acme_objstore2",
          TenantDbPatch(
            objectStore = Some(Map("s3_access_key_id" -> "k", "s3_region" -> "eu-west-1")),
            writerTrusted = true
          )
        )
        .unsafeRunSync()
        .toOption
        .get

      out.td.objectStore.get("s3_secret_access_key") shouldBe Some("topsecret") // carried, not lost
      out.td.objectStore.get("s3_region") shouldBe Some("eu-west-1") // explicit edit applied
      out.restartedNodes.size shouldBe 1 // objectStore change is node-affecting

      val respawned = b.specs.last
      respawned.objectStoreSql should include("SECRET 'topsecret'")
    }

  // ---------- setPoolResources / setPoolTemplate ----------

  "PoolSupervisor.setPoolResources" should "persist cpu/memory and refresh PoolState" in {
    val sup = freshSupervisor()
    sup.createPool(key, RoleDistribution(0, 0, 1)).unsafeRunSync()
    val result = sup.setPoolResources(key, "500m", "2Gi").unsafeRunSync()
    result.toOption.get.cpu shouldBe "500m"
    result.toOption.get.memory shouldBe "2Gi"
    sup.get(key).map(_.cpu) shouldBe Some("500m")
    sup.get(key).map(_.memory) shouldBe Some("2Gi")
  }

  "PoolSupervisor.setPoolTemplate" should "persist the template" in {
    val sup = freshSupervisor()
    sup.createPool(key, RoleDistribution(0, 0, 1)).unsafeRunSync()
    val y = "apiVersion: v1\nkind: Pod\nspec:\n  containers:\n    - name: quack\n      image: x"
    val result = sup.setPoolTemplate(key, y).unsafeRunSync()
    result.toOption.get.podTemplateYaml shouldBe y
    sup.get(key).map(_.podTemplateYaml) shouldBe Some(y)
  }

  // E3: threading - createPool with cpu/memory must flow through to NodeSpec and PoolState

  "PoolSupervisor.createPool" should "thread cpu/memory/podTemplateYaml into every NodeSpec" in {
    val backend = new CapturingBackend
    val sup     = new PoolSupervisor(backend, new NodeLoadTracker, new InMemoryControlPlaneStore())
    sup.createTenant(Tenant("acme")).unsafeRunSync()
    sup
      .createTenantDb(
        "acme",
        "default",
        TenantDbKind.InMemory,
        Map.empty,
        dataPath = "",
        writerTrusted = true
      )
      .unsafeRunSync()
    val tmpl = "apiVersion: v1\nkind: Pod\nspec:\n  containers:\n    - name: quack\n      image: x"
    sup
      .createPool(
        key,
        RoleDistribution(0, 0, 2),
        cpu = "500m",
        memory = "2Gi",
        podTemplateYaml = tmpl
      )
      .unsafeRunSync()
    backend.specs.size shouldBe 2
    backend.specs.foreach { spec =>
      spec.cpu shouldBe Some("500m")
      spec.memory shouldBe Some("2Gi")
      spec.podTemplateYaml shouldBe Some(tmpl)
    }
  }

  it should "expose cpu/memory/podTemplateYaml on the PoolState after createPool" in {
    val (sup, _) = freshSupervisorWithBackend()
    sup.createTenant(Tenant("acme")).unsafeRunSync()
    sup
      .createTenantDb(
        "acme",
        "default",
        TenantDbKind.InMemory,
        Map.empty,
        dataPath = "",
        writerTrusted = true
      )
      .unsafeRunSync()
    val tmpl = "apiVersion: v1\nkind: Pod\nspec:\n  containers:\n    - name: quack\n      image: x"
    sup
      .createPool(
        key,
        RoleDistribution(0, 0, 1),
        cpu = "250m",
        memory = "1Gi",
        podTemplateYaml = tmpl
      )
      .unsafeRunSync()
    sup.get(key).map(_.cpu) shouldBe Some("250m")
    sup.get(key).map(_.memory) shouldBe Some("1Gi")
    sup.get(key).map(_.podTemplateYaml) shouldBe Some(tmpl)
  }

  // ---------- withCacheRecovery: caches converge to store on failed mutations ----------

  /** Delegates everything to an [[InMemoryControlPlaneStore]] but lets a test arm two seams:
    *   - `failAfterUpsertRole`: the role row IS persisted, then the call throws. Simulates a store
    *     write that lands followed by a failure BEFORE the supervisor's cache update runs (the
    *     cache would silently miss the persisted row without recovery).
    *   - `failNodeWrite`: the node write is refused outright. `setMaxConcurrent` writes the row
    *     before the pools cache, so the cache must stay at the stored value.
    */
  private final class FaultInjectingStore extends ControlPlaneStore:
    val inner = new InMemoryControlPlaneStore()
    export inner.{setNodeMaxConcurrent as _, upsertRole as _, *}

    @volatile var failAfterUpsertRole = false
    @volatile var failNodeWrite       = false

    def upsertRole(r: RbacRole): Unit =
      inner.upsertRole(r)
      if failAfterUpsertRole then throw new RuntimeException("boom: post-write failure")

    def setNodeMaxConcurrent(nodeId: String, max: Int): Boolean =
      if failNodeWrite then throw new RuntimeException("boom: node write refused")
      inner.setNodeMaxConcurrent(nodeId, max)

  "PoolSupervisor cache recovery" should
    "rebuild the RBAC caches from the store when a mutator fails after its store write" in {
      val store = new FaultInjectingStore
      val sup   = new PoolSupervisor(fakeBackend(), new NodeLoadTracker, store)
      sup.createTenant(Tenant("acme")).unsafeRunSync()
      val tenantId = sup.getTenant("acme").get.id

      store.failAfterUpsertRole = true
      val boom = intercept[RuntimeException] {
        sup.createRole(tenantId, "analyst").unsafeRunSync()
      }
      boom.getMessage should include("post-write failure")

      // The store write landed before the failure; recovery must have rebuilt the
      // resolver from the store so the persisted role is visible, not silently
      // missing from the cache until the next restart.
      val persisted = store.findRole(tenantId, "analyst")
      persisted shouldBe defined
      sup.rbacResolver.role(persisted.get.id) shouldBe defined
    }

  it should "leave the pool cache at the store's value when the node write fails" in {
    val store = new FaultInjectingStore
    val sup   = new PoolSupervisor(fakeBackend(), new NodeLoadTracker, store)
    sup.createTenant(Tenant("acme")).unsafeRunSync()
    sup
      .createTenantDb(
        "acme",
        "default",
        TenantDbKind.InMemory,
        Map.empty,
        dataPath = "",
        writerTrusted = true
      )
      .unsafeRunSync()
    sup.createPool(key, RoleDistribution(0, 0, 1), maxConcurrentPerNode = 2).unsafeRunSync()
    val nodeId = sup.get(key).get.nodes.head.nodeId

    store.failNodeWrite = true
    val boom = intercept[RuntimeException] {
      sup.setMaxConcurrent(key, nodeId, 99).unsafeRunSync()
    }
    boom.getMessage should include("node write refused")

    // setMaxConcurrent writes the row first: a refused write leaves the cache untouched (and the
    // recovery rebuilds it from the store anyway).
    sup.get(key).get.nodes.find(_.nodeId == nodeId).get.maxConcurrent shouldBe 2
  }

  it should "leave the happy path of a wrapped mutator unchanged" in {
    val store = new FaultInjectingStore
    val sup   = new PoolSupervisor(fakeBackend(), new NodeLoadTracker, store)
    sup.createTenant(Tenant("acme")).unsafeRunSync()
    val tenantId = sup.getTenant("acme").get.id
    val created  = sup.createRole(tenantId, "analyst").unsafeRunSync()
    created.isRight shouldBe true
    sup.rbacResolver.role(created.toOption.get.id) shouldBe defined
    store.findRole(tenantId, "analyst") shouldBe defined
  }

  /** A peer commits between this replica's reads: it lands right after `snapshot()` returns, so the
    * snapshot holds the state before it while every later read sees the commit (a new policy
    * version, a new credential).
    */
  private final class PeerCommitsAfterSnapshot extends InMemoryControlPlaneStore:
    @volatile var armed                                                            = false
    override def snapshot(): ai.starlake.quack.ondemand.state.ControlPlaneSnapshot =
      val snap = super.snapshot()
      if armed then
        armed = false
        bumpPolicyVersion("acme")
        putUserS3Credential(
          ai.starlake.quack.model.UserS3Credential(
            "0123456789abcdef0123456789abcdef",
            "u-1",
            "s3://acme-etl/",
            "AK",
            "SK",
            None,
            None,
            None,
            None,
            0L,
            0L
          )
        )
      snap

  "restore" should "publish the policy versions and credentials it read before the snapshot" in {
    val store = new PeerCommitsAfterSnapshot
    val sup   = new PoolSupervisor(fakeBackend(), new NodeLoadTracker, store)
    sup.createTenant(Tenant("acme")).unsafeRunSync()
    sup.restore()
    val before = sup.policyVersions.current("acme")
    before shouldBe store.policyVersions()("acme")
    store.armed = true
    sup.restore()
    // A version must never vouch for state older than itself: the state restore loaded is from
    // before the peer's commit, so the version it publishes is too. The commit's own NOTIFY runs
    // the next restore, which moves both.
    sup.policyVersions.current("acme") shouldBe before
    sup.userS3.of("u-1") shouldBe Nil
    sup.restore()
    sup.policyVersions.current("acme") should be > before
    sup.userS3.of("u-1").map(_.scope) shouldBe List("s3://acme-etl/")
  }
