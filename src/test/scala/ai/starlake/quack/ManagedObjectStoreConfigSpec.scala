package ai.starlake.quack

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import pureconfig.ConfigSource

class ManagedObjectStoreConfigSpec extends AnyFlatSpec with Matchers:
  import Main.given

  "ManagedObjectStoreConfig" should "load defaults from application.conf" in:
    val cfg = ConfigSource.default.at("quack-on-demand").loadOrThrow[ManagerConfig]
    cfg.managedObjectStore.enabled shouldBe false
    cfg.managedObjectStore.endpoint shouldBe ""
    cfg.managedObjectStore.region shouldBe "us-east-1"
    cfg.managedObjectStore.bucket shouldBe "qod-managed"
    cfg.managedObjectStore.urlStyle shouldBe "path"
    cfg.managedObjectStore.retainDays shouldBe 7
    cfg.managedObjectStore.purgeSweepSec shouldBe 300
    cfg.managedObjectStore.displayBucket shouldBe "managed-storage"

  it should "honor camelCase overlays" in:
    val cfg = ConfigSource
      .string("""quack-on-demand { managedObjectStore { retainDays = 30, urlStyle = "vhost" } }""")
      .withFallback(ConfigSource.default)
      .at("quack-on-demand")
      .loadOrThrow[ManagerConfig]
    cfg.managedObjectStore.retainDays shouldBe 30
    cfg.managedObjectStore.urlStyle shouldBe "vhost"

  it should "clamp the purge sweep to the 60s floor" in:
    ManagedObjectStoreConfig(purgeSweepSec = 5).purgeSweepInterval.toSeconds shouldBe 60L

  it should "refuse invalid bounds" in:
    an[IllegalArgumentException] should be thrownBy ManagedObjectStoreConfig(retainDays = -1)
    an[IllegalArgumentException] should be thrownBy ManagedObjectStoreConfig(urlStyle = "weird")
    an[IllegalArgumentException] should be thrownBy ManagedObjectStoreConfig(displayBucket = " ")

  it should "take the display bucket from its overlay" in:
    val cfg = ConfigSource
      .string("""quack-on-demand { managedObjectStore { displayBucket = "lake" } }""")
      .withFallback(ConfigSource.default)
      .at("quack-on-demand")
      .loadOrThrow[ManagerConfig]
    cfg.managedObjectStore.displayBucket shouldBe "lake"

  it should "refuse a display bucket that is no S3 bucket name, naming the rule" in:
    for bad <- List("Managed", "managed_storage", "a\"b", "ab", "lake-") do
      val e = intercept[IllegalArgumentException](ManagedObjectStoreConfig(displayBucket = bad))
      withClue(bad)(e.getMessage should include("is no S3 bucket name"))
    val boot = intercept[Exception](
      ConfigSource
        .string("""quack-on-demand { managedObjectStore { displayBucket = "Not/A/Bucket" } }""")
        .withFallback(ConfigSource.default)
        .at("quack-on-demand")
        .loadOrThrow[ManagerConfig]
    )
    boot.getMessage should include("displayBucket")

  it should "refuse a display bucket that is the real bucket, which would hide nothing" in:
    for (bucket, display) <- List("managed-storage" -> "managed-storage", "Lake" -> "lake") do
      val e = intercept[IllegalArgumentException](
        ManagedObjectStoreConfig(enabled = true, bucket = bucket, displayBucket = display)
      )
      withClue(bucket)(e.getMessage should include("displayBucket"))
    val boot = intercept[Exception](
      ConfigSource
        .string(
          """quack-on-demand { managedObjectStore { enabled = true, bucket = "qod-lake", displayBucket = "qod-lake" } }"""
        )
        .withFallback(ConfigSource.default)
        .at("quack-on-demand")
        .loadOrThrow[ManagerConfig]
    )
    boot.getMessage should include("displayBucket")
    ManagedObjectStoreConfig(enabled = true, bucket = "qod-lake").displayBucket shouldBe
      "managed-storage"
