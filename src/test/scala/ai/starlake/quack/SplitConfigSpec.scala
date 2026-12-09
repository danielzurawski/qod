package ai.starlake.quack

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import pureconfig.ConfigSource

/** Pins the defaults, the camelCase hint and the bounds of the distributed-query block. */
class SplitConfigSpec extends AnyFlatSpec with Matchers:
  import Main.given

  "SplitConfig" should "load the spec's defaults from application.conf" in:
    val cfg = ConfigSource.default.at("quack-on-demand").loadOrThrow[ManagerConfig]
    cfg.split shouldBe SplitConfig()
    cfg.split.enabled shouldBe true
    cfg.split.minBytes shouldBe 2147483648L
    cfg.split.minSeconds shouldBe 5.0
    cfg.split.defaultSecPerGib shouldBe 2.5
    cfg.split.maxOverlap shouldBe 1.5
    cfg.split.minGain shouldBe 1.5
    cfg.split.cooldownMin shouldBe 60
    cfg.split.smallTableBytes shouldBe 1073741824L
    cfg.split.planTimeoutMs shouldBe 500
    cfg.split.gateTimeoutMs shouldBe 50
    cfg.split.learn shouldBe true

  it should "honor camelCase overlays" in:
    val cfg = ConfigSource
      .string(
        """quack-on-demand { split { enabled = false, maxOverlap = 2.0, minSeconds = 2.5, gateTimeoutMs = 30000, learn = false } }"""
      )
      .withFallback(ConfigSource.default)
      .at("quack-on-demand")
      .loadOrThrow[ManagerConfig]
    cfg.split.enabled shouldBe false
    cfg.split.maxOverlap shouldBe 2.0
    cfg.split.minSeconds shouldBe 2.5
    cfg.split.gateTimeoutMs shouldBe 30000
    cfg.split.learn shouldBe false

  it should "refuse values the planner cannot use" in:
    an[IllegalArgumentException] should be thrownBy SplitConfig(smallTableBytes = 0)
    an[IllegalArgumentException] should be thrownBy SplitConfig(maxOverlap = 0.5)
    an[IllegalArgumentException] should be thrownBy SplitConfig(minGain = 0.9)
    an[IllegalArgumentException] should be thrownBy SplitConfig(defaultSecPerGib = 0)
    an[IllegalArgumentException] should be thrownBy SplitConfig(planTimeoutMs = 0)
    an[IllegalArgumentException] should be thrownBy SplitConfig(gateTimeoutMs = 0)
    an[IllegalArgumentException] should be thrownBy SplitConfig(gateTimeoutMs = 60001)
    SplitConfig(gateTimeoutMs = 60000).gateTimeoutMs shouldBe 60000

  "EngineConfig" should "load its defaults from application.conf" in:
    val cfg = ConfigSource.default.at("quack-on-demand").loadOrThrow[ManagerConfig]
    cfg.engine shouldBe EngineConfig()
    cfg.engine.maxStages shouldBe 32
    cfg.engine.maxWorkers shouldBe 256
    cfg.engine.broadcastMaxBytes shouldBe 1073741824L
    cfg.engine.targetPartitionBytes shouldBe 536870912L
    cfg.engine.runTimeoutSec shouldBe 3600
    cfg.engine.exchangeCompression shouldBe "lz4"
    cfg.engine.dimensionMaxBytes shouldBe 67108864L

  it should "honor camelCase overlays" in:
    val cfg = ConfigSource
      .string("""quack-on-demand { engine { maxStages = 8, broadcastMaxBytes = 1024 } }""")
      .withFallback(ConfigSource.default)
      .at("quack-on-demand")
      .loadOrThrow[ManagerConfig]
    cfg.engine.maxStages shouldBe 8
    cfg.engine.broadcastMaxBytes shouldBe 1024L

  it should "refuse values the planner cannot use" in:
    an[IllegalArgumentException] should be thrownBy EngineConfig(maxStages = 1)
    an[IllegalArgumentException] should be thrownBy EngineConfig(maxWorkers = 1)
    an[IllegalArgumentException] should be thrownBy EngineConfig(maxWorkers = 257)
    an[IllegalArgumentException] should be thrownBy EngineConfig(broadcastMaxBytes = -1)
    an[IllegalArgumentException] should be thrownBy EngineConfig(targetPartitionBytes = 0)
    an[IllegalArgumentException] should be thrownBy EngineConfig(runTimeoutSec = 0)
    an[IllegalArgumentException] should be thrownBy EngineConfig(runTimeoutSec = 86401)
    an[IllegalArgumentException] should be thrownBy EngineConfig(exchangeCompression = "gzip")
    an[IllegalArgumentException] should be thrownBy EngineConfig(exchangeCompression = "LZ4")
    an[IllegalArgumentException] should be thrownBy EngineConfig(dimensionMaxBytes = -1)

  it should "take each bound itself" in:
    EngineConfig(maxStages = 2).maxStages shouldBe 2
    EngineConfig(maxWorkers = 2).maxWorkers shouldBe 2
    EngineConfig(maxWorkers = 256).maxWorkers shouldBe 256
    EngineConfig(broadcastMaxBytes = 0).broadcastMaxBytes shouldBe 0L
    EngineConfig(targetPartitionBytes = 1).targetPartitionBytes shouldBe 1L
    EngineConfig(runTimeoutSec = 1).runTimeoutSec shouldBe 1
    EngineConfig(runTimeoutSec = 86400).runTimeoutSec shouldBe 86400
    List("lz4", "zstd", "none").foreach(c =>
      EngineConfig(exchangeCompression = c).exchangeCompression shouldBe c
    )
    EngineConfig(dimensionMaxBytes = 0).dimensionMaxBytes shouldBe 0L

  it should "accept exactly the compressions a stage directive names" in:
    EngineConfig.Compressions shouldBe
      ai.starlake.quack.edge.authz.ExchangeCompression.values.map(_.wire).toSet

  it should "name each setting's variable as application.conf reads it" in:
    val conf = scala.io.Source.fromResource("application.conf").mkString
    List(
      "maxStages"            -> "QOD_ENGINE_MAX_STAGES",
      "maxWorkers"           -> "QOD_ENGINE_MAX_WORKERS",
      "broadcastMaxBytes"    -> "QOD_ENGINE_BROADCAST_MAX_BYTES",
      "targetPartitionBytes" -> "QOD_ENGINE_TARGET_PARTITION_BYTES",
      "runTimeoutSec"        -> "QOD_ENGINE_RUN_TIMEOUT_SEC",
      "exchangeCompression"  -> "QOD_ENGINE_EXCHANGE_COMPRESSION",
      "dimensionMaxBytes"    -> "QOD_ENGINE_DIMENSION_MAX_BYTES"
    ).foreach((key, env) => conf should include(key + " = ${?" + env + "}"))

  "EngineSettings.of" should "read the engine block and the two split settings it shares" in:
    val settings = ai.starlake.quack.split.engine.EngineSettings.of(
      EngineConfig(
        maxStages = 4,
        maxWorkers = 3,
        broadcastMaxBytes = 5L,
        targetPartitionBytes = 6L,
        dimensionMaxBytes = 8L
      ),
      SplitConfig(smallTableBytes = 7L, maxOverlap = 1.25)
    )
    settings shouldBe ai.starlake.quack.split.engine.EngineSettings(
      4,
      3,
      5L,
      6L,
      7L,
      1.25,
      8L,
      ai.starlake.quack.split.engine.ShareChoice.ByCost
    )
