package ai.starlake.quack.split.engine

import ai.starlake.quack.{EngineConfig, SplitConfig}

/** What the planner reads of the configuration: the engine block (the dimension bound of key range
  * reads included) and the two split settings it shares with plan B (a small table's bytes, a cut's
  * overlap).
  */
final case class EngineSettings(
    maxStages: Int,
    maxWorkers: Int,
    broadcastMaxBytes: Long,
    targetPartitionBytes: Long,
    smallTableBytes: Long,
    maxOverlap: Double,
    dimensionMaxBytes: Long
)

object EngineSettings:
  def of(engine: EngineConfig, split: SplitConfig): EngineSettings =
    EngineSettings(
      engine.maxStages,
      engine.maxWorkers,
      engine.broadcastMaxBytes,
      engine.targetPartitionBytes,
      split.smallTableBytes,
      split.maxOverlap,
      engine.dimensionMaxBytes
    )

  /** The defaults of both blocks. */
  val Default: EngineSettings = of(EngineConfig(), SplitConfig())
