package ai.starlake.quack.split.engine

import ai.starlake.quack.edge.policy.StatementExcerpt
import ai.starlake.quack.ondemand.rbac.EffectiveSet
import ai.starlake.quack.ondemand.telemetry.StatementTask

/** The names an engine run records: its run modes in statement history and its tasks' modes, and
  * what of a run is kept for whom.
  */
object EngineRun:

  /** History's `run_mode` of a run whose final stage answered, or that was killed. */
  val RunMode = "engine"

  /** History's `run_mode` of a run that ended before its answer's first byte, the statement then
    * run on one node.
    */
  val RerunMode = "engine_rerun"

  /** A producer task's mode. */
  val StageTask: String = StatementTask.Stage

  /** The final stage's mode. */
  val FinalTask: String = StatementTask.Final

  /** Whether a run's shape is kept for `effectiveSet`'s principal: its stage count, tasks and run
    * profile in statement history (`fragments`, `tasks`), the bytes the split decision measured
    * (`bytesRead`, on a one-node row too), and the meters `qod_engine_stages` and
    * `qod_engine_tasks_total`. Not for a principal holding column or row policies (neither a
    * superuser nor the system principal, as [[StatementExcerpt.withheldFor]] reads it): the planner
    * measures a statement's tables before any row predicate applies (the catalog's files and
    * DuckDB's estimates), so the bytes it measures and the stages and tasks it plans follow rows
    * the policies hide, and the history row is the principal's own to read while `/metrics` answers
    * anyone. The run mode and the compute time stay: usage metering reads them.
    */
  def shapeShown(effectiveSet: Option[EffectiveSet]): Boolean =
    !StatementExcerpt.withheldFor(effectiveSet)
