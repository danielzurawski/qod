package ai.starlake.quack.route

import ai.starlake.quack.model.PoolKey

/** Brackets the time a statement runs against a pool, so the autoscale load estimate can attribute
  * that time to the minutes it ran in instead of to the minute the statement ended in.
  */
trait StatementLoadObserver:
  /** Registers a running statement and returns the token to pass to [[end]]. */
  def begin(key: PoolKey): Long

  /** Closes the statement of `token`. Unknown and repeated tokens are ignored. */
  def end(token: Long): Unit

  /** A statement of this pool was refused for lack of capacity that one more reader would add. */
  def refused(key: PoolKey): Unit

object StatementLoadObserver:
  val noop: StatementLoadObserver = new StatementLoadObserver:
    def begin(key: PoolKey): Long   = 0L
    def end(token: Long): Unit      = ()
    def refused(key: PoolKey): Unit = ()
