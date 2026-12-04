package ai.starlake.quack.ondemand.state

import com.zaxxer.hikari.HikariConfig

import java.sql.Connection

/** The isolation level every control-plane connection that reads or writes `qodstate_*` rows runs
  * at, whatever the server's `default_transaction_isolation` says (#416).
  *
  * The control plane's code assumes READ COMMITTED: claims that skip locked rows and re-read after
  * a wait, upserts that two replicas race (`INSERT ... ON CONFLICT`), counters several requests
  * bump at once. Under REPEATABLE READ or SERIALIZABLE, Postgres answers those with serialization
  * failures (`40001`), which fail the request or the reconcile pass, and a statement that re-reads
  * after a lock wait sees its old snapshot. So every pool pins it ([[pin(hc:* pin]] on its
  * `HikariConfig`, which Hikari applies to each connection it opens and restores when a caller
  * changes it), and so does every control-plane connection opened outside a pool for rows
  * ([[pin(c:* pin]]). Connections that only hold advisory locks (`PgPoolLocker`, `HaCoordinator`,
  * the snapshot-pin lock) read no rows and need none; Liquibase sets its own.
  */
object ReadCommitted:

  /** Pins the pool's connections to READ COMMITTED. */
  def pin(hc: HikariConfig): HikariConfig =
    hc.setTransactionIsolation("TRANSACTION_READ_COMMITTED")
    hc

  /** Pins one connection opened outside a pool to READ COMMITTED; closes it when that fails. */
  def pin(c: Connection): Connection =
    try
      c.setTransactionIsolation(Connection.TRANSACTION_READ_COMMITTED)
      c
    catch
      case t: Throwable =>
        try c.close()
        catch case _: Throwable => ()
        throw t
