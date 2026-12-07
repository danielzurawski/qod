package ai.starlake.quack.ondemand.state

import java.sql.Connection

/** The snapshots running distributed queries read (plan E), as leases on the control plane's clock:
  * a run pins its snapshot before its first fragment, renews the lease while its fragments run and
  * unpins when they end. Snapshot expiry keeps every snapshot at or after the oldest live pin of a
  * database ([[ai.starlake.quack.ondemand.catalog.PinnedSetResolver.expiryFloor]]); a pin whose run
  * died lapses with its lease.
  */
trait SplitPinStore:
  def pin(runId: String, tenant: String, tenantDb: String, snapshot: Long, leaseSec: Int): Unit
  def renew(runId: String, leaseSec: Int): Unit
  def unpin(runId: String): Unit

  /** The oldest snapshot an unexpired pin of (tenant, tenantDb) holds. */
  def floor(tenant: String, tenantDb: String): Option[Long]

  /** Removes the expired pins; how many. */
  def sweep(): Int

object SplitPinStore:

  /** A pin's lease, renewed every [[RenewSec]] while its fragments run (decision 6). */
  val LeaseSec: Int = 120
  val RenewSec: Int = 40

/** The pins in `qodstate_split_pin` (changeset 0066); expiry is judged by the database's `now()`,
  * so every replica agrees. `connect` hands out a connection the call closes.
  */
final class PostgresSplitPinStore(connect: () => Connection) extends SplitPinStore:

  private def run[A](sql: String)(bind: java.sql.PreparedStatement => A): A =
    val c = connect()
    try
      val ps = c.prepareStatement(sql)
      try bind(ps)
      finally ps.close()
    finally c.close()

  def pin(runId: String, tenant: String, tenantDb: String, snapshot: Long, leaseSec: Int): Unit =
    run(
      "INSERT INTO qodstate_split_pin (run_id, tenant, tenant_db, snapshot_id, expires_at)" +
        " VALUES (?, ?, ?, ?, now() + (? * interval '1 second'))"
    ) { ps =>
      ps.setString(1, runId)
      ps.setString(2, tenant)
      ps.setString(3, tenantDb)
      ps.setLong(4, snapshot)
      ps.setInt(5, leaseSec)
      ps.executeUpdate()
    }: Unit

  def renew(runId: String, leaseSec: Int): Unit =
    run(
      "UPDATE qodstate_split_pin SET expires_at = now() + (? * interval '1 second')" +
        " WHERE run_id = ?"
    ) { ps =>
      ps.setInt(1, leaseSec)
      ps.setString(2, runId)
      ps.executeUpdate()
    }: Unit

  def unpin(runId: String): Unit =
    run("DELETE FROM qodstate_split_pin WHERE run_id = ?") { ps =>
      ps.setString(1, runId)
      ps.executeUpdate()
    }: Unit

  def floor(tenant: String, tenantDb: String): Option[Long] =
    run(
      "SELECT min(snapshot_id) FROM qodstate_split_pin" +
        " WHERE tenant = ? AND tenant_db = ? AND expires_at > now()"
    ) { ps =>
      ps.setString(1, tenant)
      ps.setString(2, tenantDb)
      val rs = ps.executeQuery()
      try
        rs.next()
        val v = rs.getLong(1)
        if rs.wasNull() then None else Some(v)
      finally rs.close()
    }

  def sweep(): Int =
    run("DELETE FROM qodstate_split_pin WHERE expires_at <= now()")(_.executeUpdate())
