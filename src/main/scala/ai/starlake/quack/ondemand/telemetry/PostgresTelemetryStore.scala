package ai.starlake.quack.ondemand.telemetry

import com.typesafe.scalalogging.LazyLogging
import com.zaxxer.hikari.{HikariConfig, HikariDataSource}
import io.circe.parser.decode
import io.circe.syntax.*

import java.sql.{Connection, PreparedStatement, Timestamp}
import java.time.Instant
import scala.collection.mutable.ListBuffer

/** Postgres-backed [[TelemetryStore]]. Assumes the schema produced by changelog `0018-audit.yaml`
  * is already in place (run [[ai.starlake.quack.ondemand.state.LiquibaseRunner LiquibaseRunner]]
  * first).
  *
  * Connections come from a HikariCP pool (size [[poolSize]], default 5, minimum idle 1). Call
  * [[close]] on shutdown to release idle connections.
  */
final class PostgresTelemetryStore(
    jdbcUrl: String,
    user: String,
    password: String,
    poolSize: Int = 5
) extends TelemetryStore
    with LazyLogging:

  Class.forName("org.postgresql.Driver")

  private val dataSource: HikariDataSource =
    val hc = new HikariConfig()
    hc.setJdbcUrl(jdbcUrl)
    hc.setUsername(user)
    hc.setPassword(password)
    hc.setMaximumPoolSize(poolSize)
    hc.setMinimumIdle(1)
    hc.setConnectionTimeout(5000)
    hc.setPoolName("qod-telemetry")
    new HikariDataSource(ai.starlake.quack.ondemand.state.ReadCommitted.pin(hc))

  private def withConn[A](f: Connection => A): A =
    val c = dataSource.getConnection
    try f(c)
    finally c.close()

  val enabled = true

  /** Runs an append in a transaction holding the table's append lock, so appends to one table
    * commit one at a time, across replicas too. Ids are assigned at insert: without this, a reader
    * walking forward with `after` could pass an id whose lower neighbor has not committed yet and
    * never see that row.
    */
  private def serializedAppend(lockKey: Int)(f: Connection => Unit): Unit =
    withConn { c =>
      c.setAutoCommit(false)
      try
        val lock = c.prepareStatement("SELECT pg_advisory_xact_lock(?, ?)")
        try
          lock.setInt(1, PostgresTelemetryStore.AppendLockClass)
          lock.setInt(2, lockKey)
          lock.execute()
        finally lock.close()
        f(c)
        c.commit()
      catch
        case t: Throwable =>
          try c.rollback()
          catch case _: Throwable => ()
          throw t
      finally c.setAutoCommit(true)
    }

  private def orderOf(afterId: Option[Long]): String = if afterId.isDefined then "ASC" else "DESC"

  override def appendAudit(events: List[AuditEvent]): Unit =
    if events.nonEmpty then
      serializedAppend(PostgresTelemetryStore.AuditAppendLock) { c =>
        val ps = c.prepareStatement(
          "INSERT INTO qodstate_audit" +
            " (ts, family, actor, actor_realm, tenant, action, target, outcome, origin, detail, pat_id)" +
            " VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?::jsonb, ?)"
        )
        try
          events.foreach { e =>
            ps.setTimestamp(1, Timestamp.from(e.ts))
            ps.setString(2, e.family)
            ps.setString(3, e.actor)
            ps.setString(4, e.actorRealm)
            ps.setString(5, e.tenant.orNull)
            ps.setString(6, e.action)
            ps.setString(7, e.target.orNull)
            ps.setString(8, e.outcome)
            ps.setString(9, e.origin)
            ps.setString(10, e.detail.asJson.noSpaces)
            ps.setString(11, e.patId.orNull)
            ps.addBatch()
          }
          ps.executeBatch()
        finally ps.close()
      }

  /** How a query treats rows whose `tenant` column is NULL (system-scope audit events). The
    * statement/rollup tables never carry NULL tenants, so their queries use [[NullTenants.Ignore]].
    */
  private enum NullTenants:
    case Ignore  // tenant is never null in this table: no null handling at all
    case Exclude // hide null-tenant rows (tenant admins must not see system events)
    case Include // null-tenant rows visible (superuser), or selected exactly (noTenant=true)

  /** WHERE fragment + binder for the tenant-scope filter, shared by every query method so the
    * scoping SQL cannot drift between telemetry surfaces:
    *   - `Some(empty)` matches nothing (or exactly the null-tenant rows under `Include`),
    *   - `Some(ts)` pins to `tenant IN (...)` (OR IS NULL under `Include`),
    *   - `None` leaves the query unrestricted (or excludes null rows under `Exclude`).
    */
  private def tenantFragment(
      tenants: Option[Set[String]],
      nulls: NullTenants = NullTenants.Ignore
  ): Option[(String, (PreparedStatement, Int) => Int)] =
    tenants match
      case Some(ts) if ts.isEmpty =>
        val frag = if nulls == NullTenants.Include then "tenant IS NULL" else "FALSE"
        Some((frag, (_, i) => i))
      case Some(ts) =>
        val tenantList   = ts.toList
        val placeholders = tenantList.map(_ => "?").mkString(", ")
        val frag         =
          if nulls == NullTenants.Include then s"(tenant IN ($placeholders) OR tenant IS NULL)"
          else s"tenant IN ($placeholders)"
        Some(
          (
            frag,
            (ps, i) => {
              tenantList.zipWithIndex.foreach { case (t, o) => ps.setString(i + o, t) }
              i + tenantList.size
            }
          )
        )
      case None =>
        if nulls == NullTenants.Exclude then Some(("tenant IS NOT NULL", (_, i) => i))
        else None

  override def listAudit(q: AuditQuery): List[AuditRow] =
    withConn { c =>
      // Each part: (sql_fragment, setter(ps, startIdx) => nextIdx).
      // Parts are collected in order, then the SQL is assembled and parameters bound
      // sequentially with a running counter.
      val parts = List.newBuilder[(String, (PreparedStatement, Int) => Int)]

      q.family.foreach { v =>
        parts += (("family = ?", (ps, i) => { ps.setString(i, v); i + 1 }))
      }
      q.actor.foreach { v =>
        parts += (("actor = ?", (ps, i) => { ps.setString(i, v); i + 1 }))
      }
      q.action.foreach { v =>
        parts += (("action = ?", (ps, i) => { ps.setString(i, v); i + 1 }))
      }
      q.q.foreach { v =>
        val pat = s"%$v%"
        parts += ((
          "(action LIKE ? OR target LIKE ?)",
          (ps, i) => {
            ps.setString(i, pat); ps.setString(i + 1, pat); i + 2
          }
        ))
      }
      q.from.foreach { v =>
        parts += (("ts >= ?", (ps, i) => { ps.setTimestamp(i, Timestamp.from(v)); i + 1 }))
      }
      q.to.foreach { v =>
        parts += (("ts < ?", (ps, i) => { ps.setTimestamp(i, Timestamp.from(v)); i + 1 }))
      }
      q.beforeId.foreach { v =>
        parts += (("id < ?", (ps, i) => { ps.setLong(i, v); i + 1 }))
      }
      q.afterId.foreach { v =>
        parts += (("id > ?", (ps, i) => { ps.setLong(i, v); i + 1 }))
      }
      val nulls = if q.includeNullTenant then NullTenants.Include else NullTenants.Exclude
      tenantFragment(q.tenants, nulls).foreach(parts += _)

      val builtParts = parts.result()
      val whereSql   =
        if builtParts.isEmpty then ""
        else builtParts.map(_._1).mkString(" WHERE ", " AND ", "")
      val limitVal = math.max(1, math.min(q.limit, 500))
      val sql      =
        "SELECT id, ts, family, actor, actor_realm, tenant, action, target, outcome, origin," +
          " detail::text, pat_id" +
          s" FROM qodstate_audit$whereSql ORDER BY id ${orderOf(q.afterId)} LIMIT $limitVal"
      val ps = c.prepareStatement(sql)
      try
        builtParts.foldLeft(1) { case (idx, (_, setter)) => setter(ps, idx) }
        val rs  = ps.executeQuery()
        val out = ListBuffer.empty[AuditRow]
        while rs.next() do
          out += AuditRow(
            rs.getLong("id"),
            AuditEvent(
              rs.getTimestamp("ts").toInstant,
              rs.getString("family"),
              rs.getString("actor"),
              rs.getString("actor_realm"),
              Option(rs.getString("tenant")),
              rs.getString("action"),
              Option(rs.getString("target")),
              rs.getString("outcome"),
              rs.getString("origin"),
              decode[Map[String, String]](rs.getString("detail")).getOrElse(Map.empty),
              Option(rs.getString("pat_id"))
            )
          )
        out.toList
      finally ps.close()
    }

  override def purgeAudit(olderThan: Instant): Int =
    withConn { c =>
      val ps = c.prepareStatement("DELETE FROM qodstate_audit WHERE ts < ?")
      try
        ps.setTimestamp(1, Timestamp.from(olderThan))
        ps.executeUpdate()
      finally ps.close()
    }

  // --- Statement history -------------------------------------------------- //

  override def appendStatements(events: List[StatementEvent]): Unit =
    if events.nonEmpty then
      serializedAppend(PostgresTelemetryStore.StatementAppendLock) { c =>
        val ps = c.prepareStatement(
          "INSERT INTO qodstate_stmt_history" +
            " (ts, username, tenant, pool, node_id, sql, status, duration_ms, prepare_ms, error, pat_id," +
            " tenant_db, shape, run_mode, fragments, bytes_read, split_reason, pipeline_breaker, tasks, compute_ms," +
            " run_profile)" +
            " VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, CAST(? AS jsonb), ?," +
            " CAST(? AS jsonb))"
        )
        try
          events.foreach { e =>
            ps.setTimestamp(1, Timestamp.from(e.ts))
            ps.setString(2, e.username)
            ps.setString(3, e.tenant)
            ps.setString(4, e.pool)
            ps.setString(5, e.nodeId)
            ps.setString(6, e.sql)
            ps.setString(7, e.status)
            ps.setLong(8, e.durationMs)
            ps.setObject(
              9,
              e.prepareMs.map(java.lang.Long.valueOf).orNull,
              java.sql.Types.BIGINT
            )
            ps.setString(10, e.error.orNull)
            ps.setString(11, e.patId.orNull)
            ps.setString(12, e.tenantDb.orNull)
            ps.setString(13, e.shape.orNull)
            ps.setString(14, e.runMode)
            ps.setObject(
              15,
              e.fragments.map(java.lang.Integer.valueOf).orNull,
              java.sql.Types.INTEGER
            )
            ps.setObject(
              16,
              e.bytesRead.map(java.lang.Long.valueOf).orNull,
              java.sql.Types.BIGINT
            )
            ps.setString(17, e.splitReason.orNull)
            ps.setBoolean(18, e.pipelineBreaker)
            ps.setString(19, StatementTask.toJson(e.tasks).orNull)
            ps.setObject(
              20,
              e.computeMs.map(java.lang.Long.valueOf).orNull,
              java.sql.Types.BIGINT
            )
            ps.setString(21, e.runProfile.orNull)
            ps.addBatch()
          }
          ps.executeBatch()
        finally ps.close()
      }

  override def searchStatements(q: StatementQuery): List[StatementRow] =
    withConn { c =>
      // Each part: (sql_fragment, setter(ps, startIdx) => nextIdx).
      // Parts are collected in order, then the SQL is assembled and parameters bound
      // sequentially with a running counter.
      val parts = List.newBuilder[(String, (PreparedStatement, Int) => Int)]

      tenantFragment(q.tenants).foreach(parts += _)

      q.pool.foreach { v =>
        parts += (("pool = ?", (ps, i) => { ps.setString(i, v); i + 1 }))
      }
      q.user.foreach { v =>
        parts += (("username = ?", (ps, i) => { ps.setString(i, v); i + 1 }))
      }
      q.status.foreach { v =>
        parts += (("status = ?", (ps, i) => { ps.setString(i, v); i + 1 }))
      }
      q.q.foreach { v =>
        val pat = s"%$v%"
        parts += (("sql LIKE ?", (ps, i) => { ps.setString(i, pat); i + 1 }))
      }
      q.from.foreach { v =>
        parts += (("ts >= ?", (ps, i) => { ps.setTimestamp(i, Timestamp.from(v)); i + 1 }))
      }
      q.to.foreach { v =>
        parts += (("ts < ?", (ps, i) => { ps.setTimestamp(i, Timestamp.from(v)); i + 1 }))
      }
      q.beforeId.foreach { v =>
        parts += (("id < ?", (ps, i) => { ps.setLong(i, v); i + 1 }))
      }
      q.afterId.foreach { v =>
        parts += (("id > ?", (ps, i) => { ps.setLong(i, v); i + 1 }))
      }

      val builtParts = parts.result()
      val whereSql   =
        if builtParts.isEmpty then ""
        else builtParts.map(_._1).mkString(" WHERE ", " AND ", "")
      val limitVal = math.max(1, math.min(q.limit, 500))
      val sql      =
        s"SELECT $StatementColumns" +
          s" FROM qodstate_stmt_history$whereSql ORDER BY id ${orderOf(q.afterId)} LIMIT $limitVal"
      val ps = c.prepareStatement(sql)
      try
        builtParts.foldLeft(1) { case (idx, (_, setter)) => setter(ps, idx) }
        val rs  = ps.executeQuery()
        val out = ListBuffer.empty[StatementRow]
        while rs.next() do out += statementRowOf(rs, runProfile = None)
        out.toList
      finally ps.close()
    }

  override def statementById(id: Long): Option[StatementRow] =
    withConn { c =>
      val ps = c.prepareStatement(
        s"SELECT $StatementColumns, run_profile::text AS run_profile" +
          " FROM qodstate_stmt_history WHERE id = ?"
      )
      try
        ps.setLong(1, id)
        val rs = ps.executeQuery()
        if rs.next() then Some(statementRowOf(rs, runProfile = Option(rs.getString("run_profile"))))
        else None
      finally ps.close()
    }

  /** The columns a statement row is read from (never `run_profile`, which only [[statementById]]
    * reads).
    */
  private val StatementColumns: String =
    "id, ts, username, tenant, pool, node_id, sql," +
      " status, duration_ms, prepare_ms, error, pat_id," +
      " tenant_db, shape, run_mode, fragments, bytes_read, split_reason, pipeline_breaker," +
      " tasks::text AS tasks, compute_ms"

  private def statementRowOf(rs: java.sql.ResultSet, runProfile: Option[String]): StatementRow =
    def long(column: String): Option[Long] =
      val v = rs.getLong(column)
      if rs.wasNull() then None else Some(v)
    val fragments = {
      val v = rs.getInt("fragments")
      if rs.wasNull() then None else Some(v)
    }
    StatementRow(
      rs.getLong("id"),
      StatementEvent(
        rs.getTimestamp("ts").toInstant,
        rs.getString("username"),
        rs.getString("tenant"),
        rs.getString("pool"),
        rs.getString("node_id"),
        rs.getString("sql"),
        rs.getLong("duration_ms"),
        long("prepare_ms"),
        rs.getString("status"),
        Option(rs.getString("error")),
        Option(rs.getString("pat_id")),
        tenantDb = Option(rs.getString("tenant_db")),
        shape = Option(rs.getString("shape")),
        runMode = rs.getString("run_mode"),
        fragments = fragments,
        bytesRead = long("bytes_read"),
        splitReason = Option(rs.getString("split_reason")),
        pipelineBreaker = rs.getBoolean("pipeline_breaker"),
        tasks = StatementTask.fromJson(Option(rs.getString("tasks"))),
        computeMs = long("compute_ms"),
        runProfile = runProfile
      )
    )

  override def recentMeasuredRuns(perShape: Int, limit: Int): List[MeasuredRun] =
    withConn { c =>
      // The partial index idx_qodstate_stmt_history_measured (0065) holds exactly these rows. The
      // window runs over all of them before the LIMIT (bounded by history retention); the timeout
      // keeps a slow control plane from holding the boot, whose caller then starts empty.
      val ps = c.prepareStatement(
        "SELECT tenant, tenant_db, pool, shape, duration_ms, bytes_read FROM (" +
          "SELECT tenant, tenant_db, pool, shape, duration_ms, bytes_read, ts, id, row_number() OVER" +
          " (PARTITION BY tenant, tenant_db, pool, shape ORDER BY ts DESC, id DESC) AS n" +
          " FROM qodstate_stmt_history WHERE bytes_read > 0 AND run_mode = 'one_node'" +
          " AND status = 'ok' AND shape IS NOT NULL AND tenant_db IS NOT NULL AND pipeline_breaker) r" +
          " WHERE n <= ? ORDER BY ts DESC, id DESC LIMIT ?"
      )
      try
        ps.setQueryTimeout(PostgresTelemetryStore.MeasuredRunsTimeoutSec)
        ps.setInt(1, perShape)
        ps.setInt(2, limit)
        val rs  = ps.executeQuery()
        val out = ListBuffer.empty[MeasuredRun]
        while rs.next() do
          out += MeasuredRun(
            rs.getString(1),
            rs.getString(2),
            rs.getString(3),
            rs.getString(4),
            rs.getLong(5),
            rs.getLong(6)
          )
        out.toList.reverse
      finally ps.close()
    }

  override def purgeStatements(olderThan: Instant): Int =
    withConn { c =>
      val ps = c.prepareStatement("DELETE FROM qodstate_stmt_history WHERE ts < ?")
      try
        ps.setTimestamp(1, Timestamp.from(olderThan))
        ps.executeUpdate()
      finally ps.close()
    }

  // --- Rollup watermark ----------------------------------------------------- //

  override def rollupWatermark(): Option[Instant] =
    withConn { c =>
      val ps = c.prepareStatement(
        "SELECT last_rolled_ts FROM qodstate_rollup_watermark WHERE id = 1"
      )
      try
        val rs = ps.executeQuery()
        if rs.next() then Some(rs.getTimestamp(1).toInstant) else None
      finally ps.close()
    }

  override def advanceRollupWatermark(to: Instant): Unit =
    withConn { c =>
      val ps = c.prepareStatement(
        "INSERT INTO qodstate_rollup_watermark (id, last_rolled_ts) VALUES (1, ?)" +
          " ON CONFLICT (id) DO UPDATE SET last_rolled_ts = EXCLUDED.last_rolled_ts"
      )
      try
        ps.setTimestamp(1, Timestamp.from(to))
        ps.executeUpdate()
      finally ps.close()
    }

  // --- Rollup recompute ----------------------------------------------------- //

  /** Fetch the minimum ts in qodstate_stmt_history, or None when the table is empty. Used as the
    * `oldestRaw` by-name argument to [[RollupMath.hourWindow]] when no watermark is present.
    */
  private def fetchOldestRaw(): Option[Instant] =
    withConn { c =>
      val ps = c.prepareStatement("SELECT min(ts) FROM qodstate_stmt_history")
      try
        val rs = ps.executeQuery()
        if rs.next() then
          val ts = rs.getTimestamp(1)
          if rs.wasNull() then None else Some(ts.toInstant)
        else None
      finally ps.close()
    }

  override def recomputeRollups(fromExclusive: Option[Instant], toInclusive: Instant): Unit =
    RollupMath.hourWindow(fromExclusive, toInclusive, fetchOldestRaw()) match
      case None           => ()
      case Some((lo, hi)) =>
        val (dlo, dhi) = RollupMath.dayWindow((lo, hi))
        withConn { c =>
          c.setAutoCommit(false)
          try
            // -- Delete + insert hourly buckets -------------------------------- //
            val delHour = c.prepareStatement(
              "DELETE FROM qodstate_stmt_rollup" +
                " WHERE granularity = 'hour' AND bucket_start >= ? AND bucket_start < ?"
            )
            try
              delHour.setTimestamp(1, Timestamp.from(lo))
              delHour.setTimestamp(2, Timestamp.from(hi))
              delHour.executeUpdate()
            finally delHour.close()

            val insHour = c.prepareStatement(
              "INSERT INTO qodstate_stmt_rollup" +
                " (bucket_start, granularity, tenant, pool, username," +
                "  stmt_count, error_count, denied_count, engine_ms_sum, compute_ms_sum," +
                "  p50_ms, p95_ms, p99_ms)" +
                // date_trunc on a timestamptz truncates in the session timezone; the
                // AT TIME ZONE 'UTC' round-trip pins truncation to UTC boundaries so
                // bucket_start matches RollupMath.hourFloor regardless of server TZ.
                " SELECT date_trunc('hour', ts AT TIME ZONE 'UTC') AT TIME ZONE 'UTC'," +
                "   'hour', tenant, pool, ''," +
                "   count(*)," +
                "   count(*) FILTER (WHERE status NOT IN ('ok', 'denied'))," +
                "   count(*) FILTER (WHERE status = 'denied')," +
                "   COALESCE(sum(duration_ms), 0)," +
                // Compute time beside the wall time (plan E, decision 25): a distributed run's every
                // task. engine_ms_sum stays the time callers waited, which tenant users read.
                "   COALESCE(sum(COALESCE(compute_ms, duration_ms)), 0)," +
                "   percentile_cont(0.5)  WITHIN GROUP (ORDER BY duration_ms)," +
                "   percentile_cont(0.95) WITHIN GROUP (ORDER BY duration_ms)," +
                "   percentile_cont(0.99) WITHIN GROUP (ORDER BY duration_ms)" +
                " FROM qodstate_stmt_history" +
                " WHERE ts >= ? AND ts < ?" +
                " GROUP BY 1, tenant, pool"
            )
            try
              insHour.setTimestamp(1, Timestamp.from(lo))
              insHour.setTimestamp(2, Timestamp.from(hi))
              insHour.executeUpdate()
            finally insHour.close()

            // -- Delete + insert daily buckets --------------------------------- //
            val delDay = c.prepareStatement(
              "DELETE FROM qodstate_stmt_rollup" +
                " WHERE granularity = 'day' AND bucket_start >= ? AND bucket_start < ?"
            )
            try
              delDay.setTimestamp(1, Timestamp.from(dlo))
              delDay.setTimestamp(2, Timestamp.from(dhi))
              delDay.executeUpdate()
            finally delDay.close()

            val insDay = c.prepareStatement(
              "INSERT INTO qodstate_stmt_rollup" +
                " (bucket_start, granularity, tenant, pool, username," +
                "  stmt_count, error_count, denied_count, engine_ms_sum, compute_ms_sum," +
                "  p50_ms, p95_ms, p99_ms)" +
                " SELECT date_trunc('day', ts AT TIME ZONE 'UTC') AT TIME ZONE 'UTC'," +
                "   'day', tenant, pool, username," +
                "   count(*)," +
                "   count(*) FILTER (WHERE status NOT IN ('ok', 'denied'))," +
                "   count(*) FILTER (WHERE status = 'denied')," +
                "   COALESCE(sum(duration_ms), 0)," +
                // Compute time beside the wall time (plan E, decision 25): a distributed run's every
                // task. engine_ms_sum stays the time callers waited, which tenant users read.
                "   COALESCE(sum(COALESCE(compute_ms, duration_ms)), 0)," +
                "   NULL, NULL, NULL" +
                " FROM qodstate_stmt_history" +
                " WHERE ts >= ? AND ts < ?" +
                " GROUP BY 1, tenant, pool, username"
            )
            try
              insDay.setTimestamp(1, Timestamp.from(dlo))
              insDay.setTimestamp(2, Timestamp.from(dhi))
              insDay.executeUpdate()
            finally insDay.close()

            c.commit()
          catch
            case t: Throwable =>
              try c.rollback()
              catch case _: Throwable => ()
              throw t
          finally c.setAutoCommit(true)
        }

  // --- Rollup query --------------------------------------------------------- //

  override def queryRollups(q: RollupQuery): List[RollupBucket] =
    withConn { c =>
      val parts = List.newBuilder[(String, (PreparedStatement, Int) => Int)]

      parts += (("granularity = ?", (ps, i) => { ps.setString(i, q.granularity); i + 1 }))

      tenantFragment(q.tenants).foreach(parts += _)

      q.pool.foreach { v =>
        parts += (("pool = ?", (ps, i) => { ps.setString(i, v); i + 1 }))
      }
      q.from.foreach { v =>
        parts += ((
          "bucket_start >= ?",
          (ps, i) => { ps.setTimestamp(i, Timestamp.from(v)); i + 1 }
        ))
      }
      q.to.foreach { v =>
        parts += ((
          "bucket_start < ?",
          (ps, i) => { ps.setTimestamp(i, Timestamp.from(v)); i + 1 }
        ))
      }

      val builtParts = parts.result()
      val whereSql   = builtParts.map(_._1).mkString(" WHERE ", " AND ", "")
      val sql        =
        "SELECT bucket_start, granularity, tenant, pool, username," +
          " stmt_count, error_count, denied_count, engine_ms_sum, p50_ms, p95_ms, p99_ms," +
          " COALESCE(compute_ms_sum, engine_ms_sum) AS compute_ms_sum" +
          s" FROM qodstate_stmt_rollup$whereSql" +
          " ORDER BY bucket_start ASC, tenant ASC, pool ASC, username ASC"
      val ps = c.prepareStatement(sql)
      try
        builtParts.foldLeft(1) { case (idx, (_, setter)) => setter(ps, idx) }
        val rs  = ps.executeQuery()
        val out = ListBuffer.empty[RollupBucket]
        while rs.next() do
          def optDouble(col: String): Option[Double] =
            val v = rs.getDouble(col)
            if rs.wasNull() then None else Some(v)
          out += RollupBucket(
            bucketStart = rs.getTimestamp("bucket_start").toInstant,
            granularity = rs.getString("granularity"),
            tenant = rs.getString("tenant"),
            pool = rs.getString("pool"),
            username = rs.getString("username"),
            stmtCount = rs.getLong("stmt_count"),
            errorCount = rs.getLong("error_count"),
            deniedCount = rs.getLong("denied_count"),
            engineMsSum = rs.getLong("engine_ms_sum"),
            p50Ms = optDouble("p50_ms"),
            p95Ms = optDouble("p95_ms"),
            p99Ms = optDouble("p99_ms"),
            computeMsSum = rs.getLong("compute_ms_sum")
          )
        out.toList
      finally ps.close()
    }

  // --- Rollup purge --------------------------------------------------------- //

  override def purgeRollups(granularity: String, olderThan: Instant): Int =
    withConn { c =>
      val ps = c.prepareStatement(
        "DELETE FROM qodstate_stmt_rollup WHERE granularity = ? AND bucket_start < ?"
      )
      try
        ps.setString(1, granularity)
        ps.setTimestamp(2, Timestamp.from(olderThan))
        ps.executeUpdate()
      finally ps.close()
    }

  override def queryUsage(q: UsageQuery): UsageResult =
    require(
      q.groupBy == "tenant" || q.groupBy == "pool" || q.groupBy == "user",
      s"unknown groupBy: ${q.groupBy}"
    )
    withConn { c =>
      val keyCols = q.groupBy match
        case "pool" => "tenant, pool"
        case "user" => "tenant, username"
        case _      => "tenant"
      val keyCount = if q.groupBy == "tenant" then 1 else 2

      // Tenant-scope fragment is shared by the aggregate query and the dataStart query.
      val tenantPart = tenantFragment(q.tenants)

      val parts = List.newBuilder[(String, (PreparedStatement, Int) => Int)]
      parts += (("granularity = 'day'", (_, i) => i))
      tenantPart.foreach(parts += _)
      q.pool.foreach { v =>
        parts += (("pool = ?", (ps, i) => { ps.setString(i, v); i + 1 }))
      }
      parts += ((
        "bucket_start >= ?",
        (ps, i) => { ps.setTimestamp(i, Timestamp.from(q.from)); i + 1 }
      ))
      parts += ((
        "bucket_start < ?",
        (ps, i) => { ps.setTimestamp(i, Timestamp.from(q.to)); i + 1 }
      ))

      val builtParts = parts.result()
      val whereSql   = builtParts.map(_._1).mkString(" WHERE ", " AND ", "")
      val sql        =
        s"SELECT $keyCols, bucket_start," +
          " sum(stmt_count), sum(error_count), sum(denied_count), sum(engine_ms_sum)," +
          " sum(COALESCE(compute_ms_sum, engine_ms_sum))" +
          s" FROM qodstate_stmt_rollup$whereSql" +
          s" GROUP BY $keyCols, bucket_start" +
          s" ORDER BY $keyCols, bucket_start"
      val ps = c.prepareStatement(sql)
      try
        builtParts.foldLeft(1) { case (i, (_, bind)) => bind(ps, i) }
        val rs   = ps.executeQuery()
        val rows = ListBuffer.empty[UsageMath.DayRow]
        try
          while rs.next() do
            val tenant = rs.getString(1)
            val second = if keyCount == 2 then rs.getString(2) else ""
            rows += UsageMath.DayRow(
              tenant = tenant,
              pool = if q.groupBy == "pool" then second else "",
              username = if q.groupBy == "user" then second else "",
              day = rs.getTimestamp(keyCount + 1).toInstant,
              statements = rs.getLong(keyCount + 2),
              errors = rs.getLong(keyCount + 3),
              denied = rs.getLong(keyCount + 4),
              engineMs = rs.getLong(keyCount + 5),
              computeMs = rs.getLong(keyCount + 6)
            )
        finally rs.close()

        // dataStart: oldest daily bucket in the same tenant scope (period and pool ignored;
        // it marks the retention edge, not the current filter).
        val dsParts = List(("granularity = 'day'", (_: PreparedStatement, i: Int) => i)) ++
          tenantPart.toList
        val dsWhere = dsParts.map(_._1).mkString(" WHERE ", " AND ", "")
        val dsPs    =
          c.prepareStatement(s"SELECT min(bucket_start) FROM qodstate_stmt_rollup$dsWhere")
        val dataStart =
          try
            dsParts.foldLeft(1) { case (i, (_, bind)) => bind(dsPs, i) }
            val dsRs = dsPs.executeQuery()
            try
              if dsRs.next() then Option(dsRs.getTimestamp(1)).map(_.toInstant)
              else None
            finally dsRs.close()
          finally dsPs.close()

        UsageResult(UsageMath.fold(q.groupBy, rows.toList), dataStart)
      finally ps.close()
    }

  override def close(): Unit = if !dataSource.isClosed then dataSource.close()

object PostgresTelemetryStore:

  /** The boot load's bound: past it the query fails and the shape statistics start empty. */
  val MeasuredRunsTimeoutSec = 30

  /** Class of the append locks, in the two-int advisory key space (see `PatStore.LockClass`). */
  val AppendLockClass: Int = 0x51544c4d // "QTLM"

  /** Second key of the lock serializing appends to `qodstate_audit`. */
  val AuditAppendLock: Int = 1

  /** Second key of the lock serializing appends to `qodstate_stmt_history`. */
  val StatementAppendLock: Int = 2
