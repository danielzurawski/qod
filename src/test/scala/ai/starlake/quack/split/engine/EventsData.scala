package ai.starlake.quack.split.engine

import ai.starlake.quack.split.engine.DifferentialQueries.{pick, Schema, Source}

/** A data set unlike TPC's, for [[EngineDifferentialSpec]]: what dbgen and dsdgen never generate,
  * so the engine is not judged only on the benchmarks it was measured on. `events` holds about half
  * its rows on one user (a Zipf hot key) and NULL user and account keys; `sessions` joins it on a
  * UUID, `accounts` on a VARCHAR whose values differ only by case from the events' ones (`ac-00050`
  * against `AC-00050`); `score` is a DOUBLE, summed in any order, which only fixed queries read (a
  * generated filter on such a sum could keep a row one order of addition drops); `blocked` holds a
  * NULL, so a `NOT IN` over it answers no row. Every value is computed from the row number by
  * `hash` and `md5`, so each run builds the same rows.
  *
  * Its two catalogs ([[Layouts]]) describe the same tables written two ways: `clustered`, each
  * table's files in order of its user key (as a table written in key order: cuts on the key and
  * range moves between tables), and `arrival`, `events` in order of arrival (`event_id`) and
  * `sessions` in no order, so every one of their files holds the whole range of their user keys, as
  * a table loaded over time does: no cut on a join key, only hash and broadcast exchanges.
  */
object EventsData:

  /** The statements that build the data set (`stage_sql_diff_test --setup`). */
  val Setup: String =
    """CREATE TEMP MACRO uuid_of(x) AS CAST(substr(md5(x), 1, 8) || '-' || substr(md5(x), 9, 4) || '-' ||
      |  substr(md5(x), 13, 4) || '-' || substr(md5(x), 17, 4) || '-' || substr(md5(x), 21, 12) AS UUID);
      |CREATE TEMP MACRO unit_of(x) AS (CAST(hash(x) % 1000000 AS DOUBLE) + 1) / 1000000.0;
      |CREATE TEMP MACRO zipf_user(x) AS CAST(least(2000, floor(1.0 / unit_of(x))) AS BIGINT);
      |CREATE TABLE countries AS SELECT CAST(i AS INTEGER) AS country_id,
      |  'C' || lpad(CAST(i AS VARCHAR), 2, '0') AS country_code,
      |  ['EU', 'NA', 'APAC', 'LATAM'][1 + CAST(i % 4 AS INTEGER)] AS region
      |  FROM range(1, 21) t(i);
      |CREATE TABLE users AS SELECT i AS user_id, 'user' || i || '@example.com' AS email,
      |  ['free', 'pro', 'team', 'enterprise'][1 + CAST(hash(i * 3) % 4 AS INTEGER)] AS segment,
      |  1 + CAST(hash(i * 5) % 20 AS INTEGER) AS country_id,
      |  DATE '2020-01-01' + CAST(hash(i * 7) % 1500 AS INTEGER) AS signup,
      |  CAST(CAST(hash(i * 9) % 1000000 AS DOUBLE) / 100 AS DECIMAL(12, 2)) AS credit_limit
      |  FROM range(1, 2001) t(i);
      |CREATE TABLE accounts AS SELECT
      |  CASE WHEN i % 50 = 0 THEN 'ac-' ELSE 'AC-' END || lpad(CAST(i AS VARCHAR), 5, '0') AS account_code,
      |  ['basic', 'plus', 'gold'][1 + CAST(i % 3 AS INTEGER)] AS tier,
      |  CAST(CAST(hash(i * 11) % 100000 AS DOUBLE) / 100 AS DECIMAL(12, 2)) AS credit
      |  FROM range(1, 501) t(i);
      |CREATE TABLE sessions AS SELECT uuid_of('s' || i) AS session_id, zipf_user(i * 13) AS user_id,
      |  ['web', 'ios', 'android', 'api'][1 + CAST(hash(i * 17) % 4 AS INTEGER)] AS device,
      |  TIMESTAMP '2024-01-01' + to_seconds(CAST(hash(i * 19) % 31536000 AS BIGINT)) AS started
      |  FROM range(1, 20001) t(i);
      |CREATE TABLE events AS SELECT i AS event_id,
      |  uuid_of('s' || (1 + hash(i * 23) % 20000)) AS session_id,
      |  CASE WHEN i % 47 = 0 THEN NULL ELSE zipf_user(i * 29) END AS user_id,
      |  CASE WHEN i % 31 = 0 THEN NULL WHEN i % 37 = 0 THEN 'AC-99999'
      |    ELSE 'AC-' || lpad(CAST(1 + hash(i * 41) % 500 AS VARCHAR), 5, '0') END AS account_code,
      |  TIMESTAMP '2024-01-01' + to_seconds(i * 157) AS ts,
      |  ['view', 'click', 'purchase', 'refund', 'signup'][1 + CAST(hash(i * 43) % 5 AS INTEGER)] AS kind,
      |  CAST(CAST(hash(i * 53) % 100000 AS DOUBLE) / 100 AS DECIMAL(12, 2)) AS amount,
      |  CAST(hash(i * 59) % 1000000 AS DOUBLE) / 1000 AS score,
      |  CASE WHEN i % 3 = 0 THEN NULL ELSE CAST(1 + hash(i * 61) % 5000 AS BIGINT) END AS ref_id
      |  FROM range(1, 200001) t(i);
      |CREATE TABLE blocked AS SELECT CASE WHEN i = 5 THEN NULL ELSE CAST(i * 97 AS BIGINT) END AS user_id,
      |  'r' || i AS reason FROM range(1, 40) t(i);
      |DROP MACRO zipf_user;
      |DROP MACRO unit_of;
      |DROP MACRO uuid_of;
      |""".stripMargin

  /** What the planner reads the local estimates as: 200 thousand events as 2 billion. */
  val Scale: Long = 10000L

  private val Events = Source(
    "events",
    List("user_id", "ref_id", "event_id % 13"),
    List("kind", "account_code"),
    List("amount"),
    List("ts"),
    List(
      "kind = 'purchase'",
      "amount > 500",
      "user_id = 1",
      "(user_id IS NULL OR user_id > 100)",
      "account_code LIKE 'AC-001%'",
      "ts >= TIMESTAMP '2024-07-01'",
      "score < 250"
    ),
    List("event_id"),
    "amount > 999.5 AND kind = 'refund'"
  )

  private val Users = Source(
    "users",
    List("user_id", "country_id"),
    List("segment", "email"),
    List("credit_limit"),
    List("signup"),
    List("segment = 'pro'", "signup < DATE '2021-06-01'", "credit_limit > 5000", "user_id <= 10"),
    List("user_id"),
    "credit_limit > 9990"
  )

  private val EventsUsers = Source(
    "events JOIN users USING (user_id)",
    List("user_id", "country_id"),
    List("segment", "kind"),
    List("amount", "credit_limit"),
    List("ts", "signup"),
    List("segment = 'pro'", "user_id = 1", "signup < DATE '2021-06-01'", "kind <> 'view'"),
    List("event_id"),
    "amount > 999.5 AND segment = 'team'"
  )

  /** The UUID join: a cut cannot follow it, only a hash or a broadcast. */
  private val EventsSessions = Source(
    "events e JOIN sessions s ON e.session_id = s.session_id",
    List("e.user_id", "e.ref_id", "e.session_id"),
    List("s.device", "e.kind"),
    List("e.amount"),
    List("s.started", "e.ts"),
    List("s.device = 'ios'", "e.amount > 100", "s.started < e.ts", "e.user_id = 1"),
    List("e.event_id"),
    "e.amount > 999.5 AND s.device = 'api'"
  )

  /** The VARCHAR join, its keys differing only by case for some accounts. */
  private val EventsAccounts = Source(
    "events JOIN accounts USING (account_code)",
    List("user_id", "event_id % 11"),
    List("account_code", "tier", "kind"),
    List("amount", "credit"),
    List("ts"),
    List("tier = 'gold'", "credit > 500", "kind = 'purchase'", "account_code < 'AC-00100'"),
    List("event_id"),
    "amount > 999.5 AND tier = 'plus'"
  )

  /** A LEFT join whose unmatched rows (NULL keys, unknown and lower-case codes) stay. */
  private val EventsLeftAccounts = Source(
    "events LEFT JOIN accounts ON events.account_code = accounts.account_code AND accounts.tier = 'gold'",
    List("user_id", "event_id % 7"),
    List("events.account_code", "tier"),
    List("amount", "credit"),
    List("ts"),
    List("kind = 'refund'", "tier IS NULL", "credit > 100"),
    List("event_id"),
    "amount > 999.5 AND kind = 'click'"
  )

  private val EventsUsersCountries = Source(
    "events JOIN users USING (user_id) JOIN countries USING (country_id)",
    List("country_id", "user_id"),
    List("region", "kind", "country_code"),
    List("amount", "credit_limit"),
    List("ts"),
    List("region = 'EU'", "amount < 50", "kind = 'signup'"),
    List("event_id"),
    "amount > 999.5 AND region = 'NA'"
  )

  private val SessionsUsers = Source(
    "sessions JOIN users USING (user_id)",
    List("user_id", "country_id"),
    List("device", "segment"),
    List("credit_limit"),
    List("started", "signup"),
    List("device = 'api'", "segment <> 'free'", "user_id = 1"),
    List("session_id"),
    "credit_limit > 9990 AND device = 'api'"
  )

  private val Sources: List[Source] = List(
    Events,
    Users,
    EventsUsers,
    EventsSessions,
    EventsAccounts,
    EventsLeftAccounts,
    EventsUsersCountries,
    SessionsUsers
  )

  /** Fixed queries whose facts offer shares, each with how many consumers each share its facts
    * offer has, in share id order, as [[DifferentialQueries.Shared]] pins them over TPC-H, so that
    * the share rules hold something over the events at every seed: four scalar parts over `events`
    * (share1), on NULL keys, the hot key with a UUID counted distinct, and two account codes equal
    * but for case, which the cover's OR of the parts' predicates holds together and each part's
    * FILTER must keep apart.
    */
  val Shared: List[(DiffQuery, List[Int])] = List(
    DiffQuery(
      "share1",
      "SELECT (SELECT count(*) FROM events WHERE user_id IS NULL) AS a1, (SELECT count(DISTINCT " +
        "session_id) FROM events WHERE user_id = 1) AS a2, (SELECT count(*) FROM events WHERE " +
        "account_code = 'ac-00050') AS a3, (SELECT sum(amount) FROM events WHERE account_code = " +
        "'AC-00050') AS a4",
      true,
      "global"
    ) -> List(4)
  )

  /** Fixed queries on what the data set holds and TPC's do not: the hot key through a join, a
    * window and a FULL join; `NOT IN` over a list holding a NULL (no row) and without it; a UUID
    * counted distinct and grouped through its join; a lone count of distinct values over a join
    * already hashed on the counted key (`distinct1`, which the planner once planned on that
    * placement and qod-node's writer refused) and over a materialized CTE; VARCHAR keys equal but
    * for case, which match nothing; DOUBLE sums; an ordered top-n; and [[Shared]].
    */
  val Always: List[DiffQuery] = List(
    DiffQuery(
      "hot1",
      "SELECT u.segment AS k1, count(*) AS a1, sum(e.amount) AS a2 FROM events e JOIN users u " +
        "ON e.user_id = u.user_id WHERE e.user_id <= 3 GROUP BY u.segment",
      false,
      "group"
    ),
    DiffQuery(
      "hot2",
      "SELECT * FROM (SELECT user_id AS k1, event_id, row_number() OVER (PARTITION BY user_id " +
        "ORDER BY event_id) AS rn, sum(amount) OVER (PARTITION BY user_id) AS total FROM events) w " +
        "WHERE rn <= 2",
      false,
      "window"
    ),
    DiffQuery(
      "nullkey1",
      "SELECT count(*) AS a1, count(e.user_id) AS a2, count(b.user_id) AS a3 FROM events e " +
        "FULL JOIN blocked b ON e.user_id = b.user_id",
      true,
      "global"
    ),
    DiffQuery(
      "notin1",
      "SELECT count(*) AS a1 FROM users WHERE user_id NOT IN (SELECT user_id FROM blocked)",
      true,
      "semi"
    ),
    DiffQuery(
      "notin2",
      "SELECT count(*) AS a1 FROM users WHERE user_id NOT IN " +
        "(SELECT user_id FROM blocked WHERE user_id IS NOT NULL)",
      true,
      "semi"
    ),
    DiffQuery(
      "notin3",
      "SELECT segment AS k1, count(*) AS a1 FROM users WHERE user_id NOT IN " +
        "(SELECT user_id FROM events WHERE kind = 'refund') GROUP BY segment",
      false,
      "semi"
    ),
    DiffQuery(
      "uuid1",
      "SELECT count(DISTINCT session_id) AS a1 FROM events",
      true,
      "global"
    ),
    DiffQuery(
      "uuid2",
      "SELECT s.device AS k1, count(*) AS a1, count(DISTINCT e.session_id) AS a2 FROM events e " +
        "JOIN sessions s ON e.session_id = s.session_id GROUP BY s.device",
      false,
      "group"
    ),
    DiffQuery(
      "distinct1",
      "SELECT count(DISTINCT user_id) AS a1 FROM events JOIN users USING (user_id) WHERE kind <> 'view'",
      true,
      "global"
    ),
    DiffQuery(
      "distinct2",
      "WITH t AS MATERIALIZED (SELECT user_id, amount FROM events WHERE amount > 10) " +
        "SELECT count(DISTINCT user_id) AS a1 FROM t",
      true,
      "global"
    ),
    DiffQuery(
      "case1",
      "SELECT a.account_code AS k1, count(e.event_id) AS a1 FROM accounts a LEFT JOIN events e " +
        "ON e.account_code = a.account_code WHERE a.account_code LIKE 'ac-%' GROUP BY a.account_code",
      false,
      "group"
    ),
    DiffQuery(
      "case2",
      "SELECT count(*) AS a1 FROM events e WHERE NOT EXISTS " +
        "(SELECT 1 FROM accounts a WHERE a.account_code = e.account_code)",
      true,
      "semi"
    ),
    DiffQuery(
      "double1",
      "SELECT kind AS k1, sum(score) AS a1, avg(score) AS a2, min(score) AS a3 FROM events GROUP BY kind",
      false,
      "group"
    ),
    DiffQuery(
      "topn1",
      "SELECT event_id, user_id, amount FROM events ORDER BY amount DESC, event_id LIMIT 25",
      true,
      "topn"
    )
  ) ++ Shared.map(_._1)

  /** The events data set as [[DifferentialQueries.generate]] draws from it. */
  val Queries: Schema = Schema(
    Sources,
    Users,
    List(
      (not, rnd) =>
        s"${not}EXISTS (SELECT 1 FROM events WHERE events.user_id = users.user_id AND ${pick(rnd, Events.preds)})",
      (not, rnd) =>
        s"user_id ${not}IN (SELECT user_id FROM events WHERE ${pick(rnd, Events.preds)})",
      (not, _) => s"user_id ${not}IN (SELECT user_id FROM blocked)",
      (not, rnd) =>
        s"${not}EXISTS (SELECT 1 FROM sessions WHERE sessions.user_id = users.user_id AND " +
          s"device = '${pick(rnd, List("web", "ios", "android", "api"))}')"
    ),
    rnd =>
      s"SELECT k, count(*) AS a1, sum(v) AS a2 FROM (SELECT user_id AS k, amount AS v FROM events " +
        s"WHERE ${pick(rnd, Events.preds)} UNION ALL SELECT user_id, credit_limit FROM users " +
        s"WHERE ${pick(rnd, Users.preds)}) u GROUP BY k",
    rnd =>
      s"SELECT k FROM (SELECT account_code AS k FROM events WHERE ${pick(rnd, Events.preds)} UNION " +
        s"SELECT account_code FROM accounts WHERE tier = '${pick(rnd, List("basic", "plus", "gold"))}') u",
    key => s"SELECT amount FROM events WHERE event_id = $key",
    // No shared family: its draws read TPC-H's sources (a part no row passes compares the first
    // unique key with 0, a joined part reads join conditions written `ON a = b`), and the events'
    // keys (a UUID among them) and USING joins are not of that form.
    _ => Nil,
    Always
  )

  private val Mib = 1024L * 1024

  private def table(
      name: String,
      rows: Long,
      files: Int,
      fileBytes: Long,
      columns: String,
      sorted: Option[String],
      keys: Long,
      bounds: Vector[FakeCatalog.FileBounds] = Vector.empty
  ): FakeCatalog.Table =
    // Split before each `name:`, as a type such as decimal(12,2) holds a comma.
    val cols = columns.trim.split("\\s*,\\s*(?=[a-z_]+:)").toList.map { c =>
      val Array(n, t) = c.trim.split(":")
      n -> t
    }
    FakeCatalog.Table(name, rows, files, fileBytes, cols, sorted, keys, bounds)

  /** Each file's statistics of the user key, blank-separated: `lo-hi`, followed by `/n` when the
    * file holds n NULLs there; `-/n` for a file of NULLs only, which has no least or greatest.
    */
  private def pairs(text: String): Vector[FakeCatalog.FileBounds] =
    text.trim.split("\\s+").toVector.map { p =>
      val (range, nulls) = p.split("/") match
        case Array(r, n) => (r, n.toLong)
        case Array(r)    => (r, 0L)
      val Array(lo, hi) = range.split("-", -1)
      FakeCatalog.FileBounds(lo.toLongOption, hi.toLongOption, nulls)
    }

  /** The user keys of `events`' 100 files and of `sessions`' 20, every row written in key order,
    * the NULLs last: what `SELECT f, min(user_id), max(user_id), count(*) - count(user_id) FROM
    * (SELECT user_id, ntile(100) OVER (ORDER BY user_id NULLS LAST, event_id) f FROM events) GROUP
    * BY f` answers over [[Setup]]'s data (`ntile(20)` and `session_id` for sessions, which hold no
    * NULL). User 1 fills 48 of events' files and 10 of sessions': a cut on the key cannot spread
    * it, as it could not on such a table in DuckLake. Events' 4,255 NULLs fill its last two files
    * and part of the one before, which the range holding the NULLs must read.
    */
  private val EventsByUser = pairs(
    ("1-1 " * 48) + "1-2 " + ("2-2 " * 16) + "2-3 " + ("3-3 " * 7) + "3-4 " + ("4-4 " * 4) +
      "4-5 5-5 5-5 5-6 6-6 6-7 7-7 7-8 8-9 9-10 10-11 11-12 12-14 14-16 16-20 20-25 25-34 " +
      "34-52 52-111 111-2000/255 -/2000 -/2000"
  )
  private val SessionsByUser = pairs(
    ("1-1 " * 10) + "1-2 2-2 2-2 2-3 3-4 4-4 4-6 6-10 10-20 20-2000"
  )

  private def tables(
      eventsSorted: Option[String],
      eventsKeys: Long,
      eventsBounds: Vector[FakeCatalog.FileBounds],
      sessionsSorted: Option[String],
      sessionsBounds: Vector[FakeCatalog.FileBounds]
  ): List[FakeCatalog.Table] =
    List(
      table(
        "events",
        200000L * Scale,
        100,
        256 * Mib,
        "event_id:int64, session_id:uuid, user_id:int64, account_code:varchar, ts:timestamp, " +
          "kind:varchar, amount:decimal(12,2), score:float64, ref_id:int64",
        eventsSorted,
        eventsKeys,
        eventsBounds
      ),
      table(
        "sessions",
        20000L * Scale,
        20,
        256 * Mib,
        "session_id:uuid, user_id:int64, device:varchar, started:timestamp",
        sessionsSorted,
        2000L,
        sessionsBounds
      ),
      table(
        "users",
        2000L * Scale,
        4,
        256 * Mib,
        "user_id:int64, email:varchar, segment:varchar, country_id:int32, signup:date, " +
          "credit_limit:decimal(12,2)",
        Some("user_id"),
        2000L
      ),
      table(
        "accounts",
        500L * Scale,
        1,
        64 * Mib,
        "account_code:varchar, tier:varchar, credit:decimal(12,2)",
        None,
        500L
      ),
      table(
        "countries",
        20L,
        1,
        4096L,
        "country_id:int32, country_code:varchar, region:varchar",
        None,
        20L
      ),
      table("blocked", 39L, 1, 4096L, "user_id:int64, reason:varchar", None, 39L)
    )

  /** The catalogs the queries are planned over, by name: the same tables written in key order, and
    * in arrival order.
    */
  val Layouts: List[(String, FakeCatalog)] = List(
    "clustered" -> new FakeCatalog(
      tables(Some("user_id"), 2000L, EventsByUser, Some("user_id"), SessionsByUser)
    ),
    "arrival" -> new FakeCatalog(
      tables(Some("event_id"), 200000L, Vector.empty, None, Vector.empty)
    )
  )
