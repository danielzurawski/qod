package ai.starlake.quack.ondemand.api

import ai.starlake.quack.ondemand.auth.SessionScope
import ai.starlake.quack.ondemand.telemetry.{StatementEvent, StatementQuery}
import ai.starlake.quack.ondemand.telemetry.testkit.RecordingTelemetryStore
import cats.effect.unsafe.implicits.global
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.time.Instant

/** `GET /api/history/statements/{id}/run`: the admin route answering how one distributed statement
  * ran, under the history list's tenant scope.
  */
class HistoryHandlersSpec extends AnyFlatSpec with Matchers:

  private val Profile = """{"v":1,"wallMs":10,"stages":[],"exchanges":[],"tasks":[]}"""

  private def event(tenant: String, sql: String): StatementEvent =
    StatementEvent(
      Instant.parse("2026-12-04T10:00:00Z"),
      "carol",
      tenant,
      "bi",
      "n1",
      sql,
      5L,
      None,
      "ok",
      None
    )

  private val store = new RecordingTelemetryStore
  store.appendStatements(
    List(
      event("t1", "engine t1")
        .copy(runMode = "engine", fragments = Some(3), runProfile = Some(Profile)),
      event("t2", "engine t2")
        .copy(runMode = "engine", fragments = Some(3), runProfile = Some(Profile)),
      event("t1", "withheld").copy(runMode = "engine"),
      event("t1", "rerun")
        .copy(runMode = "engine_rerun", fragments = Some(2), runProfile = Some(Profile)),
      event("t1", "one node")
    )
  )
  private val ids: Map[String, String] =
    store.searchStatements(StatementQuery(limit = 500)).map(r => r.event.sql -> r.id.toString).toMap

  private val handlers = new HistoryHandlers(store)

  private def as(scope: SessionScope): SessionScope.Resolver = _ => scope
  private val TenantAdmin = SessionScope(superuser = false, manageableTenants = Set("t1"))

  private def run(sql: String, scope: SessionScope) =
    handlers.statementRun(ids.getOrElse(sql, sql), Some("token"))(as(scope)).unsafeRunSync()

  "history statement run" should "answer a superuser any tenant's distributed statement" in {
    val resp = run("engine t2", SessionScope.Superuser).getOrElse(fail("expected a run"))
    resp.runMode shouldBe "engine"
    resp.shapeShown shouldBe true
    resp.profile shouldBe io.circe.parser.parse(Profile).toOption
  }

  it should "answer a tenant admin their tenant's rows and 404 another tenant's" in {
    run("engine t1", TenantAdmin).map(_.shapeShown) shouldBe Right(true)
    run("engine t2", TenantAdmin) shouldBe Left(HistoryHandlers.NoRun)
  }

  it should "answer a rerun with the attempt's profile" in {
    val resp = run("rerun", TenantAdmin).getOrElse(fail("expected a run"))
    (resp.runMode, resp.profile.isDefined) shouldBe ("engine_rerun", true)
  }

  it should "answer a policy holder's run as withheld, with no profile" in {
    val resp = run("withheld", SessionScope.Superuser).getOrElse(fail("expected a run"))
    (resp.runMode, resp.shapeShown, resp.profile) shouldBe ("engine", false, None)
  }

  it should "answer the same 404 for a one-node, a missing and an unreadable id, and no access" in {
    List("one node", "987654", "x", "").foreach { id =>
      withClue(id)(run(id, SessionScope.Superuser) shouldBe Left(HistoryHandlers.NoRun))
    }
    run("engine t1", SessionScope.NoAccess) shouldBe Left(HistoryHandlers.NoRun)
  }
