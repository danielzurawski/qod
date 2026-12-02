package ai.starlake.quack.ondemand

import ai.starlake.quack.edge.adapter.NodeLoadTracker
import ai.starlake.quack.model.Tenant
import ai.starlake.quack.ondemand.runtime.testkit.StubQuackBackend
import ai.starlake.quack.ondemand.state.{
  ControlPlaneStore,
  InMemoryControlPlaneStore,
  RoleRowPolicy,
  RowPolicyAltered,
  RowPolicyCommand
}
import cats.effect.unsafe.implicits.global
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

/** The supervisor's half of the lost-update fix: an alter hands the store only the fields it
  * changes, so the store, which reads the row under the tenant's lock, keeps what another writer
  * changed after the supervisor read it.
  */
class PoolSupervisorRowPolicyAlterSpec extends AnyFlatSpec with Matchers:

  "alterRowPolicy" should "keep a rename committed between its read and its write" in {
    val inner = new InMemoryControlPlaneStore()
    // A competing rename commits just before this alter's write reaches the store.
    val store = new ControlPlaneStore:
      export inner.{alterRowPolicyIfNameFree as _, *}
      def alterRowPolicyIfNameFree(
          id: String,
          tenantId: String,
          name: Option[String],
          roleId: Option[String],
          predicateSql: Option[String]
      ): Either[RoleRowPolicy, Option[RowPolicyAltered]] =
        inner.alterRowPolicyIfNameFree(id, tenantId, Some("renamed"), None, None).isRight shouldBe
          true
        inner.alterRowPolicyIfNameFree(id, tenantId, name, roleId, predicateSql)
    val sup = new PoolSupervisor(new StubQuackBackend(), new NodeLoadTracker, store)
    sup.createTenant(Tenant("acme")).unsafeRunSync()
    val role   = sup.createRole("acme", "analyst").unsafeRunSync().toOption.get.id
    val policy = sup
      .createRowPolicy(
        role,
        "sales",
        "public",
        "orders",
        "emea",
        RowPolicyCommand.All,
        Some("region = 'EMEA'"),
        None
      )
      .unsafeRunSync()
      .toOption
      .get
    val altered =
      sup.alterRowPolicy(policy.id, None, None, Some("region = 'EU'"), None).unsafeRunSync()
    altered.map(a => (a.before.name, a.after.name, a.after.predicateSql)) shouldBe
      Right(("renamed", "renamed", "region = 'EU'"))
    store.getRowPolicy(policy.id).map(p => (p.name, p.predicateSql)) shouldBe
      Some(("renamed", "region = 'EU'"))
  }
