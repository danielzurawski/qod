package ai.starlake.quack.edge.authz

import ai.starlake.quack.model.{PoolKey, Role, RunningNode}
import io.circe.Json
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.nio.charset.StandardCharsets
import java.time.Instant
import java.util.Base64

/** A stage task's session handle (plan 5): the `stage` member qod-node's `ReadStageDirective`
  * reads, minted exactly for a stage task, read back by [[NodeHandles.verify]] for the node's
  * decide, policy and credential calls, and kept to the node's rules before it is signed.
  */
class StageHandlesSpec extends AnyFlatSpec with Matchers:

  private val Secret = "s" * 32
  private val Alice  =
    NodePrincipal("u-1", "alice", Some("acme"), superuser = false, system = false)
  private val Ctx0 = NodeHandles.EmptyContextDigest
  private val Run  = "00112233445566778899aabbccddeeff"

  private val Directive = StageDirective(
    StageClock(1761200000000000L, "Europe/Paris", "gregorian"),
    Run,
    List(
      StageSend(
        2,
        2,
        List(
          StageTarget("quack--acme--db--bi--1", "10.0.0.1:21901", List(0), "cred-a"),
          StageTarget("quack--acme--db--bi--2", "[fd00::2]:21903", List(1), "cred-b")
        )
      )
    ),
    List(
      StageReceive(
        0,
        1,
        List(StageSender("quack--acme--db--bi--1", 40L), StageSender("quack--acme--db--bi--2", 2L))
      )
    ),
    ExchangeCompression.Lz4
  )

  private def mint(task: NodeTask, stage: Option[StageDirective]): MintedHandle =
    NodeHandles.mint(
      Secret,
      "n",
      "r",
      Alice,
      "p",
      0L,
      Ctx0,
      "",
      "",
      Set.empty,
      1000L,
      task = task,
      stage = stage
    )

  /** `payload` signed as a handle of node `n` is signed: what the node would receive. */
  private def signed(payload: String): String =
    val bytes = payload.getBytes(StandardCharsets.UTF_8)
    Base64.getUrlEncoder.withoutPadding.encodeToString(bytes) + "." +
      NodeHandles.hex(NodeHandles.hmac(NodeHandles.nodeKey(Secret, "n"), bytes))

  "StageDirective.json" should "write the members qod-node reads, in this shape" in {
    CanonicalJson.render(Directive.json) shouldBe
      """{"clock":{"calendar":"gregorian","start":1761200000000000,"timeZone":"Europe/Paris"},""" +
      """"compression":"lz4",""" +
      """"reads":[{"exchange":0,"partition":1,"senders":[{"node":"quack--acme--db--bi--1",""" +
      """"rows":40},{"node":"quack--acme--db--bi--2","rows":2}]}],""" +
      """"run":"00112233445566778899aabbccddeeff",""" +
      """"sends":[{"exchange":2,"partitions":2,"to":[{"address":"10.0.0.1:21901",""" +
      """"credential":"cred-a","node":"quack--acme--db--bi--1","partitions":[0]},""" +
      """{"address":"[fd00::2]:21903","credential":"cred-b","node":"quack--acme--db--bi--2",""" +
      """"partitions":[1]}]}]}"""
  }

  "StageDirective.check" should "pass a directive the node reads" in {
    StageDirective.check(Directive) shouldBe None
    StageDirective.check(Directive.copy(sends = Nil)) shouldBe None
    StageDirective.check(Directive.copy(reads = Nil)) shouldBe None
    // A read no node sent to lists no sender; one listed with 0 rows may have sent nothing.
    StageDirective.check(Directive.copy(reads = List(StageReceive(0, 0, Nil)))) shouldBe None
    StageDirective.check(
      Directive.copy(reads = List(StageReceive(0, 0, List(StageSender("a", 0L)))))
    ) shouldBe None
  }

  it should "name the member the node would refuse" in {
    def send(to: List[StageTarget], partitions: Int = 2) =
      Directive.copy(sends = List(StageSend(2, partitions, to)))
    val a = StageTarget("a", "h:1", List(0), "c")
    val b = StageTarget("b", "h:2", List(1), "c")
    StageDirective.check(Directive.copy(run = "ABC")) shouldBe Some("run")
    StageDirective.check(Directive.copy(clock = Directive.clock.copy(timeZone = "a b"))) shouldBe
      Some("clock")
    StageDirective.check(Directive.copy(sends = Nil, reads = Nil)) shouldBe
      Some("nothing to send or read")
    StageDirective.check(send(List(a, b), partitions = 0)) shouldBe Some("sends")
    StageDirective.check(
      Directive.copy(sends = List(StageSend(1, 1, List(a)), StageSend(1, 1, List(a))))
    ) shouldBe Some("sends")
    StageDirective.check(send(List(a))) shouldBe Some("to") // partition 1 has no owner
    StageDirective.check(send(List(a, b.copy(partitions = List(0, 1))))) shouldBe Some("to")
    StageDirective.check(send(List(a, a.copy(partitions = List(1))))) shouldBe Some("to")
    StageDirective.check(send(List(a, b.copy(address = "h:0")))) shouldBe Some("to")
    StageDirective.check(send(List(a, b.copy(address = "h:01")))) shouldBe Some("to")
    StageDirective.check(send(List(a, b.copy(address = "h_x:1")))) shouldBe Some("to")
    StageDirective.check(send(List(a, b.copy(node = "b/c")))) shouldBe Some("to")
    StageDirective.check(send(List(a, b.copy(credential = "")))) shouldBe Some("to")
    StageDirective.check(send(Nil)) shouldBe Some("to")
    def read(senders: List[StageSender], partition: Int = 0) =
      Directive.copy(reads = List(StageReceive(0, partition, senders)))
    val one = List(StageSender("a", 1L))
    StageDirective.check(read(one, partition = 256)) shouldBe Some("reads")
    StageDirective.check(read(List(StageSender("a", -1L)))) shouldBe Some("reads")
    StageDirective.check(read(List(StageSender("a", 1L), StageSender("a", 2L)))) shouldBe
      Some("reads")
    StageDirective.check(read(List(StageSender("a/b", 1L)))) shouldBe Some("reads")
    StageDirective.check(read(List(StageSender("", 1L)))) shouldBe Some("reads")
    val senders = (0 to 256).toList.map(i => StageSender(s"n$i", 1L))
    StageDirective.check(read(senders.take(256))) shouldBe None
    StageDirective.check(read(senders)) shouldBe Some("reads")
    StageDirective.check(
      Directive.copy(reads = List(StageReceive(0, 0, one), StageReceive(0, 0, one)))
    ) shouldBe Some("reads")
  }

  it should "let several nodes own the one partition of a broadcast or a gather" in {
    val to = List(StageTarget("a", "h:1", List(0), "c"), StageTarget("b", "h:2", List(0), "c"))
    StageDirective.check(Directive.copy(sends = List(StageSend(3, 1, to)))) shouldBe None
  }

  "mint" should "carry the directive as the handle's stage member, for a stage task only" in {
    val handle = mint(NodeTask.Stage, Some(Directive))
    val json   = HandleInspector.payload(handle.text)
    json.hcursor.get[String]("task") shouldBe Right("stage")
    json.hcursor.downField("stage").focus shouldBe Some(Directive.json)
    json.hcursor.downField("stage").get[String]("compression") shouldBe Right("lz4")
    HandleInspector
      .payload(mint(NodeTask.Statement, None).text)
      .hcursor
      .downField("stage")
      .focus shouldBe
      None
  }

  it should "refuse a stage without a stage task, a stage task without one, and a bad directive" in {
    an[IllegalArgumentException] should be thrownBy mint(NodeTask.Statement, Some(Directive))
    an[IllegalArgumentException] should be thrownBy mint(NodeTask.Stage, None)
    val e = intercept[IllegalArgumentException](
      mint(NodeTask.Stage, Some(Directive.copy(run = "x")))
    )
    e.getMessage should include("bad stage directive: run")
  }

  "verify" should "read a stage task's handle back, for the node's calls" in {
    val handle = mint(NodeTask.Stage, Some(Directive))
    NodeHandles
      .verify(handle.text, NodeHandles.nodeKey(Secret, "n"), "n", 1000L)
      .map(_.task) shouldBe
      Right(NodeTask.Stage)
  }

  it should "refuse a stage member on another task, and a stage task without an object" in {
    val key       = NodeHandles.nodeKey(Secret, "n")
    val plain     = HandleInspector.payload(mint(NodeTask.Statement, None).text)
    val withStage = plain.deepMerge(Json.obj("stage" -> Directive.json))
    NodeHandles.verify(signed(withStage.noSpaces), key, "n", 1000L) shouldBe
      Left("malformed handle payload")
    val stageTask = plain.deepMerge(Json.obj("task" -> Json.fromString("stage")))
    NodeHandles.verify(signed(stageTask.noSpaces), key, "n", 1000L) shouldBe
      Left("malformed handle payload")
    val notObject = stageTask.deepMerge(Json.obj("stage" -> Json.arr()))
    NodeHandles.verify(signed(notObject.noSpaces), key, "n", 1000L) shouldBe
      Left("malformed handle payload")
  }

  "NodeTask" should "read the stage task back" in {
    NodeTask.fromWire("stage") shouldBe Some(NodeTask.Stage)
  }

  "NodeKeys" should "mint a stage task's handle for a principal holding a stage directive" in {
    val pool = PoolKey("acme", "acme_db", "bi")
    val node = RunningNode("n-1", pool, Role.Dual, "127.0.0.1", 1, "t", None, None, Instant.EPOCH)
    val keys = new NodeKeys(
      Secret,
      "r",
      readOnlyCatalogs = ReadOnlyCatalogs.none,
      versions = PolicyVersions.zero
    )
    val staged = HandleInspector.payload(keys.handle(node, Alice.forStage(Directive)))
    staged.hcursor.get[String]("task") shouldBe Right("stage")
    staged.hcursor.downField("stage").focus shouldBe Some(Directive.json)
    HandleInspector.payload(keys.handle(node, Alice)).hcursor.get[String]("task") shouldBe Right("")
  }
