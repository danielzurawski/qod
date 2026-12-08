package ai.starlake.quack.ondemand.ha

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

class HaPreconditionsSpec extends AnyFlatSpec with Matchers:

  "HaPreconditions" should "accept ha disabled with any runtime" in {
    HaPreconditions.validate(haEnabled = false, "local", leaderRetrySec = 3) shouldBe Right(())
  }

  it should "accept ha enabled with kubernetes runtime" in {
    HaPreconditions.validate(haEnabled = true, "kubernetes", leaderRetrySec = 3) shouldBe Right(())
    HaPreconditions.validate(haEnabled = true, "k8s", leaderRetrySec = 3) shouldBe Right(())
  }

  it should "refuse ha enabled with the local runtime" in {
    HaPreconditions.validate(haEnabled = true, "local", leaderRetrySec = 3).isLeft shouldBe true
  }

  it should "refuse HA combined with the embedded control plane" in {
    val result = HaPreconditions.validate(
      haEnabled = true,
      runtimeType = "kubernetes",
      leaderRetrySec = 3,
      embeddedPostgres = true
    )
    result.isLeft shouldBe true
    result.left.toOption.get should include("QOD_PG_EMBEDDED")
  }

  it should "accept HA with an external Postgres" in {
    HaPreconditions.validate(
      haEnabled = true,
      runtimeType = "kubernetes",
      leaderRetrySec = 3,
      embeddedPostgres = false
    ) shouldBe Right(())
  }

  it should "accept ha enabled with the fleet runtime" in {
    HaPreconditions.validate(haEnabled = true, "fleet", leaderRetrySec = 3) shouldBe Right(())
  }

  it should "refuse an HA tick its lock sessions cannot be bounded by (#407)" in {
    List(0, -1, LockSession.MaxTickSec + 1).foreach { tick =>
      val result = HaPreconditions.validate(haEnabled = true, "kubernetes", leaderRetrySec = tick)
      withClue(s"tick $tick: ")(
        result.left.toOption.getOrElse(fail("accepted")) should include(
          "QOD_LEADER_RETRY_SEC"
        )
      )
    }
    HaPreconditions.validate(haEnabled = true, "fleet", leaderRetrySec = 1) shouldBe Right(())
    HaPreconditions.validate(haEnabled = true, "fleet", leaderRetrySec = 60) shouldBe Right(())
    // Without HA no lock session is built, so the tick is not read.
    HaPreconditions.validate(haEnabled = false, "local", leaderRetrySec = 0) shouldBe Right(())
  }
