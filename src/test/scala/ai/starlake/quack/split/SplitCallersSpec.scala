package ai.starlake.quack.split

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

class SplitCallersSpec extends AnyFlatSpec with Matchers:

  "SplitCallers" should "hold one distributed run per caller until it is released" in {
    val callers = new SplitCallers
    callers.busy("acme", "alice") shouldBe false
    callers.acquire("acme", "alice") shouldBe true
    callers.acquire("acme", "alice") shouldBe false
    callers.busy("acme", "alice") shouldBe true
    callers.busy("acme", "bob") shouldBe false
    callers.busy("globex", "alice") shouldBe false
    callers.release("acme", "alice")
    callers.busy("acme", "alice") shouldBe false
  }
