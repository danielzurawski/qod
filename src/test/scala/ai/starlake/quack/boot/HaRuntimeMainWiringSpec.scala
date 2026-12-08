package ai.starlake.quack.boot

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.nio.file.{Files, Paths}

/** #417: the behavioral spec exercises HaRuntimeWiring with real coordinators. Pin Main's call
  * sites too, so dropping its background loop or bypassing the shared wiring cannot leave those
  * tests green. Only the connections to the helper are pinned, not the rest of the boot chain.
  */
class HaRuntimeMainWiringSpec extends AnyFlatSpec with Matchers:

  "Main" should "use the tested HA wiring for its coordinator, boot and background loops" in {
    val main = Files
      .readString(Paths.get("src/main/scala/ai/starlake/quack/Main.scala"))
      .linesIterator
      .filterNot(_.trim.startsWith("//"))
      .mkString("\n")
      .replaceAll("\\s+", "")

    def includes(code: String): Unit =
      withClue(s"Main must wire $code: ") {
        main should include(code.replaceAll("\\s+", ""))
      }

    includes("val haWiring = HaRuntimeWiring { onAcquired => Option.when(haOn) {")
    includes("onAcquired = onAcquired")
    includes("val coordinator = haWiring.coordinator")
    includes("val haRuntime =")
    includes("haWiring.prepare(")
    includes("haRuntime.beforeServe *>")
    includes("haRuntime.background.allocated.flatMap { (_, stopHaLoops) =>")
    // The HA loops stop right after the health probe, before the other fibers.
    includes("fiber.cancel *> stopHaLoops *> jFiber.cancel")
    includes("reconcileLoop = gate =>")
    includes(
      "sup.reconcileLoop(" +
        "scala.concurrent.duration.DurationInt(mgrCfg.reconcileIntervalSec).seconds, gate)"
    )
    main should not include "LeaderDutiesRunner."
    main should not include "LeaderDuties.inOrder("
  }
