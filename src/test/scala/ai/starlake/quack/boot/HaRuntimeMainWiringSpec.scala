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
    // A channel whose payload is the data must get every one of them (#493).
    includes(
      "RevocationBroadcast.Channel -> HaCoordinator.Handler" +
        ".Every(sessionTokens.onRevocationBroadcast(_, () => refreshFromStore()))"
    )
    includes(
      "KillBroadcast.Channel -> HaCoordinator.Handler.Every(activeStmtHandlers.onKillBroadcast)"
    )
    includes(
      "PatKillBroadcast.Channel -> HaCoordinator.Handler.Every(activeStmtHandlers.onPatKillBroadcast)"
    )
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
    // Node ownership by protocol: only a multi-manager runtime filters nodes and keeps a presence.
    includes(
      "Option.when(RuntimeType.isMultiManager(mgrCfg.runtimeType))(QodNodeBinary.Protocol)"
    )
    // The store is the one holder of the protocol: the supervisor and the backend read it there.
    includes("patCeilingSec = mgrCfg.pat.maxTtlSec, nodeOwner = nodeOwner)")
    includes(
      "if store.nodeOwner.isDefined then PresenceHeartbeat.start(() => store.touchPresence())"
    )
    includes("leadsNodes = () => coordinator.forall(_.leadsNodes)")
    // Readiness waits for this release to serve what the others serve, before its own probe, and
    // autoscale leaves such a pool alone. Without HA there is no other.
    includes("ReleaseTakeover.servedByOthers(haOn, () => sup.otherReleaseServing())")
    includes("ReleaseTakeover.presenceSettled(haOn, () => store.presenceSettled)")
    includes(
      "new ReleaseTakeover(sup, tracker.snapshot, () => nodesReady.servesPool(), othersServing, " +
        "presenceSettled)"
    )
    includes("presenceSettled = presenceSettled")
    includes("() => takeover.ready()")
    includes(".servedElsewhere(sup, othersServing())")
    includes("trimOtherReleases = false")
    includes("*> sup.collectUnreadCredentials()")
    // Kubernetes names its per-pool Secrets and labels by the node protocol, as the ids do.
    val factories = Files
      .readString(Paths.get("src/main/scala/ai/starlake/quack/boot/BootFactories.scala"))
      .replaceAll("\\s+", "")
    factories should include("nodeOwner=store.nodeOwner")
    main should not include "LeaderDutiesRunner."
    main should not include "LeaderDuties.inOrder("
  }
