package ai.starlake.quack.split

import ai.starlake.quack.model.RunningNode
import ai.starlake.quack.ondemand.telemetry.StatementTask

import java.security.SecureRandom
import java.util.HexFormat

/** A distributed run's id ([[ai.starlake.quack.split.engine.EngineRunner]]). */
object SplitRun:
  private val random = new SecureRandom()

  /** A run id: 32 lowercase hex digits, what the writer reads as `run`. */
  def newRunId(): String =
    val bytes = new Array[Byte](16)
    random.nextBytes(bytes)
    HexFormat.of().formatHex(bytes)

/** What statement history keeps of a run: its stage count (history's `fragments`), its tasks and,
  * when its shape is shown, its profile for the console (history's `run_profile`).
  */
final case class SplitRecord(
    fragments: Int,
    tasks: List[StatementTask],
    profile: Option[ai.starlake.quack.split.engine.RunProfile] = None
):
  def computeMs: Long = tasks.map(_.durationMs).sum

/** How a run ended. `Answered`: the final stage's answer, whose `close` also closes the run's
  * exchanges and gives the caller back (idempotent with the router's close-once); `Rerun`: the run
  * ended before the answer's first byte, so the statement runs on one node, as written;
  * `NotStarted`: no task launched, so it runs on one node under the decision's or the run's reason;
  * `Killed`: an admin kill or a token revocation stopped it.
  */
enum SplitRunResult[+A]:
  case Answered(
      value: A,
      close: () => Unit,
      coordinator: RunningNode,
      latencyMs: Long,
      record: SplitRecord
  )
  case Rerun(reason: String, record: SplitRecord) extends SplitRunResult[Nothing]
  case NotStarted(reason: String)                 extends SplitRunResult[Nothing]
  case Killed(record: SplitRecord)                extends SplitRunResult[Nothing]
