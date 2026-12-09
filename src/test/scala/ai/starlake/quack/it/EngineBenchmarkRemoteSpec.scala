package ai.starlake.quack.it

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

/** The distributed engine's benchmark against a running manager ([[RemoteBenchmark]]): opt-in, run
  * only when `QOD_BENCH_URL` names one manager's REST address, as `scripts/dev/engine-benchmark.sh
  * remote` sets it; `QOD_BENCH_TOKEN` is a personal access token of a tenant admin of the pool's
  * tenant ([[EngineBenchmark.Remote]] lists the other settings). It prints its progress as it goes,
  * then the summary and the acceptance, and fails on a decision `QOD_BENCH_EXPECT` refuses, a
  * different answer, a failed run, or a pinned pass that used learned rates; a statement whose
  * one-node run outlasts `QOD_BENCH_ONE_NODE_BOUND_SEC` is reported as not compared, as is every
  * statement under `QOD_BENCH_ONE_NODE=false`.
  */
class EngineBenchmarkRemoteSpec extends AnyFlatSpec with Matchers:

  "the engine benchmark against a running manager" should "time each statement distributed and on one node, and judge its decisions" in {
    val s = EngineBenchmark.remote(sys.env) match
      case None           => cancel("QOD_BENCH_URL is not set (the remote mode is opt-in)")
      case Some(Left(e))  => fail(e)
      case Some(Right(s)) => s
    val token = sys.env
      .get("QOD_BENCH_TOKEN")
      .map(_.trim)
      .filter(_.nonEmpty)
      .getOrElse(fail("QOD_BENCH_TOKEN is required"))
    val bench = new RemoteBenchmark(s, token, l => println(s"[bench] $l"))
    try
      val report = bench.run()
      report.lines.foreach(info(_))
      withClue(report.failures.mkString("\n", "\n", "\n"))(report.failures shouldBe empty)
    finally bench.close()
  }
