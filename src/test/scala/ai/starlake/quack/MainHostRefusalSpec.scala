package ai.starlake.quack

import cats.effect.{ExitCode, IO}
import cats.effect.unsafe.implicits.global
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

/** An Intel Mac is refused before the demo's or the embedded control plane's Postgres starts: no
  * Postgres binary is shipped for it, so starting one would fail on zonky's "Missing embedded
  * postgres binaries" before the native check could say why.
  */
class MainHostRefusalSpec extends AnyFlatSpec with Matchers:

  "Main.onSupportedHost" should "refuse an unsupported host without starting anything" in {
    var started = false
    val exit    = Main
      .onSupportedHost(Some("Intel Macs are not supported"))(IO {
        started = true; ExitCode.Success
      })
      .unsafeRunSync()
    exit shouldBe ExitCode.Error
    started shouldBe false
  }

  it should "start on a supported host" in {
    Main.onSupportedHost(None)(IO.pure(ExitCode.Success)).unsafeRunSync() shouldBe ExitCode.Success
  }
