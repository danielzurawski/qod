package ai.starlake.quack.edge

import ai.starlake.quack.model.PoolKey
import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.time.Instant

class ConnectionContextPatSpec extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

  override def afterEach(): Unit = ConnectionContext.clear()

  private val poolKey = PoolKey("acme", "acme_db", "bi")

  "bind" should "keep the token id and end the session at the token's expiry" in {
    val soon = Instant.now().plusSeconds(30)
    ConnectionContext.bind(
      "p1",
      poolKey,
      "c1",
      "alice",
      None,
      ttlSec = 3600,
      Some("pat-1"),
      Some(soon)
    )
    val e = ConnectionContext.entry("p1").get
    e.patId shouldBe Some("pat-1")
    e.expiresAt shouldBe soon
  }

  it should "keep the TTL when the token expires later, or never" in {
    ConnectionContext.bind("p2", poolKey, "c2", "alice", None, ttlSec = 60, Some("pat-2"), None)
    ConnectionContext
      .entry("p2")
      .get
      .expiresAt
      .isBefore(Instant.now().plusSeconds(61)) shouldBe true
  }

  "dropByPats" should "drop only the sessions of the named tokens" in {
    ConnectionContext.bind("a", poolKey, "ca", "alice", None, patId = Some("pat-1"))
    ConnectionContext.bind("b", poolKey, "cb", "alice", None, patId = Some("pat-2"))
    ConnectionContext.bind("c", poolKey, "cc", "alice", None)
    ConnectionContext.dropByPats(Set("pat-1")) shouldBe 1
    ConnectionContext.entry("a") shouldBe None
    ConnectionContext.entry("b").isDefined shouldBe true
    ConnectionContext.entry("c").isDefined shouldBe true
  }
