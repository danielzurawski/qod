package ai.starlake.quack.edge.authz

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.nio.file.{Files, Paths}
import java.util.HexFormat
import scala.jdk.CollectionConverters.*

/** The manager's mint of the exchange's two texts replays qod-node's golden file byte for byte
  * (`native/qod-node/tests/golden/exchange-tokens-v1.txt`): the contract between the two sides.
  */
class ExchangeTokensSpec extends AnyFlatSpec with Matchers:

  private def golden(name: String): String =
    Files
      .readAllLines(Paths.get("native/qod-node/tests/golden/exchange-tokens-v1.txt"))
      .asScala
      .collectFirst { case l if l.startsWith(s"$name=") => l.drop(name.length + 1) }
      .getOrElse(fail(s"no $name in the golden file"))

  private val Key     = HexFormat.of().parseHex(golden("key"))
  private val Node    = golden("node")
  private val Expires = golden("now").toLong + 300000L
  private val Run     = "00112233445566778899aabbccddeeff"

  private val Openings = List(
    ExchangeOpening(5, List(0), List("quack--acme--db--bi--3")),
    ExchangeOpening(3, List(2, 0), List("quack--acme--db--bi--2", "quack--acme--db--bi--1"))
  )

  "ExchangeTokens.open" should "mint exactly the golden open directive" in {
    ExchangeTokens.openPayload(Node, Run, Openings, Expires) shouldBe golden("open.payload")
    ExchangeTokens.open(Key, Node, Run, Openings, Expires) shouldBe golden("open")
  }

  "ExchangeTokens.credential" should "mint exactly the golden sender credential" in {
    val sender = "quack--acme--db--bi--2"
    ExchangeTokens.credentialPayload(Node, sender, Run, 3, List(2, 0), Expires) shouldBe
      golden("credential.payload")
    ExchangeTokens.credential(Key, Node, sender, Run, 3, List(2, 0), Expires) shouldBe
      golden("credential")
  }

  "ExchangeTokens" should "refuse to mint what the node would refuse" in {
    def refused(f: => String) = an[IllegalArgumentException] should be thrownBy f
    refused(ExchangeTokens.open(Key, Node, "ABC", Openings, Expires))
    refused(ExchangeTokens.open(Key, "a/b", Run, Openings, Expires))
    refused(ExchangeTokens.open(Key, Node, Run, Nil, Expires))
    refused(ExchangeTokens.open(Key, Node, Run, Openings :+ Openings.head, Expires))
    refused(
      ExchangeTokens.open(Key, Node, Run, List(ExchangeOpening(4096, List(0), List("a"))), Expires)
    )
    refused(
      ExchangeTokens.open(Key, Node, Run, List(ExchangeOpening(1, List(256), List("a"))), Expires)
    )
    refused(
      ExchangeTokens.open(Key, Node, Run, List(ExchangeOpening(1, List(0, 0), List("a"))), Expires)
    )
    refused(ExchangeTokens.open(Key, Node, Run, List(ExchangeOpening(1, List(0), Nil)), Expires))
    refused(
      ExchangeTokens.open(
        Key,
        Node,
        Run,
        List(ExchangeOpening(1, List(0), List("a", "a"))),
        Expires
      )
    )
    refused(ExchangeTokens.credential(Key, Node, "a b", Run, 3, List(0), Expires))
    refused(ExchangeTokens.credential(Key, Node, "a", Run, 3, Nil, Expires))
  }

  "NodeKeys" should "sign both texts with the receiving node's own key" in {
    val keys = new NodeKeys(
      "s" * 32,
      "r",
      readOnlyCatalogs = ReadOnlyCatalogs.none,
      versions = PolicyVersions.zero
    )
    keys.openDirective(Node, Run, Openings, Expires) shouldBe
      ExchangeTokens.open(keys.key(Node), Node, Run, Openings, Expires)
    keys.exchangeCredential(Node, "quack--acme--db--bi--2", Run, 3, List(0, 2), Expires) shouldBe
      ExchangeTokens.credential(
        keys.key(Node),
        Node,
        "quack--acme--db--bi--2",
        Run,
        3,
        List(0, 2),
        Expires
      )
  }
