package ai.starlake.quack

import ai.starlake.quack.edge.auth.IamFlightAuthenticatorSpec.*
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import pureconfig.ConfigSource

import Main.given

class FlightIamConfigSpec extends AnyFlatSpec with Matchers:
  private val defaults = ConfigSource.default.at("quack-flightsql").loadOrThrow[FlightConfig]
  private val mapping  = FlightIamMapping("acme", RoleArn, "reader")

  "Flight IAM settings" should "be absent by default and read an opt-in HOCON block" in {
    defaults.iam shouldBe None
    val enabled = ConfigSource
      .string(
        s"""quack-flightsql.iam {
         |  region = "$Region"
         |  audience = "$Audience"
         |  mappings = [{ tenant = "acme", roleArn = "$RoleArn", username = "reader" }]
         |}""".stripMargin
      )
      .withFallback(ConfigSource.default)
      .at("quack-flightsql")
      .loadOrThrow[FlightConfig]
    enabled.iam shouldBe Some(FlightIamConfig(Region, Audience, List(mapping)))
  }

  it should "require TLS, an audience, mappings and a single username per tenant and role" in {
    intercept[IllegalArgumentException] {
      defaults.copy(
        tlsEnabled = false,
        iam = Some(FlightIamConfig(Region, Audience, List(mapping)))
      )
    }
    intercept[IllegalArgumentException](FlightIamConfig(Region, "", List(mapping)))
    intercept[IllegalArgumentException](FlightIamConfig(Region, Audience, Nil))
    intercept[IllegalArgumentException] {
      FlightIamConfig(Region, Audience, List(mapping, mapping.copy(username = "other")))
    }
    intercept[IllegalArgumentException](
      FlightIamConfig("us-east-1.evil.example", Audience, List(mapping))
    )
    intercept[IllegalArgumentException](
      mapping.copy(roleArn = "arn:aws:iam::123456789012:user/reader")
    )
  }
