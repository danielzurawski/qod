package ai.starlake.quack.ondemand.auth

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

class TokenRestrictionFlightSqlSpec extends AnyFlatSpec with Matchers:

  private val none = TokenRestriction.Unrestricted

  "flightSqlRefusal" should "accept the axes FlightSQL honours (dropAdmin: no admin dialect)" in {
    none.flightSqlRefusal shouldBe None
    none
      .copy(
        databases = Some(Set("acme_db")),
        pools = Some(Set("bi")),
        roles = Some(Set("analyst")),
        verbCeiling = Some("RO"),
        dropAdmin = true,
        branchOnly = true
      )
      .flightSqlRefusal shouldBe None
  }

  it should "name every axis only the routed executor enforces" in {
    val why = none
      .copy(tools = Some(Set("run_sql")), maxRows = Some(10), stmtTimeoutMs = Some(1000))
      .flightSqlRefusal
      .get
    why should include("tools, maxRows, stmtTimeoutMs")
    why should include("FlightSQL cannot enforce")
  }

  it should "refuse a single unsupported axis" in {
    none.copy(maxRows = Some(5)).flightSqlRefusal.get should include("maxRows")
  }
