package ai.starlake.quack.edge

import ai.starlake.quack.model.PoolKey
import ai.starlake.quack.ondemand.auth.{PatPrincipal, SessionScope, TokenRestriction}
import ai.starlake.quack.ondemand.rbac.{AuthorizedHandshake, AuthzRequest, EffectiveSet}
import ai.starlake.quack.ondemand.state.RbacUser
import ai.starlake.quack.ondemand.telemetry.{AuditEvent, HandshakeAudit}
import ai.starlake.quack.ondemand.api.SessionTokenStore.LookupResult
import ai.starlake.quack.edge.authz.PolicyClock
import ai.starlake.quack.model.Tenant
import ai.starlake.quack.security.InMemoryAuthService
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.time.Instant

/** The FlightSQL handshake's PAT path: the token as Bearer or Basic password, bound to its owner's
  * tenant and the named pool, its restriction carried in the AuthzRequest.
  */
class EdgeHandshakePatSpec extends AnyFlatSpec with Matchers:

  private val alice   = RbacUser("u-1", Some("acme"), "alice", kind = "user")
  private val root    = RbacUser("u-0", None, "admin", kind = "admin")
  private val eff     = EffectiveSet(alice, Nil, Nil, Nil, Nil)
  private val Token   = "qod_pat_alice"
  private val Expires = Instant.parse("2027-03-01T00:00:00Z")

  private def principal(
      user: RbacUser = alice,
      restriction: TokenRestriction = TokenRestriction.Unrestricted
  ) = PatPrincipal(user, "pat-1", SessionScope(false, Set.empty), isAdmin = false, restriction)

  /** The handshake under test, with the PAT `p` behind [[Token]]; records each AuthzRequest. */
  private def handshake(
      p: Option[PatPrincipal],
      seen: collection.mutable.Buffer[AuthzRequest],
      audit: HandshakeAudit = HandshakeAudit.noop
  ) =
    new EdgeHandshake(
      InMemoryAuthService.acceptingAnyPassword(),
      lookupPool = (t, pool) =>
        if t == "acme" && pool == "bi" then Right("acme_db") else Left(s"pool '$pool' not found"),
      resolveTenant = raw => Option.when(raw == "acme")(Tenant("acme", "Acme Corporation")),
      authorize = req =>
        seen += req
        Right(AuthorizedHandshake(PoolKey("acme", "acme_db", req.pool), "acme", "p-1", alice, eff))
      ,
      versions = PolicyClock.zero,
      sessionLookup = _ => LookupResult.Invalid,
      audit = audit,
      patOf = t => if t == Token then p else None
    )

  "a PAT as the bearer" should "bind its owner to the named pool, the token id and expiry" in {
    val seen = collection.mutable.Buffer.empty[AuthzRequest]
    val r    = principal(restriction =
      TokenRestriction.Unrestricted.copy(verbCeiling = Some("RO"), expiresAt = Some(Expires))
    )
    val out =
      handshake(Some(r), seen).authenticate(Some(Token), None, Some("bi"), None, false, None)
    val b = out.toOption.get
    b.poolKey shouldBe PoolKey("acme", "acme_db", "bi")
    b.user shouldBe "alice"
    b.patId shouldBe Some("pat-1")
    b.notAfter shouldBe Some(Expires)
    b.profile.map(_.authMethod) shouldBe Some(EdgeHandshake.PatAuthMethod)
    seen.map(_.restriction.verbCeiling) shouldBe List(Some("RO"))
    seen.map(_.superuserAdmissible) shouldBe List(false)
  }

  "a PAT as the Basic password" should "bind with the user name 'token' or the owner's" in
    List("token", "alice").foreach { name =>
      val out = handshake(Some(principal()), collection.mutable.Buffer.empty)
        .authenticate(None, Some((name, Token)), Some("bi"), Some("acme"), false, None)
      withClue(name)(out.map(_.user) shouldBe Right("alice"))
    }

  it should "refuse any other user name" in {
    handshake(Some(principal()), collection.mutable.Buffer.empty)
      .authenticate(None, Some(("bob", Token)), Some("bi"), None, false, None) shouldBe
      Left(HandshakeFailure.Unauthenticated(EdgeHandshake.PatBasicUserRefusal))
  }

  "a PAT" should "be refused when it does not resolve (unknown, revoked, expired)" in {
    handshake(None, collection.mutable.Buffer.empty)
      .authenticate(Some(Token), None, Some("bi"), None, false, None) shouldBe
      Left(HandshakeFailure.Unauthenticated(EdgeHandshake.PatInvalid))
  }

  it should "be refused when its owner is tenant-less, or with the superuser header" in {
    handshake(Some(principal(user = root)), collection.mutable.Buffer.empty)
      .authenticate(Some(Token), None, Some("bi"), None, false, None) shouldBe
      Left(HandshakeFailure.Unauthenticated(EdgeHandshake.PatNotTenant))
    handshake(Some(principal()), collection.mutable.Buffer.empty)
      .authenticate(Some(Token), None, Some("bi"), None, true, None) shouldBe
      Left(HandshakeFailure.Unauthenticated(EdgeHandshake.PatNotTenant))
  }

  it should "bind with its owner's tenant named in any case" in {
    val out = handshake(Some(principal()), collection.mutable.Buffer.empty)
      .authenticate(Some(Token), None, Some("bi"), Some("ACME"), false, None)
    out.map(_.poolKey) shouldBe Right(PoolKey("acme", "acme_db", "bi"))
  }

  it should "be refused for another tenant than its owner's" in {
    val out = handshake(Some(principal()), collection.mutable.Buffer.empty)
      .authenticate(Some(Token), None, Some("bi"), Some("globex"), false, None)
    out.left.toOption.get shouldBe a[HandshakeFailure.Unauthorized]
  }

  it should "be refused outside its databases and pools axes" in
    List(
      TokenRestriction.Unrestricted.copy(databases = Some(Set("acme_other"))),
      TokenRestriction.Unrestricted.copy(pools = Some(Set("etl")))
    ).foreach { r =>
      val out = handshake(Some(principal(restriction = r)), collection.mutable.Buffer.empty)
        .authenticate(Some(Token), None, Some("bi"), None, false, None)
      withClue(r)(out.left.toOption.get.toString should include("this token does not allow pool"))
    }

  it should "be refused when it carries an axis FlightSQL cannot enforce" in {
    val r   = TokenRestriction.Unrestricted.copy(maxRows = Some(10))
    val out = handshake(Some(principal(restriction = r)), collection.mutable.Buffer.empty)
      .authenticate(Some(Token), None, Some("bi"), None, false, None)
    out.left.toOption.get.toString should include("maxRows")
  }

  it should "be refused without a pool header" in {
    handshake(Some(principal()), collection.mutable.Buffer.empty)
      .authenticate(Some(Token), None, None, None, false, None)
      .left
      .toOption
      .get shouldBe a[HandshakeFailure.Unauthenticated]
  }

  "a handshake built without patOf (the Quack front door)" should "refuse a PAT as invalid" in {
    val plain = new EdgeHandshake(
      InMemoryAuthService.acceptingAnyPassword(),
      lookupPool = (_, _) => Right("acme_db"),
      resolveTenant = _ => Some(Tenant("acme", "Acme Corporation")),
      authorize =
        _ => Right(AuthorizedHandshake(PoolKey("acme", "acme_db", "bi"), "acme", "p", alice, eff)),
      versions = PolicyClock.zero,
      sessionLookup = _ => LookupResult.Invalid,
      audit = HandshakeAudit.noop
    )
    // No patOf resolves nothing: the token is refused, never admitted as a password.
    plain
      .authenticate(None, Some(("alice", Token)), Some("bi"), Some("acme"), false, None)
      .map(_.patId) shouldBe Left(HandshakeFailure.Unauthenticated(EdgeHandshake.PatInvalid))
  }

  "a refused PAT's audit row" should "name the token's owner, never the Basic user name sent" in {
    val rows  = collection.mutable.Buffer.empty[AuditEvent]
    val audit = new HandshakeAudit(e => rows.synchronized { rows += e; () })
    // Unknown token: nothing names a user, whatever the client put before the password.
    handshake(None, collection.mutable.Buffer.empty, audit)
      .authenticate(None, Some(("mallory", Token)), Some("bi"), Some("acme"), false, Some("h1"))
    // Resolved token, refused afterwards (a tenant it does not belong to): its owner.
    handshake(Some(principal()), collection.mutable.Buffer.empty, audit)
      .authenticate(None, Some(("token", Token)), Some("bi"), Some("globex"), false, Some("h2"))
    // Resolved token, an invented user name: its owner, not the name sent.
    handshake(Some(principal()), collection.mutable.Buffer.empty, audit)
      .authenticate(None, Some(("mallory", Token)), Some("bi"), Some("acme"), false, Some("h3"))
    rows.toList.map(e => (e.actor, e.detail.get("username"))) shouldBe List(
      ("anonymous", None),
      ("alice", Some("alice")),
      ("alice", Some("alice"))
    )
  }
