package ai.starlake.quack.spi

import ai.starlake.quack.ondemand.api.ErrorResponse
import sttp.model.StatusCode

/** A permission a module declares (issue #274). `name` is `<module name>.<rest>`, `rest` over
  * `[a-z0-9._]`; boot refuses anything else. Platform roles bundle these names for staff users.
  */
final case class PlatformPermission(name: String, description: String)

/** A page a module adds to the admin console, at `/ui/x/<module>/<id>`. `permission` is one the
  * module declares; `bundle` is an origin-relative path under one of the module's own
  * `staticMounts`, serving an ES module that exports `qodConsoleContract = 1` and `mount(el, ctx)`
  * (console page contract 1).
  */
final case class ConsolePage(id: String, label: String, permission: String, bundle: String)

/** Who sees a [[ConsoleLink]] in the admin console's sidebar. */
enum ConsoleLinkAudience:
  /** The users of a tenant: its admins and its other users. */
  case Tenant

  /** Platform staff and superusers. */
  case Staff

  /** Every signed-in user. */
  case Everyone

  /** The audience as the client config spells it: `tenant`, `staff` or `everyone`. */
  def wire: String = toString.toLowerCase

/** Where the console places a [[ConsoleLink]] in its sidebar. */
enum ConsoleLinkGroup:
  /** The top of the sidebar. */
  case Top

  /** The Audit group, after its own entries. Shown to tenant admins on a deployment with telemetry,
    * like that group's own entries.
    */
  case Audit

  /** The group as the client config spells it: `top` or `audit`. */
  def wire: String = toString.toLowerCase

/** A link a module adds to the admin console's sidebar, to one of its own pages outside the console
  * (a tenant portal at `/portal/`, say), shown to `audience`. `id` is `[a-z0-9-]+`, once per
  * module; `href` is an origin-relative path under one of the module's own `staticMounts`, the root
  * mount included, and the console shows it in a panel of its own (framed, the sidebar kept). The
  * page must not forbid framing. The links reach the console through the open client config (`GET
  * /api/config/client`), so anyone can read them: never put a secret in one, and gate the page
  * itself.
  */
final case class ConsoleLink(
    id: String,
    label: String,
    href: String,
    audience: ConsoleLinkAudience,
    group: ConsoleLinkGroup = ConsoleLinkGroup.Top
)

/** A caller of the platform: a superuser (every permission) or a staff user (its platform roles'
  * permissions). Part of the stable SPI.
  */
final case class PlatformCaller(
    userId: Option[String],
    username: String,
    superuser: Boolean,
    permissions: Set[String]
):
  def has(permission: String): Boolean = superuser || permissions.contains(permission)

  /** Merge into the `detail` of the module's `ctx.audit` row for the action. */
  def auditDetail(permission: String): Map[String, String] =
    Map("permission" -> permission, "actorKind" -> (if superuser then "superuser" else "staff"))

object PermissionCheck:
  /** None when the caller holds `permission`; else 403 permission_required naming it. */
  def require(
      caller: Option[PlatformCaller],
      permission: String
  ): Option[(StatusCode, ErrorResponse)] =
    if caller.exists(_.has(permission)) then None
    else
      Some(
        StatusCode.Forbidden -> ErrorResponse(
          "permission_required",
          s"this action requires the permission '$permission'"
        )
      )
