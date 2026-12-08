package ai.starlake.quack.model

/** A pool's distributed-query settings (spec: QoD distributed queries, "Configuration and
  * metrics"): `enabled` lets the pool's qualifying queries run on several nodes (off runs every
  * statement on one node, as before). It lives on the pool's row, so every replica reads the same
  * value.
  */
final case class SplitSettings(enabled: Boolean = false)

object SplitSettings:
  val Default: SplitSettings = SplitSettings()
