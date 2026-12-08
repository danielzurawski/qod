package ai.starlake.quack.ondemand.runtime

/** Where a node serves the distributed engine's exchange (qod-node `--exchange-port`, a Flight
  * DoPut endpoint other nodes stream partitions to): on the same address as its quack port, one
  * port above it, on every runtime. Local nodes lease the two ports together (`PortAllocator` of
  * width 2); a Kubernetes pod declares both container ports and its Service both ports; a fleet
  * server's node binds `--node-port` and the one above it (`qod fleet join` passes it on; the
  * server must let the other servers reach both). The spawn scripts pass `QOD_EXCHANGE_PORT` to
  * qod-node as `--exchange-port`; a launcher sets it only for a qod-node whose build marker says
  * `exchange=true` (Linux and macOS builds; Windows serves none).
  */
object ExchangePort:

  /** The spawn scripts' variable. Not a metastore key: no tenant input reaches it. */
  val EnvVar: String = "QOD_EXCHANGE_PORT"

  /** The exchange port of a node serving quack on `nodePort`. */
  def of(nodePort: Int): Int = nodePort + 1
