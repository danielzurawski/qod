package ai.starlake.quack.split.engine

/** Where a run's tasks go, decided before the run starts (design: "Scheduling"), over `nodes`
  * claimed nodes, the coordinator first (index 0):
  *
  *   - a stage of one task runs on the coordinator: the final stage, and every reader of a gather;
  *   - a task reading a hash or range exchange runs where its partition lives, partition `p` on
  *     node `p % nodes` ([[Schedule.owner]]);
  *   - any other task (a leaf task, a reader of broadcasts only) may run on any node.
  *
  * An exchange's receivers follow: a hash or range exchange's partitions go to their owners; a
  * broadcast or a gather goes once to each node that may run a task of a stage reading it (every
  * node when one of those tasks may run anywhere). Its senders are the nodes that may run a task of
  * the stage feeding it. Nothing here reads a node's state: [[RunState]] hands the tasks out.
  */
final case class Schedule(graph: StageGraph, nodes: Int):
  require(nodes >= 1, "a run has a node")

  /** Task `t` of stage `s`: the node it must run on, or None when any node may run it. */
  val pins: Vector[Vector[Option[Int]]] = graph.stages.toVector.map { s =>
    val readsPartitioned =
      s.inputs.exists(i => graph.exchange(i.exchange).kind.partitioned)
    Vector.tabulate(s.tasks)(t =>
      if s.tasks == 1 then Some(0)
      else if readsPartitioned then Some(Schedule.owner(t, nodes))
      else None
    )
  }

  /** The nodes that may run a task of stage `s`, in order. */
  def runners(s: Int): List[Int] =
    if pins(s).contains(None) then (0 until nodes).toList
    else pins(s).flatten.distinct.sorted.toList

  /** Each node receiving exchange `e`, in order, with the partitions it owns. */
  def receivers(e: Int): List[(Int, List[Int])] =
    val x = graph.exchange(e)
    if x.kind.partitioned then
      (0 until x.partitions).toList.groupBy(Schedule.owner(_, nodes)).toList.sortBy(_._1)
    else x.readers.flatMap(runners).distinct.sorted.map(_ -> List(0))

  /** The nodes that may send to exchange `e`: those that may run a task of its producer. */
  def senders(e: Int): List[Int] = runners(graph.exchange(e).from)

  /** What node `n` receives, by exchange: the partitions it owns and the nodes that send there.
    * Empty when it receives nothing.
    */
  def openings(n: Int): List[(Int, List[Int], List[Int])] =
    graph.exchanges.flatMap { x =>
      receivers(x.id).collectFirst { case (`n`, parts) => (x.id, parts, senders(x.id)) }
    }

object Schedule:

  /** The node owning partition `p` of a hash or range exchange over `nodes` nodes. */
  def owner(p: Int, nodes: Int): Int = p % nodes
