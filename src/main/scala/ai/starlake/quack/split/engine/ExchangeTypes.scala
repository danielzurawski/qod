package ai.starlake.quack.split.engine

import java.util.Locale

/** What the exchange cannot carry: qod-node's `qod_exchange_send` refuses a column whose Arrow form
  * does not read back as the same DuckDB type (`QoD: qod_exchange_send cannot carry a column of
  * type <type> to another node`), and of the types DuckDB 2.0.1 prints only an ENUM is known to be
  * one (an ENUM travels as a dictionary and reads back as VARCHAR). The decision refuses such a
  * plan before any node is claimed (`exchange_type`), so the node's refusal is the backstop of a
  * type that does not print as one: an ENUM declared under a name (`CREATE TYPE mood AS ENUM`)
  * prints `mood`, binds, and is refused at the task's bind, which reruns the statement on one node.
  */
object ExchangeTypes:

  /** The first type a producing stage of `graph` sends that the exchange cannot carry: an output
    * column of a stage whose output feeds an exchange, whose type names an ENUM anywhere (a list, a
    * struct or a map of one included). None when every such column travels.
    */
  def uncarried(facts: PlanFacts, graph: StageGraph): Option[String] =
    val producers = graph.exchanges.map(_.from).toSet
    graph.stages.iterator
      .filter(s => producers(s.id))
      .flatMap(s => facts.operators.lift(s.root).toList.flatMap(_.output))
      .flatMap(c => facts.columns.lift(c).map(_.typeName))
      .find(namesEnum)

  /** Whether a printed DuckDB type holds an ENUM. */
  def namesEnum(typeName: String): Boolean =
    typeName.toUpperCase(Locale.ROOT).contains("ENUM(")
