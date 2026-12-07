package ai.starlake.quack.edge.adapter

/** What a facts call answered ([[QuackHttpAdapter.factsCall]]): the plan facts' text, the node's
  * refusal (of the statement or of the pool's USE), any other failure, or no answer within its
  * bound. The text names the statement's tables and filter values: it is never logged.
  */
enum PlanningAnswer:
  case Answered(text: String)
  case Refused
  case Failed
  case TimedOut
