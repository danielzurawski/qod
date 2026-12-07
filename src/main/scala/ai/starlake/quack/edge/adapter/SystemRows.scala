package ai.starlake.quack.edge.adapter

/** What one statement of the manager's own answered when its rows are read back
  * ([[QuackHttpAdapter.systemRows]]: the engine's writer, an exchange's open and close): its rows,
  * the node's refusal or error with its text, which the caller labels and never shows, any other
  * failure, or no answer within its bound.
  */
enum SystemRows:
  case Answered(rows: List[List[EngineCell]])
  case Refused(message: String)
  case Failed
  case TimedOut
