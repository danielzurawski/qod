#include "facts_plan.hpp"

#include "describer.hpp"

#include "duckdb/common/enum_util.hpp"
#include "duckdb/common/error_data.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/execution/expression_executor.hpp"
#include "duckdb/function/lambda_functions.hpp"
#include "duckdb/main/client_config.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/config.hpp"
#include "duckdb/optimizer/aggregate_function_rewriter.hpp"
#include "duckdb/optimizer/build_probe_side_optimizer.hpp"
#include "duckdb/optimizer/constant_or_null_simplification.hpp"
#include "duckdb/optimizer/cte_filter_pusher.hpp"
#include "duckdb/optimizer/cte_inlining.hpp"
#include "duckdb/optimizer/deliminator.hpp"
#include "duckdb/optimizer/empty_result_pullup.hpp"
#include "duckdb/optimizer/filter_pullup.hpp"
#include "duckdb/optimizer/filter_pushdown.hpp"
#include "duckdb/optimizer/join_order/join_order_optimizer.hpp"
#include "duckdb/optimizer/limit_pushdown.hpp"
#include "duckdb/optimizer/optimizer.hpp"
#include "duckdb/optimizer/outer_join_simplification.hpp"
#include "duckdb/optimizer/remove_duplicate_groups.hpp"
#include "duckdb/optimizer/remove_unused_columns.hpp"
#include "duckdb/optimizer/topn_optimizer.hpp"
#include "duckdb/parser/parser.hpp"
#include "duckdb/planner/expression/bound_aggregate_expression.hpp"
#include "duckdb/planner/expression/bound_case_expression.hpp"
#include "duckdb/planner/expression/bound_cast_expression.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/expression/bound_comparison_expression.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckdb/planner/expression/bound_window_expression.hpp"
#include "duckdb/planner/expression_iterator.hpp"
#include "duckdb/planner/filter/expression_filter.hpp"
#include "duckdb/planner/logical_operator_visitor.hpp"
#include "duckdb/planner/operator/logical_aggregate.hpp"
#include "duckdb/planner/operator/logical_cte.hpp"
#include "duckdb/planner/operator/logical_cteref.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/planner/operator/logical_join.hpp"
#include "duckdb/planner/operator/logical_materialized_cte.hpp"
#include "duckdb/planner/operator/logical_projection.hpp"
#include "duckdb/planner/operator/logical_secure_view.hpp"
#include "duckdb/planner/subquery/flatten_dependent_join.hpp"
#include "duckdb/planner/subquery/recursive_dependent_join_planner.hpp"
#include "duckdb/transaction/meta_transaction.hpp"

#include <functional>
#include <set>
#include <stdexcept>

namespace qod {

using namespace duckdb;

FactsOptimizer FactsOptimizerHandling(OptimizerType type) {
	switch (type) {
	// Rewrites that hold for any data and leave a plan SQL can express.
	case OptimizerType::EXPRESSION_REWRITER:
	case OptimizerType::CTE_INLINING:
	// As on the node, so that an average the node rewrites to SUM(x) / COUNT(x) is that in every stage too, and one
	// it leaves native is finished as native (stage_sql.cpp's FinalAggregate): the two forms give different doubles.
	case OptimizerType::AGGREGATE_FUNCTION_REWRITER:
	case OptimizerType::FILTER_PULLUP:
	case OptimizerType::FILTER_PUSHDOWN:
	case OptimizerType::CTE_FILTER_PUSHER:
	case OptimizerType::DELIMINATOR:
	case OptimizerType::EMPTY_RESULT_PULLUP:
	case OptimizerType::OUTER_JOIN_SIMPLIFICATION:
	case OptimizerType::UNUSED_COLUMNS:
	case OptimizerType::DUPLICATE_GROUPS:
	case OptimizerType::LIMIT_PUSHDOWN:
	case OptimizerType::TOP_N:
	// Read estimates, never change an answer.
	case OptimizerType::JOIN_ORDER:
	case OptimizerType::BUILD_SIDE_PROBE_SIDE:
		return FactsOptimizer::INCLUDED;
	// Not an optimizer.
	case OptimizerType::INVALID:
	// Decided by statistics: raw min and max could fold a filter on a masked column away, and reveal them.
	case OptimizerType::STATISTICS_PROPAGATION:
	case OptimizerType::ROW_GROUP_PRUNER:
	case OptimizerType::TOP_N_WINDOW_ELIMINATION:
	case OptimizerType::PROJECTION_PLACEMENT:
	// Physical or execution-time: projection maps, partitioned pipelines, dynamic filters, reader pushdowns.
	case OptimizerType::COLUMN_LIFETIME:
	case OptimizerType::COMPRESSED_MATERIALIZATION:
	case OptimizerType::JOIN_FILTER_PUSHDOWN:
	case OptimizerType::PARTITIONED_EXECUTION:
	case OptimizerType::TYPE_PUSHDOWN:
	case OptimizerType::SCALAR_FN_PUSHDOWN:
	case OptimizerType::SAMPLING_PUSHDOWN:
	case OptimizerType::REMOTE_PUSHDOWN:
	// A rowid self-join, or plans the stage writer would have to undo.
	case OptimizerType::LATE_MATERIALIZATION:
	case OptimizerType::ROW_NUMBER_REWRITER:
	case OptimizerType::WINDOW_SELF_JOIN:
	case OptimizerType::SELF_JOIN_AGGREGATE:
	case OptimizerType::COMMON_SUBPLAN:
	case OptimizerType::MATERIALIZED_CTE:
	case OptimizerType::AGGREGATE_REUSE:
	case OptimizerType::PROJECTION_PULLUP:
	case OptimizerType::COMMON_SUBEXPRESSIONS:
	case OptimizerType::REORDER_FILTER:
	case OptimizerType::REDUNDANT_ORDER_KEYS:
	case OptimizerType::JOIN_ELIMINATION:
	case OptimizerType::UNNEST_REWRITER:
	case OptimizerType::REGEX_RANGE:
	// A long IN list becomes a mark join over a chunk scan, outside the closed operator list.
	case OptimizerType::IN_CLAUSE:
	// The planner places and decomposes aggregates itself, and runs a grouping-sets aggregate whole or splits it at
	// its finest grouping into one gathered final task.
	case OptimizerType::PARTIAL_AGGREGATE_PUSHDOWN:
	case OptimizerType::COMMON_AGGREGATE:
	case OptimizerType::DISTINCT_AGGREGATE_REWRITE:
	case OptimizerType::GROUPING_SETS:
	// Extensions never run on a facts plan.
	case OptimizerType::EXTENSION:
		return FactsOptimizer::EXCLUDED;
	default:
		return FactsOptimizer::UNKNOWN;
	}
}

unique_ptr<LogicalOperator> OptimizeForFacts(Binder &binder, ClientContext &context, unique_ptr<LogicalOperator> plan,
                                             const std::function<void(LogicalOperator &)> &at_join_elimination) {
	// The optimizer object only holds the context, the binder and the expression rewriter's rules: nothing here
	// goes through Optimizer::Optimize, whose disabled_optimizers check reads the database's global setting.
	Optimizer optimizer(binder, context);
	auto run = [&](OptimizerType type, const std::function<void()> &step) {
		if (FactsOptimizerHandling(type) != FactsOptimizer::INCLUDED) {
			throw std::logic_error("plan facts: optimizer " + EnumUtil::ToString(type) + " is not allowlisted");
		}
		context.InterruptCheck();
		step();
	};
	LogicalSecureView::AnalyzeStatistics(*plan);
	run(OptimizerType::EXPRESSION_REWRITER, [&] {
		optimizer.rewriter.VisitOperator(*plan);
		ConstantOrNullSimplification constant_or_null(context);
		plan = constant_or_null.Optimize(std::move(plan));
	});
	run(OptimizerType::CTE_INLINING, [&] {
		CTEInlining inlining(optimizer);
		plan = inlining.Optimize(std::move(plan));
	});
	// DuckDB runs SELF_JOIN_AGGREGATE between the two; it rewrites a self-join under a parent that ignores duplicates
	// into a GROUP BY with min and max only, so it leaves every average as it was. Unlike the other passes here, this
	// one changes results (an average's two forms give different doubles), so it runs exactly when the node runs it:
	// not when disabled_optimizers names it or enable_optimizer is off, which a trusted init statement can set. Its
	// rules read COMMON_AGGREGATE and STATISTICS_PROPAGATION in disabled_optimizers the same way.
	if (!Optimizer::OptimizerDisabled(context, OptimizerType::AGGREGATE_FUNCTION_REWRITER)) {
		run(OptimizerType::AGGREGATE_FUNCTION_REWRITER, [&] {
			AggregateFunctionRewriter rewriter(optimizer);
			rewriter.Optimize(plan);
		});
	}
	run(OptimizerType::FILTER_PULLUP, [&] {
		FilterPullup pullup;
		plan = pullup.Rewrite(std::move(plan));
	});
	run(OptimizerType::FILTER_PUSHDOWN, [&] {
		FilterPushdown pushdown(optimizer);
		unordered_set<TableIndex> top_bindings;
		pushdown.CheckMarkToSemi(*plan, top_bindings);
		plan = pushdown.Rewrite(std::move(plan));
	});
	run(OptimizerType::CTE_FILTER_PUSHER, [&] {
		CTEFilterPusher pusher(optimizer);
		plan = pusher.Optimize(std::move(plan));
	});
	CTEFilterPusher::ClearDependencies(*plan);
	run(OptimizerType::DELIMINATOR, [&] {
		Deliminator deliminator(context);
		plan = deliminator.Optimize(std::move(plan));
	});
	run(OptimizerType::CTE_INLINING, [&] {
		CTEInlining inlining(optimizer);
		plan = inlining.Optimize(std::move(plan));
	});
	run(OptimizerType::EMPTY_RESULT_PULLUP, [&] {
		EmptyResultPullup pullup;
		plan = pullup.Optimize(std::move(plan));
	});
	run(OptimizerType::OUTER_JOIN_SIMPLIFICATION, [&] {
		OuterJoinSimplification simplification;
		simplification.VisitOperator(*plan);
	});
	run(OptimizerType::JOIN_ORDER, [&] {
		JoinOrderOptimizer join_order(context);
		plan = join_order.Optimize(std::move(plan));
	});
	// Where the node runs JOIN_ELIMINATION, which the facts leave out: after JOIN_ORDER, before UNUSED_COLUMNS.
	at_join_elimination(*plan);
	run(OptimizerType::UNUSED_COLUMNS, [&] {
		RemoveUnusedColumns unused(optimizer);
		unused.VisitOperator(plan);
	});
	run(OptimizerType::DUPLICATE_GROUPS, [&] {
		RemoveDuplicateGroups remove(optimizer);
		remove.VisitOperator(*plan);
	});
	run(OptimizerType::BUILD_SIDE_PROBE_SIDE, [&] {
		BuildProbeSideOptimizer build_probe(context, *plan);
		build_probe.VisitOperator(*plan);
	});
	run(OptimizerType::LIMIT_PUSHDOWN, [&] {
		LimitPushdown limit_pushdown;
		plan = limit_pushdown.Optimize(std::move(plan));
	});
	run(OptimizerType::TOP_N, [&] {
		TopN topn(context);
		plan = topn.Optimize(std::move(plan));
	});
	return plan;
}

namespace {

bool IsStatementText(const std::string &name) {
	return name == "current_query" || name == "duckdb_prepared_statements";
}

//! The start of the message DuckDB's scalar-subquery guard raises (plan_subquery.cpp, DuckDB 2.0.1).
constexpr const char *kScalarGuardMessage = "More than one row returned by a subquery used as an expression";

bool IsColumn(const Expression &expr, TableIndex table, idx_t column) {
	return expr.GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF &&
	       expr.Cast<BoundColumnRefExpression>().Binding() == ColumnBinding(table, ProjectionIndex(column));
}

bool IsBigintOne(const Expression &expr) {
	if (expr.GetExpressionClass() != ExpressionClass::BOUND_CONSTANT) {
		return false;
	}
	auto &value = expr.Cast<BoundConstantExpression>().GetValue();
	return !value.IsNull() && value.type().id() == LogicalTypeId::BIGINT && value.GetValue<int64_t>() == 1;
}

bool IsAggregateNamed(const Expression &expr, const std::string &name) {
	return expr.GetExpressionClass() == ExpressionClass::BOUND_AGGREGATE &&
	       expr.Cast<BoundAggregateExpression>().Function().GetName().GetIdentifierName() == name;
}

//! `count > 1` with `count` the aggregate's column 1, either way round.
bool IsCountAboveOne(const Expression &expr, TableIndex aggregates) {
	if (expr.GetExpressionClass() != ExpressionClass::BOUND_FUNCTION) {
		return false;
	}
	auto &cmp = expr.Cast<BoundFunctionExpression>();
	auto type = expr.GetExpressionType();
	if (type == ExpressionType::COMPARE_GREATERTHAN) {
		return IsColumn(BoundComparisonExpression::Left(cmp), aggregates, 1) &&
		       IsBigintOne(BoundComparisonExpression::Right(cmp));
	}
	if (type == ExpressionType::COMPARE_LESSTHAN) {
		return IsBigintOne(BoundComparisonExpression::Left(cmp)) &&
		       IsColumn(BoundComparisonExpression::Right(cmp), aggregates, 1);
	}
	return false;
}

//! The error() call of DuckDB's guard on an uncorrelated scalar subquery when `projection` is that guard: one
//! CASE WHEN count > 1 THEN error(<DuckDB's message>) ELSE first END over an aggregate of no group answering
//! first(x) and count_star(), in that order; else null.
const Expression *ScalarGuardCall(LogicalProjection &projection) {
	if (projection.expressions.size() != 1 || projection.children.size() != 1 ||
	    projection.children[0]->type != LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY) {
		return nullptr;
	}
	auto &aggregate = projection.children[0]->Cast<LogicalAggregate>();
	if (!aggregate.groups.empty() || aggregate.grouping_sets.size() > 1 || !aggregate.grouping_functions.empty() ||
	    aggregate.expressions.size() != 2 || !IsAggregateNamed(*aggregate.expressions[0], "first") ||
	    !IsAggregateNamed(*aggregate.expressions[1], "count_star")) {
		return nullptr;
	}
	auto &expr = *projection.expressions[0];
	if (expr.GetExpressionClass() != ExpressionClass::BOUND_CASE) {
		return nullptr;
	}
	auto &guard = expr.Cast<BoundCaseExpression>();
	if (guard.CaseChecks().size() != 1 || !IsColumn(guard.Else(), aggregate.aggregate_index, 0)) {
		return nullptr;
	}
	auto &check = guard.CaseChecks()[0];
	if (!IsCountAboveOne(*check.when_expr, aggregate.aggregate_index) ||
	    check.then_expr->GetExpressionClass() != ExpressionClass::BOUND_FUNCTION) {
		return nullptr;
	}
	auto &call = check.then_expr->Cast<BoundFunctionExpression>();
	if (call.Function().GetName().GetIdentifierName() != "error" || call.GetChildren().size() != 1 ||
	    call.GetChildren()[0]->GetExpressionClass() != ExpressionClass::BOUND_CONSTANT) {
		return nullptr;
	}
	auto &message = call.GetChildren()[0]->Cast<BoundConstantExpression>().GetValue();
	if (message.IsNull() || message.type().id() != LogicalTypeId::VARCHAR ||
	    StringValue::Get(message).rfind(kScalarGuardMessage, 0) != 0) {
		return nullptr;
	}
	return check.then_expr.get();
}

//! What the bound plan calls: statement-text, VOLATILE and session-dependent functions, and the value of every
//! CONSISTENT_WITHIN_QUERY call over constants, evaluated once, here.
class FunctionFacts {
public:
	explicit FunctionFacts(ClientContext &context) : context_(context) {
	}

	void Walk(LogicalOperator &op) {
		if (op.type == LogicalOperatorType::LOGICAL_GET) {
			auto &get = op.Cast<LogicalGet>();
			if (IsStatementText(get.function.GetQualifiedName().Name().GetIdentifierName())) {
				statement_text = true;
			}
		}
		if (op.type == LogicalOperatorType::LOGICAL_PROJECTION) {
			if (auto *call = ScalarGuardCall(op.Cast<LogicalProjection>())) {
				guard_calls_.insert(call);
			}
		}
		LogicalOperatorVisitor::EnumerateExpressions(op, [&](unique_ptr<Expression> *expr) { Visit(**expr); });
		for (auto &child : op.children) {
			Walk(*child);
		}
	}

	std::string Refusal() const {
		if (statement_text) {
			return "statement_text_function";
		}
		if (volatile_call) {
			return "volatile_function";
		}
		if (session_dependent) {
			return "session_dependent_function";
		}
		return "";
	}

	//! Evaluates, once, the foldable CONSISTENT_WITHIN_QUERY calls the walk found: only when the statement has
	//! facts, so that nothing a refused statement names is evaluated. A failed evaluation is a refusal.
	void Evaluate() {
		for (auto *call : candidates_) {
			Record(*call);
		}
	}

	std::vector<TimeValue> values;

private:
	void Visit(Expression &expr) {
		switch (expr.GetExpressionClass()) {
		case ExpressionClass::BOUND_FUNCTION: {
			// DuckDB's scalar-subquery guard (ScalarGuardCall): its error() raises only on a count taken over every
			// row of the subquery, so it is not the per-row volatile call this walk refuses.
			if (guard_calls_.count(&expr)) {
				break;
			}
			auto &call = expr.Cast<BoundFunctionExpression>();
			auto name = call.Function().GetName().GetIdentifierName();
			if (IsStatementText(name)) {
				statement_text = true;
			}
			auto stability = call.Function().GetStability();
			if (stability == FunctionStability::VOLATILE) {
				volatile_call = true;
			} else if (stability == FunctionStability::CONSISTENT_WITHIN_QUERY) {
				// Constant folding does not reach a lambda's body, so a call there cannot become a time value.
				if (call.IsFoldable() && lambda_depth_ == 0) {
					candidates_.push_back(&call);
					return;
				}
				session_dependent = true;
			}
			// EnumerateChildren does not visit a lambda's body, which the call's bind info holds.
			if (call.Function().HasBindLambdaCallback() && call.BindInfo()) {
				auto *data = dynamic_cast<LambdaFunctionData *>(call.BindInfo().get());
				if (!data) {
					// Bind info of another type holds a body this walk cannot read: fail closed, as for a value
					// the walk cannot evaluate.
					session_dependent = true;
				}
				auto body = data ? data->GetLambdaExpression() : nullptr;
				if (body) {
					lambda_depth_++;
					Visit(const_cast<Expression &>(*body));
					lambda_depth_--;
				}
			}
			break;
		}
		case ExpressionClass::BOUND_AGGREGATE:
			Stability(expr.Cast<BoundAggregateExpression>().Function().GetStability());
			break;
		case ExpressionClass::BOUND_WINDOW: {
			auto &window = expr.Cast<BoundWindowExpression>();
			if (window.AggregateFunction()) {
				Stability(window.AggregateFunction()->GetStability());
			} else if (window.WindowFunction()) {
				Stability(window.WindowFunction()->GetStability());
			}
			break;
		}
		default:
			break;
		}
		ExpressionIterator::EnumerateChildren(expr, [&](Expression &child) { Visit(child); });
	}

	void Stability(FunctionStability stability) {
		if (stability == FunctionStability::VOLATILE) {
			volatile_call = true;
		} else if (stability == FunctionStability::CONSISTENT_WITHIN_QUERY) {
			session_dependent = true;
		}
	}

	void Record(BoundFunctionExpression &call) {
		TimeValue value;
		value.function = call.Function().GetName().GetIdentifierName();
		value.type = call.GetReturnType().ToString();
		for (auto &child : call.GetChildren()) {
			Value arg;
			if (!ExpressionExecutor::TryEvaluateScalar(context_, *child, arg)) {
				session_dependent = true;
				return;
			}
			value.args.push_back(arg.ToString());
		}
		Value result;
		if (!ExpressionExecutor::TryEvaluateScalar(context_, call, result)) {
			session_dependent = true;
			return;
		}
		value.value = result.ToString();
		for (auto &seen : values) {
			if (seen.function == value.function && seen.type == value.type && seen.args == value.args) {
				return;
			}
		}
		values.push_back(std::move(value));
	}

	ClientContext &context_;
	std::vector<BoundFunctionExpression *> candidates_;
	std::set<const Expression *> guard_calls_;
	int lambda_depth_ = 0;
	bool statement_text = false;
	bool volatile_call = false;
	bool session_dependent = false;
};

//! Whether an error is one the facts call answers with a refusal: anything but an interrupt or a fault.
bool Refusable(std::exception &error) {
	auto type = ErrorData(error).Type();
	return type != ExceptionType::INTERRUPT && type != ExceptionType::FATAL && type != ExceptionType::INTERNAL;
}

//! The reads the facts' clock does not fix, refused wherever the statement reaches them. current_setting(): its
//! value can be a secret, and time values are rendered into SQL. getvariable(): folded to the variable's value
//! while binding. current_schemas() and in_search_path(): the search path. age(x): DuckDB classes it CONSISTENT,
//! and it reads the current date at run time, on each task's clock. current_schema(), current_database(),
//! current_catalog (a macro over current_database()) and txid_current(): session state the writer's session
//! answers differently. The built-in macros over them (pg_catalog.current_database() and its kin) are refused by
//! their own names and by their bodies' calls.
bool RefusedRead(const ReachedCall &call) {
	static const std::set<std::string> kRefused = {"current_setting", "getvariable",      "current_schemas",
	                                               "in_search_path",  "current_schema",   "current_database",
	                                               "current_catalog", "txid_current"};
	return kRefused.count(call.name) != 0 || (call.name == "age" && call.arguments == 1);
}

//! "session_dependent_function" when `sql` reaches a read RefusedRead names, in its own text or in any view, macro
//! or stored expression (the node's item 32 B name walk, ReachedCalls), or when the walk cannot list every call
//! it reaches; else "".
std::string SessionReadRefusal(ClientContext &context, const std::string &sql) {
	std::vector<ReachedCall> calls;
	try {
		calls = ReachedCalls(context, sql);
	} catch (std::exception &error) {
		if (!Refusable(error)) {
			throw;
		}
		return "session_dependent_function";
	}
	for (auto &call : calls) {
		if (RefusedRead(call)) {
			return "session_dependent_function";
		}
	}
	return "";
}

//! The session's value of `name`, or "" when no loaded extension declares it.
std::string SettingText(ClientContext &context, const char *name) {
	ExtensionOption option;
	if (!DBConfig::GetConfig(context).user_settings.TryGetExtensionOption(Identifier(name), option)) {
		return "";
	}
	Value value;
	if (!context.TryGetCurrentSetting(Identifier(name), value) || value.IsNull()) {
		return "";
	}
	return value.ToString();
}

} // namespace

FactsClock ClockOf(ClientContext &context) {
	return FactsClock {MetaTransaction::Get(context).start_timestamp.value, SettingText(context, "TimeZone"),
	                   SettingText(context, "Calendar")};
}

ClockPin::ClockPin(ClientContext &context, const FactsClock &clock)
    : context_(context), transaction_(&MetaTransaction::Get(context)), start_(transaction_->start_timestamp),
      pinned_(clock.start) {
	try {
		Set("TimeZone", clock.time_zone);
		Set("Calendar", clock.calendar);
	} catch (...) {
		Restore();
		throw;
	}
	transaction_->start_timestamp = pinned_;
}

ClockPin::~ClockPin() {
	Restore();
}

void ClockPin::Release() {
	released_ = true;
	saved_.clear();
}

void ClockPin::Set(const char *name, const std::string &text) {
	auto &global = DBConfig::GetConfig(context_).user_settings;
	ExtensionOption option;
	if (!global.TryGetExtensionOption(Identifier(name), option) || !option.setting_index.IsValid()) {
		return;
	}
	// Saved before any skip, as SettingsPin does, so that a SET the statement itself runs under the pin is undone
	// when the pin ends.
	auto index = option.setting_index.GetIndex();
	auto &local = ClientConfig::GetConfig(context_).user_settings;
	Saved saved {index, local.IsSet(index), Value()};
	if (saved.was_set) {
		local.TryGetSetting(global, index, saved.value);
	}
	saved_.push_back(saved);
	if (text.empty()) {
		return;
	}
	if (option.info) {
		// SET runs the hook after the check (PhysicalSet::SetExtensionVariable), and the pin cannot run it the
		// same way: refused rather than diverge. ICU declares none in DuckDB 2.0.1; a DuckDB bump must check this
		// again.
		throw InvalidInputException("QoD: the clock pin cannot set %s: the setting carries an OnSet hook", name);
	}
	Value value(text);
	if (option.set_function) {
		// The setting's own check, as SET runs it: an unknown zone or calendar throws.
		option.set_function(context_, SetScope::SESSION, value);
	}
	// A value the session already reads is left as it is: setting it would change nothing a statement reads, and
	// the policy binders refuse every setting a session holds (PolicySettingsOverridden), so a principal with row
	// or column policies could never read under a clock that is its node's own.
	Value current;
	if (context_.TryGetCurrentSetting(Identifier(name), current) && !current.IsNull() &&
	    current.ToString() == value.ToString()) {
		return;
	}
	local.SetUserSetting(index, value);
}

void ClockPin::Restore() {
	if (released_) {
		return;
	}
	auto &local = ClientConfig::GetConfig(context_).user_settings;
	for (auto saved = saved_.rbegin(); saved != saved_.rend(); ++saved) {
		if (saved->was_set) {
			local.SetUserSetting(saved->index, saved->value);
		} else {
			local.ClearSetting(saved->index);
		}
	}
	saved_.clear();
	// The transaction the pin was made in, if it is still the context's and still holds the pinned start; else it
	// ended (a commit or a rollback while the pin lived) and is not touched again.
	auto &transactions = context_.transaction;
	if (transactions.HasActiveTransaction() && &transactions.ActiveTransaction() == transaction_ &&
	    transaction_->start_timestamp == pinned_) {
		transaction_->start_timestamp = start_;
	}
}

// The audit behind the list (DuckDB 2.0.1 sources). Listed, with what reads each:
//   default_collation: collation_binding.cpp:29, minmax.cpp:365, list_sort.cpp:69 (a string's comparisons).
//   ieee_floating_point_ops: arithmetic.cpp:1440 and 1788 (the bind of / and % over floats), numeric.cpp:25 and 36.
//   error_on_division_by_zero: arithmetic.cpp:1416, 1425, 1441, 1551, 1791 (NULL or an error), and the optimizer's
//     arithmetic_simplification.cpp:80.
//   dialect_compatibility_mode: lambda_functions.cpp:49 (a lambda's index starts at 0 under SPARK),
//     bind_select_node.cpp:193 and 612.
//   scalar_subquery_error_on_multiple_rows: plan_subquery.cpp:276 and join_hashtable.cpp:91 (an error, or any one
//     row of the subquery).
//   legacy_disable_null_type: binder.cpp:413 (a NULL column's type, "NULL" or INTEGER).
//   old_implicit_casting: types.cpp:1170 and cast_function_set.cpp:261 (which overload binds, what two types unify
//     to). cast_function_set.cpp:263 reads the GLOBAL value alone where a cast's cost is asked with no context, which
//     no session pin reaches; it adds one cast, from a type that is not BLOB to VARCHAR, at a cost above every
//     other, and the exporter writes each cast out (CAST(x AS VARCHAR)), so a stage statement asks for none.
//   json_geometry_format (json): json_create.cpp:113 (a GEOMETRY as WKT or GeoJSON, read when the function runs).
//   parquet_can_have_nan (parquet): parquet_reader.cpp:1405 (ParquetOptions), read at parquet_reader.cpp:1871 and
//     2145-2150 and parquet_statistics.cpp:113: whether a row group or a page of a file with no nan_count is pruned
//     on its min and max under a FLOAT or DOUBLE filter, so which rows a filtered read answers.
//   binary_as_string (parquet; parquet_reader.cpp:664 and 1403), enable_geoparquet_conversion (parquet;
//     parquet_geometry.cpp:359): the type a Parquet file's column is read as when nothing says it. Pinned as a
//     precaution. Both are session class, so a tenant user can set one; the facts then refuse session_setting and the
//     statement stays on one node. A stage reads catalog tables only, whose columns' types the catalog gives, and one
//     run on 2.0.1 with ducklake (a table (b BLOB, g GEOMETRY) written to a Parquet file, data inlining off) answered
//     the same values and types under binary_as_string = true and enable_geoparquet_conversion = false; but that run
//     does not cover a Parquet file another writer made and registered in a DuckLake catalog, so neither is excluded.
//   preserve_identifier_case: client_context.cpp:1545, the parser's (peg/matcher.hpp:206 folds a non-quoted
//     identifier); the exporter writes a struct's field names unquoted (struct_pack(K := ...), STRUCT(K INTEGER)).
//   allow_parser_override_extension: client_context.cpp:1550, parser.cpp:262 and parse_iterator.cpp:84 (whether a
//     parser extension reads the statement before DuckDB's parser, or instead of it). Held with current_dialect and
//     active_grammar_extensions (parser_context.cpp:27, ClientConfig members no setting index reaches:
//     ParserRefusal), which change the grammar: none can change a parse without an extension that registers a
//     parser, a dialect or a grammar, and none a node loads does (quack, ducklake, httpfs, iceberg, avro, postgres),
//     so these three are refused, fail closed, should one ever do.
// Left out, each for a reason that must hold again at a DuckDB bump:
//   default_order, default_null_order: the exporter writes ASC or DESC and NULLS FIRST or LAST from the bound node,
//     list_sort's and list_grade_up's included (their unbind writes both arguments). Both are settings a tenant's
//     init SQL may set.
//   integer_division, regex_match_operator_semantics: the transformer's (transform_expression.cpp:1597 and 930), on
//     the infix / and ~ only; the exporter writes a bound function as a qualified call ("system".main."/"(...)).
//   lambda_syntax: bind_function_expression.cpp:213, never read for the `lambda x:` form the exporter writes.
//   TimeZone, Calendar: ClockPin's.
//   schema, search_path: the exported names are qualified, and the handle signs the session's path.
//   order_by_non_integer_literal, disable_timestamptz_casts, table_function_identifier_conversion,
//     max_expression_depth, ignore_unknown_crs, pivot_limit: an error or none, never other rows.
//   preserve_insertion_order and every threshold, optimizer and debug setting: the plan's shape or the order of
//     rows no ORDER BY fixes.
const std::vector<StageSetting> &StageSettings() {
	static const std::vector<StageSetting> settings {
	    {"default_collation", "", false, false, false},
	    {"ieee_floating_point_ops", "true", true, false, false},
	    {"error_on_division_by_zero", "true", true, false, false},
	    {"dialect_compatibility_mode", "NONE", false, false, false},
	    {"scalar_subquery_error_on_multiple_rows", "true", true, false, false},
	    {"legacy_disable_null_type", "false", true, false, false},
	    {"old_implicit_casting", "false", true, false, false},
	    {"json_geometry_format", "wkt", false, false, true},
	    {"parquet_can_have_nan", "false", true, false, true},
	    {"binary_as_string", "false", true, false, true},
	    {"enable_geoparquet_conversion", "true", true, false, true},
	    {"preserve_identifier_case", "preserve_case", false, true, false},
	    {"allow_parser_override_extension", "DEFAULT", false, true, false},
	};
	return settings;
}

namespace {

const char *const kCollationSetting = "default_collation";

//! Whether `op` or an operator under it groups and computes an average of an integer or a DECIMAL, which avg.cpp
//! sums exactly: a numeric argument (the only kind DuckDB's AvgRewriteRule matches) other than FLOAT and DOUBLE.
bool HoldsGroupedExactAverage(LogicalOperator &op) {
	if (op.type == LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY) {
		auto &aggregate = op.Cast<LogicalAggregate>();
		if (!aggregate.groups.empty()) {
			for (auto &expression : aggregate.expressions) {
				auto &call = expression->Cast<BoundAggregateExpression>();
				if (call.Function().GetName().GetIdentifierName() == "avg" && call.GetChildren().size() == 1) {
					auto &type = call.GetChildren()[0]->GetReturnType();
					if (type.IsNumeric() && type.id() != LogicalTypeId::FLOAT && type.id() != LogicalTypeId::DOUBLE) {
						return true;
					}
				}
			}
		}
	}
	for (auto &child : op.children) {
		if (HoldsGroupedExactAverage(*child)) {
			return true;
		}
	}
	return false;
}

//! What the side walk looks for: whether one expression, its children aside, is of the kind asked.
using ExpressionTest = std::function<bool(const Expression &)>;

//! Whether `expr` or an expression under it is one `test` answers true for.
bool Holds(const Expression &expr, const ExpressionTest &test) {
	if (test(expr)) {
		return true;
	}
	bool found = false;
	ExpressionIterator::EnumerateChildren(expr, [&](const Expression &child) { found = found || Holds(child, test); });
	return found;
}

//! Whether `expr` is a call of a VOLATILE function.
bool IsVolatileCall(const Expression &expr) {
	return expr.GetExpressionClass() == ExpressionClass::BOUND_FUNCTION &&
	       expr.Cast<BoundFunctionExpression>().Function().GetStability() == FunctionStability::VOLATILE;
}

//! Whether `expr`, its children aside, is a test that raises nothing over operands that raise nothing: a comparison
//! (IS [NOT] DISTINCT FROM included), BETWEEN, AND, OR, NOT, IS NULL or IS NOT NULL. DuckDB 2.0.1 binds a comparison
//! and BETWEEN as functions, of their own expression types.
bool IsRaiseFreeTest(const Expression &expr) {
	switch (expr.GetExpressionClass()) {
	case ExpressionClass::BOUND_CONJUNCTION:
		return expr.GetExpressionType() == ExpressionType::CONJUNCTION_AND ||
		       expr.GetExpressionType() == ExpressionType::CONJUNCTION_OR;
	case ExpressionClass::BOUND_OPERATOR:
		return expr.GetExpressionType() == ExpressionType::OPERATOR_NOT ||
		       expr.GetExpressionType() == ExpressionType::OPERATOR_IS_NULL ||
		       expr.GetExpressionType() == ExpressionType::OPERATOR_IS_NOT_NULL;
	case ExpressionClass::BOUND_FUNCTION:
		return BoundComparisonExpression::IsComparison(expr) ||
		       expr.GetExpressionType() == ExpressionType::COMPARE_BETWEEN;
	default:
		return false;
	}
}

//! Whether `expr` is a column reference, a constant or a test IsRaiseFreeTest names: an operand such a test reads
//! without raising.
bool IsRaiseFreeOperand(const Expression &expr) {
	switch (expr.GetExpressionClass()) {
	case ExpressionClass::BOUND_COLUMN_REF:
	case ExpressionClass::BOUND_REF:
	case ExpressionClass::BOUND_CONSTANT:
		return true;
	default:
		return IsRaiseFreeTest(expr);
	}
}

//! Whether `expr` may raise when it runs, its children aside (Holds looks at them): anything but a column reference, a
//! constant, a TRY_CAST, which answers NULL where its cast fails, and a test IsRaiseFreeTest names whose operands are
//! all IsRaiseFreeOperand. Fail closed: every other expression counts, whatever it calls, a cast that cannot fail
//! included, and so does such a test over anything else, a TRY_CAST or an implicit cast included.
bool MayRaise(const Expression &expr) {
	switch (expr.GetExpressionClass()) {
	case ExpressionClass::BOUND_COLUMN_REF:
	case ExpressionClass::BOUND_REF:
	case ExpressionClass::BOUND_CONSTANT:
		return false;
	default:
		break;
	}
	if (IsRaiseFreeTest(expr)) {
		bool operands_raise_free = true;
		ExpressionIterator::EnumerateChildren(expr, [&](const Expression &child) {
			operands_raise_free = operands_raise_free && IsRaiseFreeOperand(child);
		});
		return !operands_raise_free;
	}
	return !(BoundCastExpression::IsCast(expr) && BoundCastExpression::IsTryCast(expr.Cast<BoundFunctionExpression>()));
}

//! Whether an expression of `op` itself, a scan's pushed filters included, holds one `test` answers true for. A
//! filter of another kind than an expression counts as one that does.
bool OperatorHolds(LogicalOperator &op, const ExpressionTest &test) {
	bool found = false;
	LogicalOperatorVisitor::EnumerateExpressions(op, [&](unique_ptr<Expression> *expr) {
		found = found || Holds(**expr, test);
	});
	if (found || op.type != LogicalOperatorType::LOGICAL_GET) {
		return found;
	}
	auto filter_holds = [&](const TableFilter &filter) {
		return filter.filter_type != TableFilterType::EXPRESSION_FILTER ||
		       Holds(*ExpressionFilter::GetExpressionFilter(filter, "plan facts").expr, test);
	};
	auto &filters = op.Cast<LogicalGet>().table_filters;
	for (auto &entry : filters) {
		if (filter_holds(entry.Filter())) {
			return true;
		}
	}
	for (auto &filter : filters.GetMultiColumnFilters()) {
		if (filter_holds(*filter)) {
			return true;
		}
	}
	return false;
}

//! Whether `op`, an operator under it or a CTE they read (by its index, in `ctes`: a materialized CTE's definition, a
//! recursive CTE's both parts) holds an expression `test` answers true for (OperatorHolds). A CTE read whose CTE is
//! not in `ctes` counts as one that does.
bool SubtreeHolds(LogicalOperator &op, const unordered_map<TableIndex, LogicalOperator *> &ctes,
                  unordered_set<TableIndex> &read, const ExpressionTest &test) {
	if (OperatorHolds(op, test)) {
		return true;
	}
	if (op.type == LogicalOperatorType::LOGICAL_CTE_REF) {
		auto index = op.Cast<LogicalCTERef>().cte_index;
		auto definition = ctes.find(index);
		if (definition == ctes.end()) {
			return true;
		}
		if (read.insert(index).second) {
			auto &cte = *definition->second;
			auto parts = cte.type == LogicalOperatorType::LOGICAL_MATERIALIZED_CTE ? 1 : cte.children.size();
			for (idx_t i = 0; i < parts; i++) {
				if (SubtreeHolds(*cte.children[i], ctes, read, test)) {
					return true;
				}
			}
		}
	}
	for (auto &child : op.children) {
		if (SubtreeHolds(*child, ctes, read, test)) {
			return true;
		}
	}
	return false;
}

//! Adds to `tables` the table index of every column the expressions of `op` itself read, as DuckDB 2.0.1's
//! JoinElimination collects its ref_table_ids (VisitOperatorExpressions, children of expressions included).
void ReadTables(LogicalOperator &op, unordered_set<TableIndex> &tables) {
	std::function<void(const Expression &)> collect = [&](const Expression &expr) {
		if (expr.GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF) {
			tables.insert(expr.Cast<BoundColumnRefExpression>().Binding().table_index);
		}
		ExpressionIterator::EnumerateChildren(expr, collect);
	};
	LogicalOperatorVisitor::EnumerateExpressions(op, [&](unique_ptr<Expression> *expr) { collect(**expr); });
}

//! Whether a column `side` answers binds to a table index in `read`.
bool SideRead(LogicalOperator &side, const unordered_set<TableIndex> &read) {
	for (auto &binding : side.GetColumnBindings()) {
		if (read.count(binding.table_index)) {
			return true;
		}
	}
	return false;
}

//! Whether `op` answers a column bound to `binding`.
bool Binds(LogicalOperator &op, const ColumnBinding &binding) {
	for (auto &answered : op.GetColumnBindings()) {
		if (answered == binding) {
			return true;
		}
	}
	return false;
}

//! Whether the column `op` answers as `binding` is a table column: a scan's column, reached through a projection's
//! bare column reference, a join or a filter, which hand on their children's columns unchanged. Any other column (a
//! computed projection expression, an aggregate's group or call, a window, a CTE read, a set operation, an operator
//! not named here) is not one.
bool IsTableColumn(LogicalOperator &op, const ColumnBinding &binding) {
	switch (op.type) {
	case LogicalOperatorType::LOGICAL_GET:
		return op.Cast<LogicalGet>().table_index == binding.table_index;
	case LogicalOperatorType::LOGICAL_PROJECTION: {
		auto &projection = op.Cast<LogicalProjection>();
		if (projection.table_index != binding.table_index || binding.column_index >= projection.expressions.size() ||
		    op.children.size() != 1) {
			return false;
		}
		auto &expr = *projection.expressions[binding.column_index];
		return expr.GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF &&
		       IsTableColumn(*op.children[0], expr.Cast<BoundColumnRefExpression>().Binding());
	}
	case LogicalOperatorType::LOGICAL_FILTER:
	case LogicalOperatorType::LOGICAL_JOIN:
	case LogicalOperatorType::LOGICAL_COMPARISON_JOIN:
	case LogicalOperatorType::LOGICAL_DELIM_JOIN:
	case LogicalOperatorType::LOGICAL_ANY_JOIN:
	case LogicalOperatorType::LOGICAL_ASOF_JOIN:
	case LogicalOperatorType::LOGICAL_CROSS_PRODUCT:
		for (auto &child : op.children) {
			if (Binds(*child, binding)) {
				return IsTableColumn(*child, binding);
			}
		}
		return false;
	default:
		return false;
	}
}

//! Whether an expression of `op` itself reads a column that is not a table column (IsTableColumn) of a child other
//! than `side`, or one no child answers. A column of `side` itself is left to the side's own walk (SubtreeHolds).
bool ReadsKeptColumnNotFromTable(LogicalOperator &op, idx_t side) {
	auto &dropped = *op.children[side];
	bool found = false;
	std::function<void(const Expression &)> walk = [&](const Expression &expr) {
		if (found) {
			return;
		}
		if (expr.GetExpressionClass() != ExpressionClass::BOUND_COLUMN_REF) {
			ExpressionIterator::EnumerateChildren(expr, walk);
			return;
		}
		auto &binding = expr.Cast<BoundColumnRefExpression>().Binding();
		if (Binds(dropped, binding)) {
			return;
		}
		bool table_column = false;
		for (idx_t i = 0; i < op.children.size(); i++) {
			if (i != side && Binds(*op.children[i], binding)) {
				table_column = IsTableColumn(*op.children[i], binding);
				break;
			}
		}
		found = !table_column;
	};
	LogicalOperatorVisitor::EnumerateExpressions(op, [&](unique_ptr<Expression> *expr) { walk(**expr); });
	return found;
}

//! The children of `op` that DuckDB 2.0.1's JoinElimination may drop with it on the node, keeping the other side, so
//! that nothing there runs: a LEFT or SINGLE join's right child and a RIGHT join's left child (join_elimination.cpp),
//! both children of a FULL join, which outer join simplification may make either, and of a join of a type not named
//! here. JoinElimination removes comparison joins only, but a dependent, delim or any join may become one, so every
//! join counts. An operator of several children that is no join, set operation or CTE counts all of them.
std::vector<idx_t> EliminableSides(LogicalOperator &op) {
	std::vector<idx_t> all;
	for (idx_t i = 0; i < op.children.size(); i++) {
		all.push_back(i);
	}
	switch (op.type) {
	case LogicalOperatorType::LOGICAL_JOIN:
	case LogicalOperatorType::LOGICAL_COMPARISON_JOIN:
	case LogicalOperatorType::LOGICAL_DELIM_JOIN:
	case LogicalOperatorType::LOGICAL_ANY_JOIN:
	case LogicalOperatorType::LOGICAL_ASOF_JOIN:
	case LogicalOperatorType::LOGICAL_DEPENDENT_JOIN:
		switch (op.Cast<LogicalJoin>().join_type) {
		case JoinType::INNER:
		case JoinType::SEMI:
		case JoinType::ANTI:
		case JoinType::MARK:
		case JoinType::RIGHT_SEMI:
		case JoinType::RIGHT_ANTI:
			return {};
		case JoinType::LEFT:
		case JoinType::SINGLE:
			return {1};
		case JoinType::RIGHT:
			return {0};
		default:
			return all;
		}
	case LogicalOperatorType::LOGICAL_CROSS_PRODUCT:
	case LogicalOperatorType::LOGICAL_UNION:
	case LogicalOperatorType::LOGICAL_EXCEPT:
	case LogicalOperatorType::LOGICAL_INTERSECT:
	case LogicalOperatorType::LOGICAL_MATERIALIZED_CTE:
	case LogicalOperatorType::LOGICAL_RECURSIVE_CTE:
		return {};
	default:
		return op.children.size() > 1 ? all : std::vector<idx_t>();
	}
}

void CollectCtes(LogicalOperator &op, unordered_map<TableIndex, LogicalOperator *> &ctes) {
	if (op.type == LogicalOperatorType::LOGICAL_MATERIALIZED_CTE ||
	    op.type == LogicalOperatorType::LOGICAL_RECURSIVE_CTE) {
		ctes[op.Cast<LogicalCTE>().table_index] = &op;
	}
	for (auto &child : op.children) {
		CollectCtes(*child, ctes);
	}
}

//! Whether a side of a join under `op` (`op` included) that JoinElimination may remove on the node (EliminableSides)
//! holds, in it or in a CTE read there (SubtreeHolds), an expression `test` answers true for. With `unread_only`,
//! only a side none of whose columns an operator over its join reads: `above` holds the table indexes the expressions
//! of every operator over `op` read (ReadTables), as JoinElimination's ref_table_ids, which leaves out the join's own
//! conditions and counts those of a join over it. Such a side's join counts with it (OperatorHolds): JoinElimination
//! replaces the join by its kept side, so the join's own expressions go too, and its conditions need not be column
//! equalities when a DISTINCT over the join covers the kept side. So does a column of the kept side those expressions
//! read that is not a table column (ReadsKeptColumnNotFromTable), whatever `test` says of what computes it: once the
//! join is gone, UNUSED_COLUMNS prunes it, so one node, or stages whose own JoinElimination drops the join, never
//! compute it. Without `unread_only` the join's expressions are not looked at, as every side counts there whether
//! read or not.
bool EliminableSideHolds(LogicalOperator &op, const unordered_map<TableIndex, LogicalOperator *> &ctes,
                         const unordered_set<TableIndex> &above, bool unread_only, const ExpressionTest &test) {
	for (auto side : EliminableSides(op)) {
		auto &child = *op.children[side];
		if (unread_only && SideRead(child, above)) {
			continue;
		}
		if (unread_only && (OperatorHolds(op, test) || ReadsKeptColumnNotFromTable(op, side))) {
			return true;
		}
		unordered_set<TableIndex> read;
		if (SubtreeHolds(child, ctes, read, test)) {
			return true;
		}
	}
	if (op.children.empty()) {
		return false;
	}
	auto below = above;
	if (unread_only) {
		ReadTables(op, below);
	}
	for (auto &child : op.children) {
		if (EliminableSideHolds(*child, ctes, below, unread_only, test)) {
			return true;
		}
	}
	return false;
}

bool EliminableSideHolds(LogicalOperator &plan, bool unread_only, const ExpressionTest &test) {
	unordered_map<TableIndex, LogicalOperator *> ctes;
	CollectCtes(plan, ctes);
	return EliminableSideHolds(plan, ctes, {}, unread_only, test);
}

//! Whether `plan` holds a VOLATILE call (in a plan FunctionFacts admits, only DuckDB's scalar-subquery guard) on a
//! side of a join JoinElimination may remove on the node (EliminableSides), in it or in a CTE read there. The facts
//! do not run JoinElimination, so the stages would run that side, and raise the guard's error, where the node alone
//! would not.
bool VolatileOnEliminableSide(LogicalOperator &plan) {
	return EliminableSideHolds(plan, false, IsVolatileCall);
}

//! Whether `plan` holds an expression that may raise (MayRaise) on a side of a join JoinElimination may remove on the
//! node (EliminableSides) that nothing over the join reads, in it, in a CTE read there or in the join's own
//! expressions, its conditions: the node may then remove the side with the join and answer, where the stages, which
//! the facts plan without JoinElimination, run them and fail. A column of the kept side the conditions read that is
//! not a table column refuses too, whatever computes it. A VOLATILE call in the conditions is refused here, as MayRaise
//! counts it and VolatileOnEliminableSide looks at the sides only. The rest of JoinElimination's condition (the side
//! unique on the join's keys, no filter pushed into its scan or onto the join) is not looked at: it only narrows when
//! the node removes a side, so leaving it out refuses more, never less.
bool RaisingOnUnreadEliminableSide(LogicalOperator &plan) {
	return EliminableSideHolds(plan, true, MayRaise);
}

//! Whether `context` reads `setting` at its default: the session's value, then GLOBAL, then the default.
bool ReadsDefault(ClientContext &context, const StageSetting &setting) {
	Value value;
	if (!context.TryGetCurrentSetting(Identifier(setting.name), value)) {
		// Declared by nothing loaded: nothing reads it.
		return true;
	}
	return !value.IsNull() && StringUtil::CIEquals(value.ToString(), setting.value);
}

//! The setting under which `context`'s session parses with another grammar than DuckDB's own, "" for none.
const char *ParserRefusal(ClientContext &context) {
	auto &config = ClientConfig::GetConfig(context);
	if (config.current_dialect) {
		return "current_dialect";
	}
	if (!config.active_grammar_extensions.empty()) {
		return "active_grammar_extensions";
	}
	return "";
}

} // namespace

std::string SessionSettingRefusal(ClientContext &context) {
	for (auto &setting : StageSettings()) {
		if (std::string(setting.name) != kCollationSetting && !ReadsDefault(context, setting)) {
			return "session_setting";
		}
	}
	return *ParserRefusal(context) ? "session_setting" : "";
}

SettingsPin::SettingsPin(ClientContext &context) : context_(context) {
	auto &config = DBConfig::GetConfig(context);
	auto &local = ClientConfig::GetConfig(context).user_settings;
	try {
		if (auto grammar = ParserRefusal(context); *grammar) {
			throw StageSettingError(grammar, "the session parses with it");
		}
		for (auto &setting : StageSettings()) {
			Identifier name(setting.name);
			ExtensionOption declared;
			auto is_declared = config.user_settings.TryGetExtensionOption(name, declared);
			if (setting.extension && !is_declared) {
				continue;
			}
			if (is_declared != setting.extension) {
				throw StageSettingError(setting.name, "an extension declares it");
			}
			if (is_declared && declared.info) {
				// SET would run the hook (ClockPin::Set); json declares none in DuckDB 2.0.1.
				throw StageSettingError(setting.name, "the setting carries an OnSet hook");
			}
			optional_ptr<const ConfigurationOption> option;
			auto index = config.TryGetSettingIndex(name, option);
			if (!index.IsValid()) {
				throw StageSettingError(setting.name, "no such setting");
			}
			if (setting.parsed) {
				if (!ReadsDefault(context, setting)) {
					throw StageSettingError(setting.name, "the parser already read another value");
				}
				continue;
			}
			Saved saved {index.GetIndex(), local.IsSet(index.GetIndex()), Value()};
			if (saved.was_set) {
				local.TryGetSetting(config.user_settings, saved.index, saved.value);
			}
			saved_.push_back(saved);
			auto pinned = setting.boolean ? Value::BOOLEAN(std::string(setting.value) == "true") : Value(setting.value);
			// A value the session already reads is left as it is, ClockPin::Set's rule: setting it would change
			// nothing a statement reads, and the policy binders refuse every setting a session holds
			// (PolicySettingsOverridden), so a principal with row or column policies could never read in a stage
			// task. It is saved all the same, so that a SET the statement itself runs is undone when the pin ends.
			Value current;
			if (context.TryGetCurrentSetting(name, current) && !current.IsNull() &&
			    current.ToString() == pinned.ToString()) {
				continue;
			}
			local.SetUserSetting(saved.index, pinned);
		}
	} catch (...) {
		Restore();
		throw;
	}
}

SettingsPin::~SettingsPin() {
	Restore();
}

void SettingsPin::Release() {
	released_ = true;
	saved_.clear();
}

void SettingsPin::Restore() {
	if (released_) {
		return;
	}
	auto &local = ClientConfig::GetConfig(context_).user_settings;
	for (auto saved = saved_.rbegin(); saved != saved_.rend(); ++saved) {
		if (saved->was_set) {
			local.SetUserSetting(saved->index, saved->value);
		} else {
			local.ClearSetting(saved->index);
		}
	}
	saved_.clear();
}

FactsPlan PlanForFacts(ClientContext &context, const std::string &sql) {
	FactsPlan facts;
	facts.clock = ClockOf(context);
	Parser parser(context);
	parser.ParseQuery(sql);
	if (parser.statements.size() != 1 || parser.statements[0]->type != StatementType::SELECT_STATEMENT) {
		facts.refusal = "not_a_lone_select";
		return facts;
	}
	auto &statement = *parser.statements[0];
	if (!statement.named_param_map.empty()) {
		facts.refusal = "parameters";
		return facts;
	}
	// Before the bind: a stage task's statement reads each of these at its default (SettingsPin), so a plan bound
	// under another value is one the tasks would not answer.
	facts.refusal = SessionSettingRefusal(context);
	if (!facts.refusal.empty()) {
		return facts;
	}
	facts.binder = Binder::CreateBinder(context);
	auto bound = facts.binder->Bind(statement);
	facts.names = bound.names;
	facts.types = bound.types;
	FunctionFacts functions(context);
	functions.Walk(*bound.plan);
	facts.refusal = functions.Refusal();
	// The clock reads fold from facts.clock, under which the writer binds again (ClockPin); the reads it does not
	// fix are refused by name.
	if (facts.refusal.empty()) {
		facts.refusal = SessionReadRefusal(context, sql);
	}
	if (facts.refusal.empty()) {
		functions.Evaluate();
		facts.refusal = functions.Refusal();
	}
	if (!facts.refusal.empty()) {
		return facts;
	}
	auto plan = std::move(bound.plan);
	// As Planner::CreatePlan does after its post-bind extensions, which this bind never ran.
	RecursiveDependentJoinPlanner::Plan(*facts.binder, plan);
	plan = FlattenDependentJoins::DecorrelateIndependent(*facts.binder, std::move(plan));
	// The node runs JoinElimination between optimizers OptimizeForFacts runs (OUTER_JOIN_SIMPLIFICATION and JOIN_ORDER
	// before it, BUILD_SIDE_PROBE_SIDE after), so a join it may remove is looked for both before and after them.
	if (VolatileOnEliminableSide(*plan)) {
		facts.refusal = "volatile_function";
		return facts;
	}
	facts.grouped_exact_average = HoldsGroupedExactAverage(*plan);
	// A side the node may remove because nothing reads it is looked for where the node runs JoinElimination, before
	// UNUSED_COLUMNS drops what reads it, and after the facts optimizers.
	bool raising_side = false;
	plan = OptimizeForFacts(*facts.binder, context, std::move(plan),
	                        [&](LogicalOperator &at) { raising_side = RaisingOnUnreadEliminableSide(at); });
	if (VolatileOnEliminableSide(*plan)) {
		facts.refusal = "volatile_function";
		return facts;
	}
	if (raising_side || RaisingOnUnreadEliminableSide(*plan)) {
		facts.refusal = "eliminable_join";
		return facts;
	}
	facts.time_values = std::move(functions.values);
	facts.plan = std::move(plan);
	facts.plan->ResolveOperatorTypes();
	return facts;
}

} // namespace qod
