#include "plan_facts.hpp"

#include "crypto.hpp"
#include "json_writer.hpp"
#include "duckdb/catalog/catalog_entry/table_catalog_entry.hpp"
#include "duckdb/common/enum_util.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/type_visitor.hpp"
#include "duckdb/function/lambda_functions.hpp"
#include "duckdb/planner/expression/bound_aggregate_expression.hpp"
#include "duckdb/planner/expression/bound_between_expression.hpp"
#include "duckdb/planner/expression/bound_case_expression.hpp"
#include "duckdb/planner/expression/bound_cast_expression.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/expression/bound_comparison_expression.hpp"
#include "duckdb/planner/expression/bound_conjunction_expression.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckdb/planner/expression/bound_operator_expression.hpp"
#include "duckdb/planner/expression/bound_window_expression.hpp"
#include "duckdb/planner/expression_iterator.hpp"
#include "duckdb/planner/filter/expression_filter.hpp"
#include "duckdb/planner/logical_operator_visitor.hpp"
#include "duckdb/planner/operator/logical_aggregate.hpp"
#include "duckdb/planner/operator/logical_any_join.hpp"
#include "duckdb/planner/operator/logical_comparison_join.hpp"
#include "duckdb/planner/operator/logical_cteref.hpp"
#include "duckdb/planner/operator/logical_distinct.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/planner/operator/logical_limit.hpp"
#include "duckdb/planner/operator/logical_materialized_cte.hpp"
#include "duckdb/planner/operator/logical_order.hpp"
#include "duckdb/planner/operator/logical_set_operation.hpp"
#include "duckdb/planner/operator/logical_top_n.hpp"
#include "duckdb/planner/operator/logical_window.hpp"

#include <functional>
#include <limits>
#include <map>
#include <optional>
#include <set>
#include <utility>

namespace qod {

using namespace duckdb;

std::string PlanFactsOperatorName(LogicalOperatorType type, std::string &refusal) {
	switch (type) {
	case LogicalOperatorType::LOGICAL_GET:
		return "get";
	case LogicalOperatorType::LOGICAL_FILTER:
		return "filter";
	case LogicalOperatorType::LOGICAL_PROJECTION:
		return "projection";
	case LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY:
		return "aggregate";
	case LogicalOperatorType::LOGICAL_COMPARISON_JOIN:
		return "comparison_join";
	case LogicalOperatorType::LOGICAL_DELIM_JOIN:
		return "delim_join";
	case LogicalOperatorType::LOGICAL_DELIM_GET:
		return "delim_get";
	case LogicalOperatorType::LOGICAL_ANY_JOIN:
		return "any_join";
	case LogicalOperatorType::LOGICAL_CROSS_PRODUCT:
		return "cross_product";
	case LogicalOperatorType::LOGICAL_WINDOW:
		return "window";
	case LogicalOperatorType::LOGICAL_ORDER_BY:
		return "order";
	case LogicalOperatorType::LOGICAL_TOP_N:
		return "top_n";
	case LogicalOperatorType::LOGICAL_LIMIT:
		return "limit";
	case LogicalOperatorType::LOGICAL_DISTINCT:
		return "distinct";
	case LogicalOperatorType::LOGICAL_UNION:
	case LogicalOperatorType::LOGICAL_EXCEPT:
	case LogicalOperatorType::LOGICAL_INTERSECT:
		return "set_operation";
	case LogicalOperatorType::LOGICAL_MATERIALIZED_CTE:
		return "materialized_cte";
	case LogicalOperatorType::LOGICAL_CTE_REF:
		return "cte_ref";
	case LogicalOperatorType::LOGICAL_EMPTY_RESULT:
		return "empty_result";
	case LogicalOperatorType::LOGICAL_DUMMY_SCAN:
		return "dummy_scan";
	case LogicalOperatorType::LOGICAL_SAMPLE:
		refusal = "sampling";
		return "";
	case LogicalOperatorType::LOGICAL_RECURSIVE_CTE:
		refusal = "recursive_cte";
		return "";
	case LogicalOperatorType::LOGICAL_POSITIONAL_JOIN:
		refusal = "positional_join";
		return "";
	case LogicalOperatorType::LOGICAL_ASOF_JOIN:
		refusal = "asof_join";
		return "";
	case LogicalOperatorType::LOGICAL_SECURE_VIEW:
		refusal = "secure_view";
		return "";
	default:
		refusal = "unknown_operator";
		return "";
	}
}

namespace {

std::string JoinTypeName(JoinType type) {
	switch (type) {
	case JoinType::INNER:
		return "inner";
	case JoinType::LEFT:
		return "left";
	case JoinType::RIGHT:
		return "right";
	case JoinType::OUTER:
		return "full";
	case JoinType::SEMI:
		return "semi";
	case JoinType::ANTI:
		return "anti";
	case JoinType::MARK:
		return "mark";
	case JoinType::SINGLE:
		return "single";
	case JoinType::RIGHT_SEMI:
		return "right_semi";
	case JoinType::RIGHT_ANTI:
		return "right_anti";
	default:
		return "other";
	}
}

std::string ComparisonName(ExpressionType type) {
	switch (type) {
	case ExpressionType::COMPARE_EQUAL:
		return "=";
	case ExpressionType::COMPARE_NOTEQUAL:
		return "<>";
	case ExpressionType::COMPARE_LESSTHAN:
		return "<";
	case ExpressionType::COMPARE_LESSTHANOREQUALTO:
		return "<=";
	case ExpressionType::COMPARE_GREATERTHAN:
		return ">";
	case ExpressionType::COMPARE_GREATERTHANOREQUALTO:
		return ">=";
	case ExpressionType::COMPARE_DISTINCT_FROM:
		return "distinct";
	case ExpressionType::COMPARE_NOT_DISTINCT_FROM:
		return "not_distinct";
	default:
		return "other";
	}
}

int64_t Clamp(idx_t value) {
	return value > static_cast<idx_t>(std::numeric_limits<int64_t>::max()) ? std::numeric_limits<int64_t>::max()
	                                                                        : static_cast<int64_t>(value);
}

bool IsValue(const Expression &expr) {
	return expr.GetExpressionClass() == ExpressionClass::BOUND_CONSTANT &&
	       !expr.Cast<BoundConstantExpression>().GetValue().IsNull();
}

//! Whether `expr`, the column side of a scan's table filter, is the filtered column itself. A struct field
//! (a struct_extract over it), a cast or any other expression of it is not, and its filter is left out.
bool IsBareColumn(const Expression &expr) {
	return expr.GetExpressionClass() == ExpressionClass::BOUND_REF;
}

//! How a conjunct names the column it compares: a scan's table filter by the column's name ("column"), a filter
//! operator by the id of its child's column ("col"). None when the expression is not that bare column.
using ColumnSide = std::function<std::optional<std::pair<std::string, JsonValue>>(const Expression &)>;

JsonValue Comparison(const std::pair<std::string, JsonValue> &column, const std::string &op, const Value &value) {
	return JsonObject({{column.first, column.second},
	                   {"op", JsonString(op)},
	                   {"type", JsonString(value.type().ToString())},
	                   {"value", JsonString(value.ToString())}});
}

//! The column-against-constant conjuncts of `expr`, each naming its column as `column_of` does; anything else is
//! left out: a scan's filter only narrows what the manager reads, and a filter operator's term only narrows a key
//! range's dimension read, so a conjunct left out never loses a row.
void ConjunctFacts(const Expression &expr, const ColumnSide &column_of, std::vector<JsonValue> &out) {
	if (ExpressionFilter::IsRootOptionalExpression(expr)) {
		return;
	}
	auto type = expr.GetExpressionType();
	auto expression_class = expr.GetExpressionClass();
	if (type == ExpressionType::CONJUNCTION_AND && expression_class == ExpressionClass::BOUND_CONJUNCTION) {
		for (auto &child : expr.Cast<BoundConjunctionExpression>().GetChildren()) {
			ConjunctFacts(*child, column_of, out);
		}
		return;
	}
	// In DuckDB 2.0.1 the filter combiner already lowers BETWEEN to two comparisons, a dense IN to a range and pushes
	// any other IN as an optional filter; the branches below stay for filters that reach a scan otherwise.
	if (type == ExpressionType::COMPARE_BETWEEN && expression_class == ExpressionClass::BOUND_FUNCTION) {
		auto &between = expr.Cast<BoundFunctionExpression>();
		auto &lower = BoundBetweenExpression::LowerBound(between);
		auto &upper = BoundBetweenExpression::UpperBound(between);
		auto column = column_of(BoundBetweenExpression::Input(between));
		if (column && IsValue(lower) && IsValue(upper)) {
			out.push_back(Comparison(*column, BoundBetweenExpression::LowerInclusive(between) ? ">=" : ">",
			                         lower.Cast<BoundConstantExpression>().GetValue()));
			out.push_back(Comparison(*column, BoundBetweenExpression::UpperInclusive(between) ? "<=" : "<",
			                         upper.Cast<BoundConstantExpression>().GetValue()));
		}
		return;
	}
	if (expression_class == ExpressionClass::BOUND_FUNCTION && BoundComparisonExpression::IsComparison(expr)) {
		auto &compared = expr.Cast<BoundFunctionExpression>();
		ExpressionType comparison;
		auto constant = ExpressionFilter::TryGetColumnConstantComparison(compared, comparison);
		if (!constant) {
			return;
		}
		auto &left = BoundComparisonExpression::Left(compared);
		auto &column_side = constant.get() == &left ? BoundComparisonExpression::Right(compared) : left;
		auto op = ComparisonName(comparison);
		auto column = column_of(column_side);
		if (column && !constant->GetValue().IsNull() &&
		    (op == "=" || op == "<" || op == "<=" || op == ">" || op == ">=")) {
			out.push_back(Comparison(*column, op, constant->GetValue()));
		}
		return;
	}
	if (type == ExpressionType::COMPARE_IN && expression_class == ExpressionClass::BOUND_OPERATOR) {
		auto &children = expr.Cast<BoundOperatorExpression>().GetChildren();
		if (children.size() < 2) {
			return;
		}
		auto column = column_of(*children[0]);
		if (!column) {
			return;
		}
		std::vector<JsonValue> values;
		std::string value_type;
		for (idx_t i = 1; i < children.size(); i++) {
			if (!IsValue(*children[i])) {
				return;
			}
			auto &value = children[i]->Cast<BoundConstantExpression>().GetValue();
			values.push_back(JsonString(value.ToString()));
			value_type = value.type().ToString();
		}
		out.push_back(JsonObject({{column->first, column->second},
		                          {"op", JsonString("in")},
		                          {"type", JsonString(value_type)},
		                          {"values", JsonArray(std::move(values))}}));
	}
}

struct Lineage {
	int64_t op = -1;
	std::string column;
};

class FactsWalker {
public:
	FactsWalker(ClientContext &context, const std::vector<ColumnPolicy> &policies,
	            const std::vector<RowPolicy> &row_policies)
	    : context_(context), policies_(policies), row_policies_(row_policies) {
		Value collation;
		if (context.TryGetCurrentSetting(Identifier("default_collation"), collation) && !collation.IsNull()) {
			default_collation_ = collation.ToString();
		}
	}

	std::string refusal;
	std::vector<std::map<std::string, JsonValue>> operators;
	std::vector<std::map<std::string, JsonValue>> columns;
	//! The operator each id names, in id order.
	std::vector<LogicalOperator *> visited;

	//! The id of each column binding described.
	const std::map<std::pair<idx_t, idx_t>, int64_t> &ColumnIds() const {
		return ids_;
	}

	//! Describes `op` after its children; answers its id. Its own type is judged before its children, so that an
	//! outer refusal (a recursive CTE) is not hidden by what it holds (its recursive reference); its members after.
	int64_t Visit(LogicalOperator &op) {
		std::string why;
		auto type = PlanFactsOperatorName(op.type, why);
		Refuse(why);
		JudgeCollations(op);
		int64_t cte = -1;
		if (op.type == LogicalOperatorType::LOGICAL_MATERIALIZED_CTE) {
			cte = RegisterCte(op.Cast<LogicalMaterializedCTE>().table_index.index);
		}
		int64_t delim = -1;
		idx_t delim_side = 0;
		if (op.type == LogicalOperatorType::LOGICAL_DELIM_JOIN) {
			delim = next_delim_++;
			delim_side = op.Cast<LogicalComparisonJoin>().delim_flipped ? 0 : 1;
		}
		std::vector<JsonValue> children;
		for (idx_t i = 0; i < op.children.size(); i++) {
			auto pushed = delim >= 0 && i == delim_side;
			if (pushed) {
				delims_.push_back(delim);
			}
			children.push_back(JsonInt(Visit(*op.children[i])));
			if (pushed) {
				delims_.pop_back();
			}
		}
		auto id = static_cast<int64_t>(operators.size());
		std::map<std::string, JsonValue> out;
		out["id"] = JsonInt(id);
		out["type"] = JsonString(type.empty() ? EnumUtil::ToString(op.type) : type);
		out["children"] = JsonArray(std::move(children));
		out["estimate"] = JsonInt(Clamp(op.EstimateCardinality(context_)));
		auto bindings = op.GetColumnBindings();
		std::vector<JsonValue> output;
		for (idx_t i = 0; i < bindings.size(); i++) {
			LogicalType column_type = i < op.types.size() ? op.types[i] : LogicalType(LogicalTypeId::SQLNULL);
			output.push_back(JsonInt(IdOf(bindings[i], column_type)));
		}
		out["output"] = JsonArray(std::move(output));
		if (!type.empty()) {
			Members(op, id, cte, delim, out);
		}
		operators.push_back(std::move(out));
		visited.push_back(&op);
		return id;
	}

	//! Each get's keys: its columns read, through their lineage, by an equality key.
	void FillGetKeys() {
		for (auto get : gets_) {
			std::vector<JsonValue> keys;
			for (auto &name : key_columns_[get]) {
				keys.push_back(JsonString(name));
			}
			operators[static_cast<size_t>(get)]["keys"] = JsonArray(std::move(keys));
		}
	}

	//! The next cte id, given to the CTE of table index `index`: a materialized CTE's, or a share's.
	int64_t RegisterCte(idx_t index) {
		auto cte = next_cte_++;
		cte_of_[index] = cte;
		return cte;
	}

	//! The id `op` was described under, or -1.
	int64_t IdOfOperator(const LogicalOperator *op) const {
		for (size_t i = 0; i < visited.size(); i++) {
			if (visited[i] == op) {
				return static_cast<int64_t>(i);
			}
		}
		return -1;
	}

	//! The id the walker gave `binding`, or -1; never makes one.
	int64_t ColumnIdOf(const ColumnBinding &binding) const {
		auto found = ids_.find(std::make_pair(binding.table_index.index, binding.column_index.GetIndex()));
		return found == ids_.end() ? -1 : found->second;
	}

	//! `from[k]` is described as the column `ids[k]`: a compensation's top answers its consumer's columns.
	void Alias(const std::vector<ColumnBinding> &from, const std::vector<int64_t> &ids) {
		for (size_t k = 0; k < from.size() && k < ids.size(); k++) {
			aliases_[std::make_pair(from[k].table_index.index, from[k].column_index.GetIndex())] = ids[k];
		}
	}

private:
	void Refuse(const std::string &why) {
		if (refusal.empty() && !why.empty()) {
			refusal = why;
		}
	}

	//! A string compared under a collation (its type's, or the session's default_collation) is refused wherever the
	//! plan reads one (`collated_column`). Walked: an operator's output types; every expression of an operator, each
	//! child at any depth and the body of every lambda a bound function holds (ExpressionIterator treats a lambda as a
	//! leaf, so the body is read from the function's bind info, nested lambdas included); the columns a get reads; and
	//! every filter a get pushed into its scan, single-column and multi-column (the optimizer decides whether a
	//! comparison stays in a LogicalFilter or moves there, and the outcome must not depend on it). A lambda whose bind
	//! info is not DuckDB's own lambda data, and a filter slot that holds no expression filter, are refused. The
	//! predicate an optional pushed filter wraps (its function's bind data) is not read: such a filter only prunes, and
	//! DuckDB 2.0.1 pushes one beside the predicate it copies, which stays in the plan and is walked. DuckDB applies a
	//! collation to a DISTINCT, a DISTINCT ON and a set operation's DISTINCT only when it plans them physically, and
	//! the facts' type names no collation, so a split plan would hash and compare such a column as plain VARCHAR, and
	//! an exchange would carry it without it.
	void JudgeCollations(LogicalOperator &op) {
		for (auto &type : op.types) {
			JudgeCollation(type);
		}
		if (op.type == LogicalOperatorType::LOGICAL_GET) {
			auto &get = op.Cast<LogicalGet>();
			for (auto &column : get.GetColumnIds()) {
				JudgeCollation(get.GetColumnType(column));
			}
		}
		std::function<void(Expression &)> judge = [&](Expression &expr) {
			JudgeCollation(expr.GetReturnType());
			if (expr.GetExpressionClass() == ExpressionClass::BOUND_FUNCTION) {
				auto &call = expr.Cast<BoundFunctionExpression>();
				if (call.Function().HasBindLambdaCallback() && call.BindInfo()) {
					auto *data = dynamic_cast<LambdaFunctionData *>(call.BindInfo().get());
					if (!data) {
						Refuse("collated_column");
					} else if (data->GetLambdaExpression()) {
						judge(const_cast<Expression &>(*data->GetLambdaExpression()));
					}
				}
			}
			ExpressionIterator::EnumerateChildren(expr, judge);
		};
		LogicalOperatorVisitor::EnumerateExpressions(op, [&](unique_ptr<Expression> *child) { judge(**child); });
		if (op.type == LogicalOperatorType::LOGICAL_GET) {
			auto &get = op.Cast<LogicalGet>();
			auto judge_filter = [&](TableFilter &filter) {
				if (filter.filter_type != TableFilterType::EXPRESSION_FILTER) {
					Refuse("collated_column");
					return;
				}
				judge(*ExpressionFilter::GetExpressionFilter(filter, "plan facts").expr);
			};
			for (auto &entry : get.table_filters) {
				judge_filter(entry.Filter());
			}
			for (auto &filter : get.table_filters.GetMultiColumnFilters()) {
				judge_filter(*filter);
			}
		}
	}

	//! A string nested in a struct, a list, a map or an array is compared under its collation too.
	void JudgeCollation(const LogicalType &type) {
		auto collated = TypeVisitor::Contains(type, [&](const LogicalType &child) {
			return child.id() == LogicalTypeId::VARCHAR &&
			       (!default_collation_.empty() || !StringType::GetCollation(child).empty());
		});
		if (collated) {
			Refuse("collated_column");
		}
	}

	int64_t IdOf(const ColumnBinding &binding, const LogicalType &type) {
		auto key = std::make_pair(binding.table_index.index, binding.column_index.GetIndex());
		auto found = ids_.find(key);
		if (found != ids_.end()) {
			return found->second;
		}
		auto alias = aliases_.find(key);
		if (alias != aliases_.end()) {
			ids_[key] = alias->second;
			return alias->second;
		}
		auto id = static_cast<int64_t>(columns.size());
		ids_[key] = id;
		columns.push_back({{"id", JsonInt(id)}, {"type", JsonString(type.ToString())}});
		return id;
	}

	int64_t IdOfRef(const Expression &expr) {
		return IdOf(expr.Cast<BoundColumnRefExpression>().Binding(), expr.GetReturnType());
	}

	void SetLineage(int64_t column, const Lineage &lineage) {
		lineage_[column] = lineage;
		columns[static_cast<size_t>(column)]["source"] =
		    JsonObject({{"op", JsonInt(lineage.op)}, {"column", JsonString(lineage.column)}});
	}

	//! `binding` is exactly `expr` when it is a bare column reference: "from" and the lineage carry over.
	//! An aliased binding is its consumer's own column: its "from" and lineage stay as plan A describes them, and the
	//! share's `from` carries what the compensation copies.
	void PassThrough(const ColumnBinding &binding, const Expression &expr) {
		if (expr.GetExpressionClass() != ExpressionClass::BOUND_COLUMN_REF ||
		    aliases_.count(std::make_pair(binding.table_index.index, binding.column_index.GetIndex()))) {
			return;
		}
		auto out = IdOf(binding, expr.GetReturnType());
		auto in = IdOfRef(expr);
		if (out == in) {
			return;
		}
		columns[static_cast<size_t>(out)]["from"] = JsonInt(in);
		auto found = lineage_.find(in);
		if (found != lineage_.end()) {
			SetLineage(out, found->second);
		}
	}

	//! The two columns `expr` takes the first non-NULL of, the first one first, when it is exactly that: COALESCE(a,
	//! b), CASE WHEN a IS NOT NULL THEN a ELSE b END or CASE WHEN a IS NULL THEN b ELSE a END, over two distinct bare
	//! column references of the expression's own type. Anything else answers nothing.
	static std::optional<std::pair<const Expression *, const Expression *>> FirstNonNull(const Expression &expr) {
		auto bare = [&](const Expression &e) {
			return e.GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF &&
			       e.GetReturnType() == expr.GetReturnType();
		};
		auto same = [](const Expression &a, const Expression &b) {
			return a.GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF &&
			       b.GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF &&
			       a.Cast<BoundColumnRefExpression>().Binding() == b.Cast<BoundColumnRefExpression>().Binding();
		};
		std::optional<std::pair<const Expression *, const Expression *>> found;
		if (expr.GetExpressionType() == ExpressionType::OPERATOR_COALESCE) {
			auto &children = expr.Cast<BoundOperatorExpression>().GetChildren();
			if (children.size() == 2 && bare(*children[0]) && bare(*children[1])) {
				found = std::make_pair(children[0].get(), children[1].get());
			}
		} else if (expr.GetExpressionClass() == ExpressionClass::BOUND_CASE) {
			auto &cased = expr.Cast<BoundCaseExpression>();
			if (cased.CaseChecks().size() == 1) {
				auto &when = *cased.CaseChecks()[0].when_expr;
				auto &then = *cased.CaseChecks()[0].then_expr;
				auto &otherwise = cased.Else();
				auto test = when.GetExpressionType();
				if ((test == ExpressionType::OPERATOR_IS_NOT_NULL || test == ExpressionType::OPERATOR_IS_NULL) &&
				    bare(then) && bare(otherwise)) {
					auto &tested = when.Cast<BoundOperatorExpression>().GetChildren();
					if (tested.size() == 1 && test == ExpressionType::OPERATOR_IS_NOT_NULL && same(*tested[0], then)) {
						found = std::make_pair(&then, &otherwise);
					} else if (tested.size() == 1 && test == ExpressionType::OPERATOR_IS_NULL &&
					           same(*tested[0], otherwise)) {
						// CASE WHEN a IS NULL THEN b ELSE a END: a unless a is NULL, so a first.
						found = std::make_pair(&otherwise, &then);
					}
				}
			}
		}
		if (found && same(*found->first, *found->second)) {
			return std::nullopt;
		}
		return found;
	}

	//! A projection's column that is the first non-NULL of two columns (FirstNonNull) names them, the first one first,
	//! as "merge": a full join's two key columns merged, which the planner places as the join placed its rows. An
	//! aliased binding is its consumer's own column and is left as plan A describes it.
	void Merge(const ColumnBinding &binding, const Expression &expr) {
		if (aliases_.count(std::make_pair(binding.table_index.index, binding.column_index.GetIndex()))) {
			return;
		}
		auto pair = FirstNonNull(expr);
		if (!pair) {
			return;
		}
		auto first = IdOfRef(*pair->first);
		auto second = IdOfRef(*pair->second);
		auto out = IdOf(binding, expr.GetReturnType());
		columns[static_cast<size_t>(out)]["merge"] = JsonArray({JsonInt(first), JsonInt(second)});
	}

	JsonValue ColumnsRead(const Expression &expr) {
		std::set<int64_t> ids;
		std::function<void(const Expression &)> walk = [&](const Expression &e) {
			if (e.GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF) {
				ids.insert(IdOfRef(e));
			}
			ExpressionIterator::EnumerateChildren(e, [&](const Expression &child) { walk(child); });
		};
		walk(expr);
		std::vector<JsonValue> out;
		for (auto id : ids) {
			out.push_back(JsonInt(id));
		}
		return JsonArray(std::move(out));
	}

	//! The column a key reads, unwrapped from a cast; null when it is any other expression.
	const Expression *KeyColumn(const Expression &expr) {
		if (expr.GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF) {
			return &expr;
		}
		if (BoundCastExpression::IsCast(expr)) {
			auto &child = BoundCastExpression::Child(expr.Cast<BoundFunctionExpression>());
			if (child.GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF) {
				return &child;
			}
		}
		return nullptr;
	}

	JsonValue Key(const Expression &expr) {
		auto column = KeyColumn(expr);
		if (column == &expr) {
			return JsonObject({{"col", JsonInt(IdOfRef(expr))}});
		}
		if (column) {
			return JsonObject(
			    {{"col", JsonInt(IdOfRef(*column))},
			     {"cast", JsonString(BoundCastExpression::TargetType(expr.Cast<BoundFunctionExpression>()).ToString())}});
		}
		return JsonObject({{"expr", JsonBool(true)},
		                   {"cols", ColumnsRead(expr)},
		                   {"type", JsonString(expr.GetReturnType().ToString())}});
	}

	//! `expr` is an equality key: the table column it reads becomes its get's key.
	void NoteKey(const Expression &expr) {
		auto column = KeyColumn(expr);
		if (!column) {
			return;
		}
		auto found = lineage_.find(IdOfRef(*column));
		if (found != lineage_.end()) {
			key_columns_[found->second.op].insert(found->second.column);
		}
	}

	//! The format's spelling of a sort direction, never DuckDB's enum table (which may list an alias first).
	static std::string OrderName(OrderType type) {
		switch (type) {
		case OrderType::ASCENDING:
			return "ASCENDING";
		case OrderType::DESCENDING:
			return "DESCENDING";
		case OrderType::ORDER_DEFAULT:
			return "ORDER_DEFAULT";
		default:
			return "";
		}
	}

	//! The format's spelling of a null order.
	static std::string NullsName(OrderByNullType type) {
		switch (type) {
		case OrderByNullType::NULLS_FIRST:
			return "NULLS_FIRST";
		case OrderByNullType::NULLS_LAST:
			return "NULLS_LAST";
		case OrderByNullType::ORDER_DEFAULT:
			return "ORDER_DEFAULT";
		default:
			return "";
		}
	}

	JsonValue Orders(const vector<BoundOrderByNode> &orders) {
		std::vector<JsonValue> out;
		for (auto &order : orders) {
			auto direction = OrderName(order.type);
			auto nulls = NullsName(order.null_order);
			if (direction.empty() || nulls.empty()) {
				Refuse("unknown_operator");
			}
			out.push_back(JsonObject({{"key", Key(*order.expression)},
			                          {"order", JsonString(direction)},
			                          {"nulls", JsonString(nulls)}}));
		}
		return JsonArray(std::move(out));
	}

	void Members(LogicalOperator &op, int64_t id, int64_t cte, int64_t delim, std::map<std::string, JsonValue> &out) {
		switch (op.type) {
		case LogicalOperatorType::LOGICAL_GET:
			Get(op.Cast<LogicalGet>(), id, out);
			break;
		case LogicalOperatorType::LOGICAL_PROJECTION: {
			auto bindings = op.GetColumnBindings();
			for (idx_t i = 0; i < op.expressions.size() && i < bindings.size(); i++) {
				PassThrough(bindings[i], *op.expressions[i]);
				Merge(bindings[i], *op.expressions[i]);
			}
			break;
		}
		case LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY:
			Aggregate(op.Cast<LogicalAggregate>(), out);
			break;
		case LogicalOperatorType::LOGICAL_COMPARISON_JOIN:
		case LogicalOperatorType::LOGICAL_DELIM_JOIN:
			Join(op.Cast<LogicalComparisonJoin>(), delim, out);
			break;
		case LogicalOperatorType::LOGICAL_DELIM_GET:
			if (delims_.empty()) {
				Refuse("unknown_operator");
			}
			out["delimId"] = JsonInt(delims_.empty() ? -1 : delims_.back());
			break;
		case LogicalOperatorType::LOGICAL_ANY_JOIN: {
			auto &join = op.Cast<LogicalAnyJoin>();
			out["joinType"] = JsonString(JoinTypeName(join.join_type));
			out["cols"] = ColumnsRead(*join.condition);
			break;
		}
		case LogicalOperatorType::LOGICAL_WINDOW:
			Window(op.Cast<LogicalWindow>(), out);
			break;
		case LogicalOperatorType::LOGICAL_ORDER_BY:
			out["orders"] = Orders(op.Cast<LogicalOrder>().orders);
			break;
		case LogicalOperatorType::LOGICAL_TOP_N: {
			auto &top = op.Cast<LogicalTopN>();
			out["orders"] = Orders(top.orders);
			out["limit"] = JsonInt(Clamp(top.limit));
			out["offset"] = JsonInt(Clamp(top.offset));
			break;
		}
		case LogicalOperatorType::LOGICAL_LIMIT:
			Limit(op.Cast<LogicalLimit>(), out);
			break;
		case LogicalOperatorType::LOGICAL_DISTINCT:
			Distinct(op.Cast<LogicalDistinct>(), out);
			break;
		case LogicalOperatorType::LOGICAL_UNION:
		case LogicalOperatorType::LOGICAL_EXCEPT:
		case LogicalOperatorType::LOGICAL_INTERSECT:
			out["setOp"] = JsonString(op.type == LogicalOperatorType::LOGICAL_UNION    ? "union"
			                          : op.type == LogicalOperatorType::LOGICAL_EXCEPT ? "except"
			                                                                           : "intersect");
			out["all"] = JsonBool(op.Cast<LogicalSetOperation>().setop_all);
			break;
		case LogicalOperatorType::LOGICAL_MATERIALIZED_CTE:
			out["cteId"] = JsonInt(cte);
			break;
		case LogicalOperatorType::LOGICAL_CTE_REF: {
			auto found = cte_of_.find(op.Cast<LogicalCTERef>().cte_index.index);
			if (found == cte_of_.end()) {
				Refuse("unknown_operator");
			}
			out["cteId"] = JsonInt(found == cte_of_.end() ? -1 : found->second);
			break;
		}
		case LogicalOperatorType::LOGICAL_FILTER: {
			// The column-against-constant conjuncts, each by the id of the child's column it compares: the planner
			// repeats them in a key range's dimension read (KeyRanges.scala), and leaves out a term it cannot place.
			ColumnSide by_id = [this](const Expression &e) -> std::optional<std::pair<std::string, JsonValue>> {
				if (e.GetExpressionClass() != ExpressionClass::BOUND_COLUMN_REF) {
					return std::nullopt;
				}
				return std::make_pair(std::string("col"), JsonInt(IdOfRef(e)));
			};
			std::vector<JsonValue> terms;
			for (auto &expr : op.expressions) {
				ConjunctFacts(*expr, by_id, terms);
			}
			out["terms"] = JsonArray(std::move(terms));
			break;
		}
		default:
			break;
		}
	}

	void Get(LogicalGet &get, int64_t id, std::map<std::string, JsonValue> &out) {
		auto table = get.GetTable();
		if (!table) {
			Refuse("unsupported_source");
			return;
		}
		if (get.at_clause) {
			Refuse("caller_time_travel");
			return;
		}
		auto catalog = table->ParentCatalog().GetName().GetIdentifierName();
		auto schema = table->ParentSchema().name.GetIdentifierName();
		auto name = table->name.GetIdentifierName();
		out["catalog"] = JsonString(catalog);
		out["schema"] = JsonString(schema);
		out["table"] = JsonString(name);
		out["kind"] = JsonString(table->ParentCatalog().GetCatalogType());
		// The table's own spelling of each column a matching policy covers, once; a column the table lacks adds nothing.
		std::set<std::string> masked;
		for (auto &policy : policies_) {
			if (!ColumnPolicyMatches(policy, catalog, schema, name)) {
				continue;
			}
			for (auto &definition : table->GetColumns().Logical()) {
				auto table_column = definition.Name().GetIdentifierName();
				if (StringUtil::CIEquals(table_column, policy.column)) {
					masked.insert(table_column);
				}
			}
		}
		std::vector<JsonValue> masked_json;
		for (auto &column : masked) {
			masked_json.push_back(JsonString(column));
		}
		out["masked"] = JsonArray(std::move(masked_json));
		// Whether a row policy of the caller covers the table: a key range's dimension read, made as the system
		// principal, never reads such a table, as it would see rows the policy hides from the caller.
		auto row_filtered = false;
		for (auto &policy : row_policies_) {
			row_filtered = row_filtered || RowPolicyMatches(policy, catalog, schema, name);
		}
		out["rowFiltered"] = JsonBool(row_filtered);
		auto is_masked = [&](const std::string &column) {
			for (auto &m : masked) {
				if (StringUtil::CIEquals(m, column)) {
					return true;
				}
			}
			return false;
		};
		auto &ids = get.GetColumnIds();
		auto bindings = get.GetColumnBindings();
		for (idx_t i = 0; i < bindings.size(); i++) {
			idx_t slot = get.projection_ids.empty() ? i : get.projection_ids[i].GetIndex();
			auto column_name = get.GetColumnName(ids[slot]).GetIdentifierName();
			auto column = IdOf(bindings[i], i < get.types.size() ? get.types[i] : LogicalType(LogicalTypeId::SQLNULL));
			if (!column_name.empty()) {
				columns[static_cast<size_t>(column)]["name"] = JsonString(column_name);
			}
			if (ids[slot].IsVirtualColumn()) {
				// rowid, or the placeholder a scan adds when nothing is read: not a table column, never a key.
				columns[static_cast<size_t>(column)]["virtual"] = JsonBool(true);
				continue;
			}
			if (ids[slot].HasChildren()) {
				// Part of its column (a struct field the scan extracts): named after the column, typed as the part,
				// with no lineage, so never a key. Partitioning on the whole column would split rows the part
				// matches.
				columns[static_cast<size_t>(column)]["partial"] = JsonBool(true);
				continue;
			}
			SetLineage(column, Lineage {id, column_name});
		}
		std::vector<JsonValue> filters;
		for (auto &entry : get.table_filters) {
			idx_t slot = entry.GetIndex();
			// A slot that reads part of its column (a struct field the scan extracts, which DuckDB 2.0.1 filters
			// through a bare reference to the field) filters that field, not the column: struct filters are left out.
			if (slot >= ids.size() || ids[slot].IsVirtualColumn() || ids[slot].HasChildren()) {
				continue;
			}
			auto column_name = get.GetColumnName(ids[slot]).GetIdentifierName();
			// A filter on a masked column compares masked values; files hold raw ones.
			if (is_masked(column_name)) {
				continue;
			}
			ColumnSide by_name = [&column_name](const Expression &e) -> std::optional<std::pair<std::string, JsonValue>> {
				if (!IsBareColumn(e)) {
					return std::nullopt;
				}
				return std::make_pair(std::string("column"), JsonString(column_name));
			};
			ConjunctFacts(*ExpressionFilter::GetExpressionFilter(entry.Filter(), "plan facts").expr, by_name, filters);
		}
		out["filters"] = JsonArray(std::move(filters));
		out["keys"] = JsonArray({});
		gets_.push_back(id);
	}

	void Aggregate(LogicalAggregate &aggregate, std::map<std::string, JsonValue> &out) {
		// Grouping sets: a group a set leaves out holds NULL in that set's rows, so its column is no pass-through of
		// its input; the planner runs such an aggregate whole, or splits it at its finest grouping into one gathered
		// final task (Search.rolledUp).
		auto rolled = aggregate.grouping_sets.size() > 1 || !aggregate.grouping_functions.empty();
		std::vector<JsonValue> groups;
		for (idx_t i = 0; i < aggregate.groups.size(); i++) {
			auto &expr = *aggregate.groups[i];
			ColumnBinding binding(aggregate.group_index, ProjectionIndex(i));
			auto column = IdOf(binding, expr.GetReturnType());
			if (!rolled) {
				PassThrough(binding, expr);
			}
			NoteKey(expr);
			groups.push_back(JsonObject({{"column", JsonInt(column)}, {"key", Key(expr)}}));
		}
		std::vector<JsonValue> calls;
		for (idx_t i = 0; i < aggregate.expressions.size(); i++) {
			auto &expr = *aggregate.expressions[i];
			if (expr.GetExpressionClass() != ExpressionClass::BOUND_AGGREGATE) {
				Refuse("unknown_operator");
				return;
			}
			auto &call = expr.Cast<BoundAggregateExpression>();
			std::vector<JsonValue> args;
			for (auto &child : call.GetChildren()) {
				args.push_back(Key(*child));
			}
			calls.push_back(JsonObject(
			    {{"column", JsonInt(IdOf(ColumnBinding(aggregate.aggregate_index, ProjectionIndex(i)), expr.GetReturnType()))},
			     {"function", JsonString(call.Function().GetName().GetIdentifierName())},
			     {"distinct", JsonBool(call.IsDistinct())},
			     {"filter", JsonBool(call.GetFilter() != nullptr)},
			     {"orderBy", JsonBool(call.GetOrderBys() != nullptr)},
			     {"args", JsonArray(std::move(args))}}));
		}
		out["groups"] = JsonArray(std::move(groups));
		out["aggregates"] = JsonArray(std::move(calls));
		if (rolled) {
			GroupingSets(aggregate, out);
		}
	}

	//! A grouping-sets aggregate's sets and GROUPING() calls, each as positions in its groups. No set listed is one
	//! set of every group, as DuckDB reads it.
	void GroupingSets(LogicalAggregate &aggregate, std::map<std::string, JsonValue> &out) {
		auto positions = [](const auto &indexes) {
			std::vector<JsonValue> list;
			for (auto &index : indexes) {
				list.push_back(JsonInt(static_cast<int64_t>(index.GetIndex())));
			}
			return JsonArray(std::move(list));
		};
		std::vector<JsonValue> sets;
		for (auto &set : aggregate.grouping_sets) {
			sets.push_back(positions(set));
		}
		if (sets.empty()) {
			std::vector<JsonValue> every;
			for (idx_t i = 0; i < aggregate.groups.size(); i++) {
				every.push_back(JsonInt(static_cast<int64_t>(i)));
			}
			sets.push_back(JsonArray(std::move(every)));
		}
		std::vector<JsonValue> calls;
		for (idx_t i = 0; i < aggregate.grouping_functions.size(); i++) {
			// A GROUPING() column is a BIGINT.
			auto id = IdOf(ColumnBinding(aggregate.groupings_index, ProjectionIndex(i)), LogicalType::BIGINT);
			calls.push_back(JsonObject({{"column", JsonInt(id)}, {"groups", positions(aggregate.grouping_functions[i])}}));
		}
		out["sets"] = JsonArray(std::move(sets));
		out["groupingCalls"] = JsonArray(std::move(calls));
	}

	void Join(LogicalComparisonJoin &join, int64_t delim, std::map<std::string, JsonValue> &out) {
		out["joinType"] = JsonString(JoinTypeName(join.join_type));
		std::vector<JsonValue> conditions;
		bool null_aware = false;
		for (auto &condition : join.conditions) {
			if (!condition.IsComparison()) {
				conditions.push_back(
				    JsonObject({{"op", JsonString("expr")}, {"cols", ColumnsRead(condition.GetJoinExpression())}}));
				continue;
			}
			auto op = ComparisonName(condition.GetComparisonType());
			null_aware = null_aware || op == "=";
			if (op == "=" || op == "not_distinct") {
				NoteKey(condition.GetLHS());
				NoteKey(condition.GetRHS());
			}
			conditions.push_back(JsonObject({{"op", JsonString(op)},
			                                 {"left", Key(condition.GetLHS())},
			                                 {"right", Key(condition.GetRHS())},
			                                 {"hashType", JsonString(condition.GetLHS().GetReturnType().ToString())}}));
		}
		out["conditions"] = JsonArray(std::move(conditions));
		if (join.join_type == JoinType::MARK) {
			out["mark"] = JsonInt(IdOf(ColumnBinding(join.mark_index, ProjectionIndex(0)), LogicalType::BOOLEAN));
			out["nullAware"] = JsonBool(null_aware);
		}
		if (delim >= 0) {
			out["delimId"] = JsonInt(delim);
			out["flipped"] = JsonBool(join.delim_flipped);
			std::vector<JsonValue> keys;
			for (auto &expr : join.duplicate_eliminated_columns) {
				NoteKey(*expr);
				keys.push_back(Key(*expr));
			}
			out["delimKeys"] = JsonArray(std::move(keys));
		}
	}

	void Window(LogicalWindow &window, std::map<std::string, JsonValue> &out) {
		std::vector<JsonValue> windows;
		for (idx_t i = 0; i < window.expressions.size(); i++) {
			auto &expr = *window.expressions[i];
			if (expr.GetExpressionClass() != ExpressionClass::BOUND_WINDOW) {
				Refuse("unknown_operator");
				return;
			}
			auto &call = expr.Cast<BoundWindowExpression>();
			std::vector<JsonValue> partitions;
			for (auto &partition : call.Partitions()) {
				NoteKey(*partition);
				partitions.push_back(Key(*partition));
			}
			auto name = call.AggregateFunction() ? call.AggregateFunction()->GetName().GetIdentifierName()
			                                     : EnumUtil::ToString(call.GetExpressionType());
			windows.push_back(JsonObject(
			    {{"column", JsonInt(IdOf(ColumnBinding(window.window_index, ProjectionIndex(i)), expr.GetReturnType()))},
			     {"function", JsonString(name)},
			     {"partitions", JsonArray(std::move(partitions))},
			     {"orders", Orders(call.OrderBy())},
			     {"distinct", JsonBool(call.Distinct())},
			     {"filter", JsonBool(call.Filter() != nullptr)}}));
		}
		out["windows"] = JsonArray(std::move(windows));
	}

	void Limit(LogicalLimit &limit, std::map<std::string, JsonValue> &out) {
		auto node = [&](const BoundLimitNode &value, const char *member) {
			switch (value.Type()) {
			case LimitNodeType::UNSET:
				out[member] = JsonNull();
				break;
			case LimitNodeType::CONSTANT_VALUE:
				out[member] = JsonInt(Clamp(value.GetConstantValue()));
				break;
			default:
				Refuse("limit_expression");
				out[member] = JsonNull();
				break;
			}
		};
		node(limit.limit_val, "limit");
		node(limit.offset_val, "offset");
	}

	void Distinct(LogicalDistinct &distinct, std::map<std::string, JsonValue> &out) {
		out["distinctType"] = JsonString(distinct.distinct_type == DistinctType::DISTINCT_ON ? "distinct_on" : "distinct");
		std::vector<JsonValue> on;
		for (auto &target : distinct.distinct_targets) {
			on.push_back(Key(*target));
		}
		out["on"] = JsonArray(std::move(on));
		out["orders"] = distinct.order_by ? Orders(distinct.order_by->orders) : JsonArray({});
	}

	ClientContext &context_;
	const std::vector<ColumnPolicy> &policies_;
	const std::vector<RowPolicy> &row_policies_;
	//! The session's default_collation: every string the plan reads compares under it when not empty.
	std::string default_collation_;
	std::map<std::pair<idx_t, idx_t>, int64_t> ids_;
	//! A compensation's top bindings, each to its consumer's column id (Alias).
	std::map<std::pair<idx_t, idx_t>, int64_t> aliases_;
	std::map<int64_t, Lineage> lineage_;
	std::map<int64_t, std::set<std::string>> key_columns_;
	std::vector<int64_t> gets_;
	std::map<idx_t, int64_t> cte_of_;
	std::vector<int64_t> delims_;
	int64_t next_cte_ = 0;
	int64_t next_delim_ = 0;
};

JsonValue Refused(const std::string &why) {
	return JsonObject({{"v", JsonInt(kPlanFactsVersion)}, {"refusal", JsonString(why)}});
}

//! Whether `op` or an operator under it scans a table one of the policies covers.
bool ScansPolicyTable(LogicalOperator &op, const std::vector<ColumnPolicy> &column_policies,
                      const std::vector<RowPolicy> &row_policies) {
	if (op.type == LogicalOperatorType::LOGICAL_GET) {
		auto table = op.Cast<LogicalGet>().GetTable();
		if (table) {
			auto catalog = table->ParentCatalog().GetName().GetIdentifierName();
			auto schema = table->ParentSchema().name.GetIdentifierName();
			auto name = table->name.GetIdentifierName();
			for (auto &policy : column_policies) {
				if (ColumnPolicyMatches(policy, catalog, schema, name)) {
					return true;
				}
			}
			for (auto &policy : row_policies) {
				if (RowPolicyMatches(policy, catalog, schema, name)) {
					return true;
				}
			}
		}
	}
	for (auto &child : op.children) {
		if (ScansPolicyTable(*child, column_policies, row_policies)) {
			return true;
		}
	}
	return false;
}

} // namespace

JsonValue WithoutUnhashed(const JsonValue &facts) {
	JsonValue out = facts;
	if (out.kind == JsonValue::Kind::OBJECT) {
		out.object.erase("estimate");
		out.object.erase("timeValues");
		out.object.erase("clock");
		out.object.erase("hash");
		// Whether a get is row-filtered follows the caller's row policies, which the writer's describe does not pass:
		// the facts call's hash and the writer's must agree.
		out.object.erase("rowFiltered");
		for (auto &member : out.object) {
			member.second = WithoutUnhashed(member.second);
		}
	} else if (out.kind == JsonValue::Kind::ARRAY) {
		for (auto &item : out.array) {
			item = WithoutUnhashed(item);
		}
	}
	return out;
}

JsonValue DescribePlanFacts(ClientContext &context, FactsPlan &facts,
                            const std::vector<ColumnPolicy> &column_policies,
                            const std::vector<RowPolicy> &row_policies, FactsIds *ids) {
	if (!facts.refusal.empty()) {
		return Refused(facts.refusal);
	}
	FactsWalker walker(context, column_policies, row_policies);
	auto root = walker.Visit(*facts.plan);
	if (!walker.refusal.empty()) {
		return Refused(walker.refusal);
	}
	// The shares after the root, plan A's ids untouched: each cover, then each of its compensations, whose top is
	// described with its consumer's output ids.
	std::vector<JsonValue> shares;
	std::vector<size_t> share_index;
	for (size_t s = 0; s < facts.shares.size(); s++) {
		auto &share = facts.shares[s];
		auto cte = walker.RegisterCte(share.cte_index.index); // the next cte id, as a materialized CTE gets
		auto cover = walker.Visit(*share.cover);
		std::vector<JsonValue> consumers;
		for (auto &consumer : share.consumers) {
			auto op = walker.IdOfOperator(consumer.op); // its id in plan A
			auto &top = *consumer.replacement;
			auto bindings = top.GetColumnBindings();
			if (op < 0 || op > root || top.type != LogicalOperatorType::LOGICAL_PROJECTION ||
			    top.expressions.size() != bindings.size() ||
			    walker.operators[static_cast<size_t>(op)]["output"].array.size() != bindings.size()) {
				return Refused("unknown_operator");
			}
			std::vector<int64_t> ids;
			for (auto &column : walker.operators[static_cast<size_t>(op)]["output"].array) {
				ids.push_back(column.integer);
			}
			walker.Alias(bindings, ids);
			auto replacement = walker.Visit(top);
			// Per output position, the column of the replacement root's child it copies (-1: computed). Search
			// follows these edges, as it follows a column's `from`, to carry a hashed reference's partitioning to the
			// consumer's parent: the root's outputs are the consumer's own columns, whose `from` points into the
			// statement's plan.
			std::vector<JsonValue> from;
			for (auto &expr : top.expressions) {
				int64_t copied = -1;
				if (expr->GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF) {
					copied = walker.ColumnIdOf(expr->Cast<BoundColumnRefExpression>().Binding());
				}
				from.push_back(JsonInt(copied));
			}
			consumers.push_back(JsonObject(
			    {{"op", JsonInt(op)}, {"replacement", JsonInt(replacement)}, {"from", JsonArray(std::move(from))}}));
		}
		shares.push_back(JsonObject({{"id", JsonInt(static_cast<int64_t>(s))},
		                             {"cteId", JsonInt(cte)},
		                             {"cover", JsonInt(cover)},
		                             {"consumers", JsonArray(std::move(consumers))}}));
		share_index.push_back(s);
	}
	if (!walker.refusal.empty()) {
		return Refused(walker.refusal);
	}
	walker.FillGetKeys();
	auto result = walker.operators[static_cast<size_t>(root)]["output"];
	if (result.array.size() != facts.names.size()) {
		return Refused("unknown_operator");
	}
	if (ids) {
		ids->operators = walker.visited;
		ids->columns = walker.ColumnIds();
		ids->cte_definitions.clear();
		for (auto op : walker.visited) {
			if (op->type == LogicalOperatorType::LOGICAL_MATERIALIZED_CTE) {
				ids->cte_definitions[op->Cast<LogicalMaterializedCTE>().table_index.index] = op->children[0].get();
			}
		}
		for (auto &share : facts.shares) {
			ids->cte_definitions[share.cte_index.index] = share.cover;
		}
		ids->shares = share_index;
	}
	std::vector<JsonValue> operators;
	for (auto &op : walker.operators) {
		operators.push_back(JsonObject(op));
	}
	std::vector<JsonValue> columns;
	for (auto &column : walker.columns) {
		columns.push_back(JsonObject(column));
	}
	std::vector<JsonValue> schema;
	for (idx_t i = 0; i < facts.names.size(); i++) {
		schema.push_back(JsonObject({{"name", JsonString(facts.names[i].GetIdentifierName())},
		                             {"type", JsonString(facts.types[i].ToString())}}));
	}
	std::vector<JsonValue> time_values;
	for (auto &value : facts.time_values) {
		std::vector<JsonValue> args;
		for (auto &arg : value.args) {
			args.push_back(JsonString(arg));
		}
		time_values.push_back(JsonObject({{"function", JsonString(value.function)},
		                                  {"args", JsonArray(std::move(args))},
		                                  {"type", JsonString(value.type)},
		                                  {"value", JsonString(value.value)}}));
	}
	auto clock = JsonObject({{"start", JsonInt(facts.clock.start)},
	                         {"timeZone", JsonString(facts.clock.time_zone)},
	                         {"calendar", JsonString(facts.clock.calendar)}});
	std::map<std::string, JsonValue> answer {{"v", JsonInt(kPlanFactsVersion)},
	                                         {"refusal", JsonString("")},
	                                         {"clock", std::move(clock)},
	                                         {"root", JsonInt(root)},
	                                         {"operators", JsonArray(std::move(operators))},
	                                         {"columns", JsonArray(std::move(columns))},
	                                         {"schema", JsonArray(std::move(schema))},
	                                         {"result", std::move(result)},
	                                         {"shares", JsonArray(std::move(shares))},
	                                         {"timeValues", JsonArray(std::move(time_values))}};
	answer["hash"] = JsonString(Hex(Sha256(CanonicalJson(WithoutUnhashed(JsonObject(answer))))));
	return JsonObject(std::move(answer));
}

std::string AnswerPlanFacts(ClientContext &context, const std::string &sql,
                            const std::vector<ColumnPolicy> &column_policies,
                            const std::vector<RowPolicy> &row_policies) {
	auto facts = PlanForFacts(context, sql);
	if (facts.refusal.empty() && facts.grouped_exact_average &&
	    ScansPolicyTable(*facts.plan, column_policies, row_policies)) {
		return CanonicalJson(Refused("policy_average"));
	}
	return CanonicalJson(DescribePlanFacts(context, facts, column_policies, row_policies));
}

} // namespace qod
