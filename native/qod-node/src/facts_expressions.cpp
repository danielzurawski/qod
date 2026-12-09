#include "facts_expressions.hpp"

#include "duckdb/planner/expression/bound_cast_expression.hpp"
#include "duckdb/planner/expression/bound_comparison_expression.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckdb/planner/expression_iterator.hpp"
#include "duckdb/planner/filter/expression_filter.hpp"
#include "duckdb/planner/logical_operator_visitor.hpp"
#include "duckdb/planner/operator/logical_cteref.hpp"
#include "duckdb/planner/operator/logical_get.hpp"

namespace qod {

using namespace duckdb;

bool Holds(const Expression &expr, const ExpressionTest &test) {
	if (test(expr)) {
		return true;
	}
	bool found = false;
	ExpressionIterator::EnumerateChildren(expr, [&](const Expression &child) { found = found || Holds(child, test); });
	return found;
}

bool IsVolatileCall(const Expression &expr) {
	return expr.GetExpressionClass() == ExpressionClass::BOUND_FUNCTION &&
	       expr.Cast<BoundFunctionExpression>().Function().GetStability() == FunctionStability::VOLATILE;
}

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

} // namespace qod
