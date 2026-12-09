#include "share_signature.hpp"

#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/catalog_entry/schema_catalog_entry.hpp"
#include "duckdb/catalog/catalog_entry/table_catalog_entry.hpp"
#include "duckdb/common/enum_util.hpp"
#include "duckdb/function/scalar/operator_functions.hpp"
#include "duckdb/parser/keyword_helper.hpp"
#include "duckdb/planner/expression/bound_aggregate_expression.hpp"
#include "duckdb/planner/expression/bound_cast_expression.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckdb/planner/expression_iterator.hpp"
#include "duckdb/planner/operator/logical_aggregate.hpp"
#include "duckdb/planner/operator/logical_comparison_join.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/planner/table_filter.hpp"

#include <algorithm>
#include <atomic>
#include <set>
#include <vector>

namespace qod {

using namespace duckdb;

namespace {

//! A token no other call prints: what holds it is never equal to anything.
std::string Unique() {
	static std::atomic<uint64_t> next {0};
	return "?" + std::to_string(next++);
}

//! `name` double-quoted, its quotes doubled: a name holding a dot, a colon or a quote never reads as two parts or
//! as another name.
std::string Quoted(const std::string &name) {
	return KeywordHelper::WriteQuotedAndEscaped(name, '"');
}

//! Whether `column` names a whole column of the table by its number: not a field of one (a struct or variant field
//! the scan extracts), which the printer does not read.
bool IsWholeColumn(const ColumnIndex &column) {
	return column.HasPrimaryIndex() && !column.HasChildren() && !column.HasType() && !column.IsPushdownExtract();
}

//! Whether anything but `get`'s table, its columns and its filters decides what it reads: an AT clause, a sample
//! pushed into the scan, a subset of the table's partitions, predicates consumed into its file list, a projection
//! the scan consumed, an input table.
bool ReadsMoreThanItsFilters(const LogicalGet &get) {
	auto &extra = get.extra_info;
	return get.at_clause || extra.sample_options || !extra.file_filters.empty() || extra.file_filter_expressions ||
	       extra.total_files.IsValid() || !get.scan_partition_indices.empty() || get.has_pushed_projection ||
	       !get.children.empty();
}

//! Whether one of `expressions` is volatile (Expression::IsVolatile looks at the children).
bool AnyVolatile(const vector<unique_ptr<Expression>> &expressions) {
	for (auto &expr : expressions) {
		if (expr->IsVolatile()) {
			return true;
		}
	}
	return false;
}

//! `type` as a cast reads it, or "" where this printer does not read the type fully. Two types print alike only when
//! they are the same type: a scalar type with no parameters, a DECIMAL with its width and scale, a VARCHAR with its
//! collation. Anything else prints "": a type with an alias or extension info (LogicalType::ToString prints an alias
//! alone, so two such types can print alike), a nested type, an ENUM, and every type of the binder's own.
std::string CastType(const LogicalType &type) {
	if (type.HasAlias() || type.HasExtensionInfo()) {
		return "";
	}
	auto info = type.GetTypeInfo().type;
	auto plain = info == LogicalTypeInfoType::INVALID_TYPE_INFO || info == LogicalTypeInfoType::GENERIC_TYPE_INFO;
	switch (type.id()) {
	case LogicalTypeId::DECIMAL:
		if (info != LogicalTypeInfoType::DECIMAL_TYPE_INFO) {
			return "";
		}
		return "DECIMAL(" + std::to_string(DecimalType::GetWidth(type)) + "," +
		       std::to_string(DecimalType::GetScale(type)) + ")";
	case LogicalTypeId::VARCHAR: {
		if (!plain && info != LogicalTypeInfoType::STRING_TYPE_INFO) {
			return "";
		}
		auto collation = StringType::GetCollation(type);
		return collation.empty() ? "VARCHAR" : "VARCHAR COLLATE " + Quoted(collation);
	}
	case LogicalTypeId::SQLNULL:
	case LogicalTypeId::BOOLEAN:
	case LogicalTypeId::TINYINT:
	case LogicalTypeId::SMALLINT:
	case LogicalTypeId::INTEGER:
	case LogicalTypeId::BIGINT:
	case LogicalTypeId::HUGEINT:
	case LogicalTypeId::UTINYINT:
	case LogicalTypeId::USMALLINT:
	case LogicalTypeId::UINTEGER:
	case LogicalTypeId::UBIGINT:
	case LogicalTypeId::UHUGEINT:
	case LogicalTypeId::FLOAT:
	case LogicalTypeId::DOUBLE:
	case LogicalTypeId::DATE:
	case LogicalTypeId::TIME:
	case LogicalTypeId::TIME_NS:
	case LogicalTypeId::TIME_TZ:
	case LogicalTypeId::TIMESTAMP_SEC:
	case LogicalTypeId::TIMESTAMP_MS:
	case LogicalTypeId::TIMESTAMP:
	case LogicalTypeId::TIMESTAMP_NS:
	case LogicalTypeId::TIMESTAMP_TZ:
	case LogicalTypeId::TIMESTAMP_TZ_NS:
	case LogicalTypeId::INTERVAL:
	case LogicalTypeId::UUID:
	case LogicalTypeId::BLOB:
	case LogicalTypeId::BIT:
	case LogicalTypeId::BIGNUM:
		return plain ? EnumUtil::ToString(type.id()) : "";
	default:
		return "";
	}
}

//! Whether `call` is DuckDB's own cast, the __cast function (CastFun), whose bind data is a CastFunctionData that
//! agrees with the call's child and return types: told by its bind callback, which only CastFun's function carries.
bool IsBuiltInCast(const BoundFunctionExpression &call) {
	static const auto cast_bind = CastFun::GetFunction().GetBindCallback();
	return BoundCastExpression::IsCast(call) && call.BindInfo() && call.Function().GetBindCallback() == cast_bind &&
	       call.GetChildren().size() == 1 && BoundCastExpression::HasValidBindData(call);
}

} // namespace

bool IsSpj(const LogicalOperator &op) {
	switch (op.type) {
	case LogicalOperatorType::LOGICAL_GET:
	case LogicalOperatorType::LOGICAL_FILTER:
	case LogicalOperatorType::LOGICAL_PROJECTION:
	case LogicalOperatorType::LOGICAL_CROSS_PRODUCT:
		return true;
	case LogicalOperatorType::LOGICAL_COMPARISON_JOIN:
		return op.Cast<LogicalComparisonJoin>().join_type == JoinType::INNER;
	default:
		return false;
	}
}

namespace {

class Printer {
public:
	explicit Printer(SignatureForm form) : form_(form) {
	}

	std::map<idx_t, idx_t> tables;
	//! The gets met so far, by table index: their columns print as the table's own.
	std::map<idx_t, LogicalGet *> gets;

	std::string Operator(LogicalOperator &op) {
		// In SKELETON, `op` is in the block's region; a child IsSpj answers false for hangs below the region, an opaque
		// leaf printed whole, as FULL prints it, its tables registered in the same walk order.
		std::string children;
		for (auto &child : op.children) {
			if (form_ == SignatureForm::SKELETON && !IsSpj(*child)) {
				form_ = SignatureForm::FULL;
				children += Operator(*child) + ";";
				form_ = SignatureForm::SKELETON;
				continue;
			}
			children += Operator(*child) + ";";
		}
		for (auto index : op.GetTableIndex()) {
			tables.emplace(index.index, tables.size());
		}
		if (op.type == LogicalOperatorType::LOGICAL_GET) {
			gets[op.Cast<LogicalGet>().table_index.index] = &op.Cast<LogicalGet>();
		}
		std::string own;
		switch (op.type) {
		case LogicalOperatorType::LOGICAL_GET:
			own = Get(op.Cast<LogicalGet>());
			break;
		case LogicalOperatorType::LOGICAL_FILTER:
			// SKELETON leaves the expressions out, but not a volatile one, which Expression would not read either.
			if (form_ == SignatureForm::SKELETON && AnyVolatile(op.expressions)) {
				return Unique();
			}
			own = "filter";
			if (form_ == SignatureForm::FULL) {
				own += Expressions(op.expressions);
			}
			break;
		case LogicalOperatorType::LOGICAL_PROJECTION:
			own = "project" + Expressions(op.expressions);
			break;
		case LogicalOperatorType::LOGICAL_COMPARISON_JOIN: {
			auto &join = op.Cast<LogicalComparisonJoin>();
			own = "join:" + EnumUtil::ToString(join.join_type);
			for (auto &condition : join.conditions) {
				// A condition is a left/right comparison, or (DuckDB 2.0) an arbitrary join expression, which has no
				// sides: GetLHS of one throws.
				if (!condition.IsComparison()) {
					own += "(" + Expression(condition.GetJoinExpression()) + ")";
					continue;
				}
				own += "(" + Expression(condition.GetLHS()) + " " + EnumUtil::ToString(condition.GetComparisonType()) +
				       " " + Expression(condition.GetRHS()) + ")";
			}
			break;
		}
		case LogicalOperatorType::LOGICAL_CROSS_PRODUCT:
			own = "cross";
			break;
		case LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY: {
			auto &aggregate = op.Cast<LogicalAggregate>();
			if (aggregate.grouping_sets.size() > 1 || !aggregate.grouping_functions.empty() ||
			    (form_ == SignatureForm::SKELETON && AnyVolatile(aggregate.expressions))) {
				return Unique();
			}
			own = "aggregate" + Expressions(aggregate.groups);
			if (form_ == SignatureForm::FULL) {
				own += "calls" + Expressions(aggregate.expressions);
			}
			break;
		}
		default:
			return Unique();
		}
		return own + "[" + children + "]";
	}

	std::string Expression(const duckdb::Expression &expr) {
		// A volatile expression answers anew each time it runs: never equal to another, as in DuckDB's PlanSignature.
		if (expr.IsVolatile()) {
			return Unique();
		}
		switch (expr.GetExpressionClass()) {
		case ExpressionClass::BOUND_COLUMN_REF: {
			auto binding = expr.Cast<BoundColumnRefExpression>().Binding();
			auto found = tables.find(binding.table_index.index);
			if (found == tables.end() || !binding.column_index.IsValid()) {
				return Unique();
			}
			// A get's column prints as the table's own column, so two scans of one table that read other columns (or
			// the same ones in another order) print alike. A get's binding names a position of its column ids
			// (LogicalGet::GetColumnBindings), with or without projection ids.
			auto get = gets.find(binding.table_index.index);
			if (get != gets.end()) {
				auto &ids = get->second->GetColumnIds();
				auto at = binding.column_index.GetIndex();
				if (at >= ids.size() || !IsWholeColumn(ids[at])) {
					return Unique();
				}
				return "#" + std::to_string(found->second) + ".p" + std::to_string(ids[at].GetPrimaryIndex());
			}
			return "#" + std::to_string(found->second) + "." + std::to_string(binding.column_index.GetIndex());
		}
		case ExpressionClass::BOUND_CONSTANT: {
			auto &value = expr.Cast<BoundConstantExpression>().GetValue();
			return "c(" + value.ToSQLString() + ":" + value.type().ToString() + ")";
		}
		case ExpressionClass::BOUND_FUNCTION: {
			auto &call = expr.Cast<BoundFunctionExpression>();
			if (IsBuiltInCast(call)) {
				return CastCall(call);
			}
			if (call.BindInfo()) {
				return Unique();
			}
			return "f:" + Quoted(call.Function().GetName().GetIdentifierName()) + ":" +
			       expr.GetReturnType().ToString() + Children(expr);
		}
		case ExpressionClass::BOUND_AGGREGATE: {
			auto &call = expr.Cast<BoundAggregateExpression>();
			if (call.BindInfo()) {
				return Unique();
			}
			std::string out = "a:" + Quoted(call.Function().GetName().GetIdentifierName()) + ":" +
			                  expr.GetReturnType().ToString() + (call.IsDistinct() ? ":distinct" : "") + Children(expr);
			if (call.GetFilter()) {
				out += "filter(" + Expression(*call.GetFilter()) + ")";
			}
			if (call.GetOrderBys()) {
				return Unique();
			}
			return out;
		}
		// DuckDB 2.0 binds casts, comparisons and BETWEEN as functions; the legacy classes stay for older plans. A
		// legacy cast (TRY or not) and a legacy BETWEEN (its bounds inclusive or not) carry more than their type and
		// children, so they fall to the default: not read.
		case ExpressionClass::BOUND_CONJUNCTION:
		case ExpressionClass::BOUND_OPERATOR:
		case ExpressionClass::BOUND_CASE:
		case ExpressionClass::LEGACY_BOUND_COMPARISON:
			return EnumUtil::ToString(expr.GetExpressionType()) + ":" + expr.GetReturnType().ToString() +
			       Children(expr);
		default:
			return Unique();
		}
	}

private:
	SignatureForm form_;

	//! A cast by what decides its rows: the types it casts between, TRY or not, and whether it was bound from
	//! DuckDB's default cast set or the context's (which extensions extend). Its CastFunctionData holds these and the
	//! BoundCastInfo bound from them; DuckDB serializes a cast as exactly these (CastFunctionSerialize) and binds the
	//! BoundCastInfo again from them when it reads one back. A type CastType does not read prints a unique token.
	std::string CastCall(const BoundFunctionExpression &call) {
		auto source = CastType(BoundCastExpression::SourceType(call));
		auto target = CastType(call.GetReturnType());
		if (source.empty() || target.empty()) {
			return Unique();
		}
		return std::string("cast:") + (BoundCastExpression::IsTryCast(call) ? "try" : "strict") + ":" +
		       (BoundCastExpression::IsDefaultCast(call) ? "default" : "context") + ":" + source + "->" + target +
		       Children(call);
	}

	std::string Children(const duckdb::Expression &expr) {
		std::string out = "(";
		ExpressionIterator::EnumerateChildren(expr,
		                                      [&](const duckdb::Expression &child) { out += Expression(child) + ","; });
		return out + ")";
	}

	std::string Expressions(const vector<unique_ptr<duckdb::Expression>> &expressions) {
		std::string out = "(";
		for (auto &expr : expressions) {
			out += Expression(*expr) + ",";
		}
		return out + ")";
	}

	std::string Get(LogicalGet &get) {
		auto table = get.GetTable();
		if (!table || ReadsMoreThanItsFilters(get)) {
			return Unique();
		}
		for (auto &column : get.GetColumnIds()) {
			if (!IsWholeColumn(column)) {
				return Unique();
			}
		}
		std::string out = "get:" + Quoted(table->ParentCatalog().GetName().GetIdentifierName()) + "." +
		                  Quoted(table->ParentSchema().name.GetIdentifierName()) + "." +
		                  Quoted(table->name.GetIdentifierName()) + ":" +
		                  Quoted(get.function.GetQualifiedName().Name().GetIdentifierName());
		if (form_ == SignatureForm::FULL) {
			// The columns read, as a set of the table's own columns: a cover reads their union (Task 4).
			std::set<idx_t> columns;
			for (auto &column : get.GetColumnIds()) {
				columns.insert(column.GetPrimaryIndex());
			}
			out += ":cols(";
			for (auto column : columns) {
				out += std::to_string(column) + ",";
			}
			out += ")";
			if (get.table_filters.HasMultiColumnFilters()) {
				return Unique();
			}
			// Filters by the table's own column (a filter's key is a position of the get's column ids), sorted: the
			// set iterates in position order, which another get of the table can hold in another order.
			std::vector<std::string> filters;
			auto &ids = get.GetColumnIds();
			for (auto &entry : get.table_filters) {
				auto at = entry.GetIndex();
				if (!at.IsValid() || at.GetIndex() >= ids.size()) {
					return Unique();
				}
				auto &id = ids[at.GetIndex()];
				BoundColumnRefExpression column(get.GetColumnType(id), ColumnBinding(get.table_index, at));
				filters.push_back(std::to_string(id.GetPrimaryIndex()) + ":" +
				                  Expression(*entry.Filter().ToExpression(column)));
			}
			std::sort(filters.begin(), filters.end());
			for (auto &filter : filters) {
				out += "tf(" + filter + ")";
			}
		}
		return out;
	}
};

} // namespace

std::string BlockSignature(LogicalOperator &op, SignatureForm form) {
	Printer printer(form);
	return printer.Operator(op);
}

std::map<idx_t, idx_t> CanonicalTables(LogicalOperator &op) {
	Printer printer(SignatureForm::SKELETON);
	printer.Operator(op);
	return printer.tables;
}

std::string CanonicalExpression(const Expression &expr, const std::map<idx_t, idx_t> &tables) {
	Printer printer(SignatureForm::FULL);
	printer.tables = tables;
	return printer.Expression(expr);
}

std::string CanonicalExpression(const Expression &expr, LogicalOperator &block) {
	Printer printer(SignatureForm::FULL);
	printer.Operator(block);
	return printer.Expression(expr);
}

} // namespace qod
