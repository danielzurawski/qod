#include "shared_scans.hpp"

#include "facts_expressions.hpp"
#include "plan_facts.hpp"
#include "share_signature.hpp"
#include "stage_sql.hpp"

#include "duckdb/common/error_data.hpp"
#include "duckdb/function/aggregate/distributive_functions.hpp"
#include "duckdb/function/builtin_function_lookup.hpp"
#include "duckdb/function/function_binder.hpp"
#include "duckdb/optimizer/column_binding_replacer.hpp"
#include "duckdb/parser/parser.hpp"
#include "duckdb/planner/binder.hpp"
#include "duckdb/planner/expression/bound_aggregate_expression.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/expression/bound_comparison_expression.hpp"
#include "duckdb/planner/expression/bound_conjunction_expression.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckdb/planner/expression_iterator.hpp"
#include "duckdb/planner/filter/expression_filter.hpp"
#include "duckdb/planner/filter/table_filter_functions.hpp"
#include "duckdb/planner/operator/logical_aggregate.hpp"
#include "duckdb/planner/operator/logical_cteref.hpp"
#include "duckdb/planner/operator/logical_filter.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/planner/operator/logical_materialized_cte.hpp"
#include "duckdb/planner/operator/logical_projection.hpp"
#include "duckdb/planner/subquery/flatten_dependent_join.hpp"
#include "duckdb/planner/subquery/recursive_dependent_join_planner.hpp"

#include <algorithm>
#include <functional>
#include <map>
#include <set>
#include <stdexcept>

namespace qod {

using namespace duckdb;

namespace {

//! An aggregate of one grouping set at most and no GROUPING call.
bool IsPlainAggregate(const LogicalOperator &op) {
	if (op.type != LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY) {
		return false;
	}
	auto &aggregate = op.Cast<LogicalAggregate>();
	return aggregate.grouping_sets.size() <= 1 && aggregate.grouping_functions.empty();
}

//! An operator no block may hold: a CTE (its reference or definition) or a delim join's parts.
bool HoldsForbidden(LogicalOperator &op) {
	switch (op.type) {
	case LogicalOperatorType::LOGICAL_CTE_REF:
	case LogicalOperatorType::LOGICAL_MATERIALIZED_CTE:
	case LogicalOperatorType::LOGICAL_RECURSIVE_CTE:
	case LogicalOperatorType::LOGICAL_DELIM_JOIN:
	case LogicalOperatorType::LOGICAL_DELIM_GET:
		return true;
	default:
		break;
	}
	for (auto &child : op.children) {
		if (HoldsForbidden(*child)) {
			return true;
		}
	}
	return false;
}

//! D4 at one region operator: whether what it runs over every row of a cover raises nothing. An aggregate's calls run
//! over the rows their FILTER keeps, which are exactly the consumer's own rows, so a call itself (a sum that overflows,
//! say) raises in the cover exactly when it raises in the consumer. What runs over every row is checked: the groups,
//! each call's arguments (DuckDB computes them in a projection below the aggregate, for every row), its FILTER and its
//! ORDER BY keys. Any other operator: every expression it holds, a get's table filters included.
bool RaiseFreeAt(LogicalOperator &op) {
	ExpressionTest may_raise = [](const Expression &e) { return MayRaise(e); };
	if (op.type != LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY) {
		return !OperatorHolds(op, may_raise);
	}
	auto &aggregate = op.Cast<LogicalAggregate>();
	for (auto &group : aggregate.groups) {
		if (Holds(*group, may_raise)) {
			return false;
		}
	}
	for (auto &expr : aggregate.expressions) {
		// Every expression of the call but the call itself: its arguments, its FILTER and its ORDER BY keys, which
		// DuckDB also computes below the aggregate, over every row (BindSortedAggregate).
		bool raises = false;
		ExpressionIterator::EnumerateChildren(*expr, [&](const Expression &child) {
			raises = raises || Holds(child, may_raise);
		});
		if (raises) {
			return false;
		}
	}
	return true;
}

//! Whether `target` is `from` or under it.
bool Reaches(LogicalOperator &from, const LogicalOperator *target) {
	if (&from == target) {
		return true;
	}
	for (auto &child : from.children) {
		if (Reaches(*child, target)) {
			return true;
		}
	}
	return false;
}

//! Every get under `op` (`op` included), by table index.
void CollectGets(LogicalOperator &op, std::map<idx_t, LogicalGet *> &out) {
	if (op.type == LogicalOperatorType::LOGICAL_GET) {
		out[op.Cast<LogicalGet>().table_index.index] = &op.Cast<LogicalGet>();
	}
	for (auto &child : op.children) {
		CollectGets(*child, out);
	}
}

//! The table indexes of the gets under `block`, sorted.
std::vector<idx_t> GetsUnder(LogicalOperator &block) {
	std::map<idx_t, LogicalGet *> gets;
	CollectGets(block, gets);
	std::vector<idx_t> out;
	for (auto &entry : gets) {
		out.push_back(entry.first);
	}
	return out;
}

//! `signature` with every `?<n>` token (share_signature's Unique) read as `?`: what two plans of one statement print
//! alike once the tokens no two calls share are set aside.
std::string UniquesAlike(const std::string &signature) {
	std::string out;
	for (idx_t i = 0; i < signature.size(); i++) {
		out += signature[i];
		if (signature[i] == '?') {
			while (i + 1 < signature.size() && signature[i + 1] >= '0' && signature[i + 1] <= '9') {
				i++;
			}
		}
	}
	return out;
}

} // namespace

std::map<idx_t, ScanOf> PlanGets(LogicalOperator &root) {
	std::map<idx_t, LogicalGet *> gets;
	CollectGets(root, gets);
	std::map<idx_t, ScanOf> out;
	for (auto &entry : gets) {
		auto table = entry.second->GetTable();
		out[entry.first] = {entry.second->function.GetQualifiedName().Name().GetIdentifierName(),
		                    table ? static_cast<const void *>(table.get()) : nullptr};
	}
	return out;
}

//! The operators of the block at `block` itself: an aggregate block's aggregate, then its SPJ region; an SPJ block's
//! region. An operator outside the SPJ list under the region is an opaque leaf and not listed.
std::vector<LogicalOperator *> BlockRegion(LogicalOperator &block) {
	std::vector<LogicalOperator *> out;
	std::function<void(LogicalOperator &)> walk = [&](LogicalOperator &op) {
		out.push_back(&op);
		for (auto &child : op.children) {
			if (IsSpj(*child)) {
				walk(*child);
			}
		}
	};
	walk(block);
	return out;
}

std::vector<ShareGroup> FindShareGroups(ClientContext &context, LogicalOperator &root) {
	// Blocks in post-order: a plain aggregate whose child is an SPJ operator, and an SPJ operator whose parent is not
	// an SPJ operator (an aggregate block's input is a block of its own: when the aggregates do not group, their
	// inputs still may).
	std::vector<LogicalOperator *> blocks;
	std::map<LogicalOperator *, size_t> place;
	std::function<void(LogicalOperator &, LogicalOperator *)> walk = [&](LogicalOperator &op, LogicalOperator *parent) {
		for (auto &child : op.children) {
			walk(*child, &op);
		}
		place[&op] = place.size();
		if (IsSpj(op) && !(parent && IsSpj(*parent))) {
			blocks.push_back(&op);
		}
		if (IsPlainAggregate(op) && op.children.size() == 1 && IsSpj(*op.children[0])) {
			blocks.push_back(&op);
		}
	};
	walk(root, nullptr);
	std::set<const LogicalOperator *> definitions;
	std::function<void(LogicalOperator &)> find_definitions = [&](LogicalOperator &op) {
		if (op.type == LogicalOperatorType::LOGICAL_MATERIALIZED_CTE) {
			definitions.insert(op.children[0].get());
		}
		for (auto &child : op.children) {
			find_definitions(*child);
		}
	};
	find_definitions(root);

	std::map<std::string, std::vector<LogicalOperator *>> by_skeleton;
	std::vector<std::string> order;
	for (auto *block : blocks) {
		if (HoldsForbidden(*block)) {
			continue;
		}
		// Never a materialized CTE's definition: the writer (FactsIds::cte_definitions) and the planner (the facts'
		// materialized_cte's first child) name that operator, which a splice would leave detached.
		if (definitions.count(block)) {
			continue;
		}
		auto skeleton = BlockSignature(*block, SignatureForm::SKELETON);
		if (skeleton.find('?') != std::string::npos) {
			continue; // holds a part the printer does not read fully
		}
		auto &list = by_skeleton[skeleton];
		if (list.empty()) {
			order.push_back(skeleton);
		}
		list.push_back(block);
	}

	// Every group of at least two blocks, before D4: a group nested in another group's block is dropped whether or not
	// that group passes D4 (design, "Groups"), so when the aggregates over two scans group, the scans under them never
	// group on their own.
	std::vector<ShareGroup> groups;
	for (auto &skeleton : order) {
		auto &list = by_skeleton[skeleton];
		if (list.size() < 2) {
			continue;
		}
		ShareGroup group;
		group.skeleton = skeleton;
		group.blocks = list;
		groups.push_back(std::move(group));
	}

	// Larger blocks first; a group is kept when none of its blocks lies inside, holds or is a block of a kept group.
	auto size_of = [](LogicalOperator *block) {
		std::function<size_t(LogicalOperator &)> count = [&](LogicalOperator &op) {
			size_t n = 1;
			for (auto &child : op.children) {
				n += count(*child);
			}
			return n;
		};
		return count(*block);
	};
	std::stable_sort(groups.begin(), groups.end(), [&](const ShareGroup &a, const ShareGroup &b) {
		return size_of(a.blocks[0]) > size_of(b.blocks[0]);
	});
	std::vector<ShareGroup> outermost;
	for (auto &group : groups) {
		bool clashes = false;
		for (auto &other : outermost) {
			for (auto *a : group.blocks) {
				for (auto *b : other.blocks) {
					clashes = clashes || Reaches(*a, b) || Reaches(*b, a);
				}
			}
		}
		if (!clashes) {
			outermost.push_back(std::move(group));
		}
	}

	// D4: where predicates differ, a cover evaluates every expression of the region over rows a block never saw. A
	// block that may raise leaves its group; `identical` is then read over the blocks kept.
	auto raise_free = [](LogicalOperator &block) {
		for (auto *op : BlockRegion(block)) {
			if (!RaiseFreeAt(*op)) {
				return false;
			}
		}
		return true;
	};
	auto fulls_of = [](const std::vector<LogicalOperator *> &list) {
		std::set<std::string> fulls;
		for (auto *block : list) {
			fulls.insert(BlockSignature(*block, SignatureForm::FULL));
		}
		return fulls.size();
	};
	std::vector<ShareGroup> kept;
	for (auto &group : outermost) {
		auto identical = fulls_of(group.blocks) == 1;
		std::vector<LogicalOperator *> safe;
		for (auto *block : group.blocks) {
			if (identical || raise_free(*block)) {
				safe.push_back(block);
			}
		}
		if (safe.size() < 2) {
			continue;
		}
		group.identical = identical || fulls_of(safe) == 1;
		group.blocks = std::move(safe);
		kept.push_back(std::move(group));
	}

	// Rank (D6) and bound. A get's estimate is read without caching one: a get with an input operator would cache one on
	// that input (LogicalOperator::EstimateCardinality), in plan A, mid-optimization.
	std::function<idx_t(LogicalOperator &)> largest = [&](LogicalOperator &op) {
		idx_t most = 0;
		if (op.type == LogicalOperatorType::LOGICAL_GET) {
			if (op.has_estimated_cardinality) {
				most = op.estimated_cardinality;
			} else if (op.children.empty()) {
				most = op.Cast<LogicalGet>().EstimateSourceCardinality(context);
			}
		}
		for (auto &child : op.children) {
			most = std::max(most, largest(*child));
		}
		return most;
	};
	auto benefit = [&](const ShareGroup &g) {
		idx_t most = 0;
		for (auto *block : g.blocks) {
			most = std::max(most, largest(*block));
		}
		return static_cast<double>(g.blocks.size() - 1) * static_cast<double>(most);
	};
	std::stable_sort(kept.begin(), kept.end(), [&](const ShareGroup &a, const ShareGroup &b) {
		auto ba = benefit(a);
		auto bb = benefit(b);
		return ba != bb ? ba > bb : place[a.blocks[0]] < place[b.blocks[0]];
	});
	if (kept.size() > kMaxShareGroups) {
		kept.resize(kMaxShareGroups);
	}
	for (auto &group : kept) {
		for (auto *block : group.blocks) {
			group.gets.push_back(GetsUnder(*block));
			group.fulls.push_back(UniquesAlike(BlockSignature(*block, SignatureForm::FULL)));
		}
	}
	return kept;
}

void RecordBlockOrders(LogicalOperator &root, std::vector<ShareGroup> &groups) {
	for (auto &group : groups) {
		group.before_build_side.clear();
		for (auto *block : group.blocks) {
			// A block a pass removed is not read: Reaches compares its address only.
			group.before_build_side.push_back(Reaches(root, block) ? block->GetColumnBindings()
			                                                       : vector<ColumnBinding>());
		}
	}
}


// ---------------------------------------------------------------------------------------------------------------
// Covers and compensations (plan B). Shared scans design, "Cover (on plan B)": the rules are numbered as there.
// Every group is prepared (rules 1 to 7 and 10's reads: validated, nothing moved) before any group is applied
// (rules 4 to 10's writes), so no estimate is read off an operator another group already rewrote.
// ---------------------------------------------------------------------------------------------------------------

namespace {

//! A rule of the cover design a group cannot meet: the group gets no share, and plan B is left as it was.
struct ShareRefusal : std::runtime_error {
	using std::runtime_error::runtime_error;
};

//! An expression's AND conjuncts.
void Conjuncts(unique_ptr<Expression> expr, vector<unique_ptr<Expression>> &out) {
	if (expr->GetExpressionClass() == ExpressionClass::BOUND_CONJUNCTION &&
	    expr->GetExpressionType() == ExpressionType::CONJUNCTION_AND) {
		for (auto &child : expr->Cast<BoundConjunctionExpression>().GetChildrenMutable()) {
			Conjuncts(std::move(child), out);
		}
		return;
	}
	out.push_back(std::move(expr));
}

//! The AND of `parts`; nullptr for none.
unique_ptr<Expression> AndOf(vector<unique_ptr<Expression>> parts) {
	if (parts.empty()) {
		return nullptr;
	}
	auto out = std::move(parts[0]);
	for (idx_t i = 1; i < parts.size(); i++) {
		out = make_uniq<BoundConjunctionExpression>(ExpressionType::CONJUNCTION_AND, std::move(out), std::move(parts[i]));
	}
	return out;
}

//! The OR of `parts`, at least one.
unique_ptr<Expression> OrOf(vector<unique_ptr<Expression>> parts) {
	auto out = std::move(parts[0]);
	for (idx_t i = 1; i < parts.size(); i++) {
		out = make_uniq<BoundConjunctionExpression>(ExpressionType::CONJUNCTION_OR, std::move(out), std::move(parts[i]));
	}
	return out;
}

//! One of DuckDB's table filter functions (an optional, selectivity optional, dynamic, bloom or prefix range filter):
//! scan pruning machinery, never part of a predicate a cover evaluates.
bool IsTableFilterCall(const Expression &expr) {
	return expr.GetExpressionClass() == ExpressionClass::BOUND_FUNCTION &&
	       TableFilterFunctions::IsTableFilterFunction(expr.Cast<BoundFunctionExpression>().Function().GetName());
}

//! `expr` copied with every column reference rebound by `map`: the one rebinding walk of the builder (a block's
//! expression onto the cover, a predicate lifted through a projection, a cover expression onto a CTE reference).
//! What binds columns of its own or reads another query level (a lambda, a subquery, a correlated reference) is
//! refused, since `map` would not read it right.
unique_ptr<Expression> Rebound(const Expression &expr,
                               const std::function<ColumnBinding(const BoundColumnRefExpression &)> &map) {
	auto out = expr.Copy();
	std::function<void(unique_ptr<Expression> &)> walk = [&](unique_ptr<Expression> &e) {
		if (e->GetExpressionClass() == ExpressionClass::BOUND_LAMBDA ||
		    e->GetExpressionClass() == ExpressionClass::BOUND_SUBQUERY) {
			throw ShareRefusal("an expression whose references are not rebound");
		}
		if (e->GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF) {
			auto &ref = e->Cast<BoundColumnRefExpression>();
			if (ref.Depth() != 0) {
				throw ShareRefusal("a correlated reference");
			}
			ref.BindingMutable() = map(ref);
		}
		ExpressionIterator::EnumerateChildren(*e, walk);
	};
	walk(out);
	return out;
}

//! A predicate conjunct of a block, at one region operator.
struct Conjunct {
	//! Over the block's bindings (a get's table filter: over the get's column binding).
	unique_ptr<Expression> expr;
	//! CanonicalExpression under the block (correction 1: read under the block, so a get's column prints as the table's
	//! own column, whatever position it has in the get's column ids).
	std::string text;
	//! A get's table filter: the filter's key, a position of the get's column ids (TableFilterSet), and the conjunct as
	//! the filter holds it (its column a BoundReference), which the cover's get keeps when the conjunct is common.
	ProjectionIndex entry;
	unique_ptr<Expression> raw;
};

//! The predicate conjuncts at one region operator of `block`: a get's table filters or a filter's expressions.
//! A get's filter key is a position of its column ids, so the column is `#get.table_index.<key>`, typed as the column
//! the get reads there (LogicalGet::GetColumnBindings, no projection ids: checked by Regions). An optional filter
//! is left out: DuckDB pushes one only beside a predicate that stays in the plan (FilterCombiner answers
//! PUSHED_DOWN_PARTIALLY for it, so FilterPushdown keeps the predicate in the filter above), and it only prunes.
//! A multi-column filter is left out for the same reason (FilterCombiner::TryPushdownGenericExpression).
vector<Conjunct> PredicatesAt(LogicalOperator &op, LogicalOperator &block) {
	vector<Conjunct> out;
	auto add = [&](unique_ptr<Expression> expr, ProjectionIndex entry, unique_ptr<Expression> raw) {
		if (Holds(*expr, IsTableFilterCall)) {
			throw ShareRefusal("a predicate holds a table filter function");
		}
		Conjunct conjunct;
		conjunct.text = CanonicalExpression(*expr, block);
		conjunct.expr = std::move(expr);
		conjunct.entry = entry;
		conjunct.raw = std::move(raw);
		out.push_back(std::move(conjunct));
	};
	if (op.type == LogicalOperatorType::LOGICAL_GET) {
		auto &get = op.Cast<LogicalGet>();
		auto &ids = get.GetColumnIds();
		for (auto &entry : get.table_filters) {
			if (entry.Filter().filter_type != TableFilterType::EXPRESSION_FILTER) {
				throw ShareRefusal("a legacy table filter");
			}
			auto &filter = ExpressionFilter::GetExpressionFilter(entry.Filter(), "shared scans");
			if (!filter.column_indexes.empty()) {
				throw ShareRefusal("a column filter whose expression reads several columns");
			}
			auto at = entry.GetIndex();
			if (!at.IsValid() || at.GetIndex() >= ids.size()) {
				throw ShareRefusal("a column filter keyed past the get's column ids");
			}
			BoundColumnRefExpression column(get.GetColumnType(ids[at.GetIndex()]), ColumnBinding(get.table_index, at));
			vector<unique_ptr<Expression>> raws;
			Conjuncts(filter.expr->Copy(), raws);
			for (auto &raw : raws) {
				if (ExpressionFilter::IsOptionalExpression(*raw)) {
					continue;
				}
				auto expr = raw->Copy();
				ExpressionFilter::ReplaceExpressionRecursive(expr, column);
				add(std::move(expr), at, std::move(raw));
			}
		}
	} else if (op.type == LogicalOperatorType::LOGICAL_FILTER) {
		for (auto &expr : op.expressions) {
			vector<unique_ptr<Expression>> parts;
			Conjuncts(expr->Copy(), parts);
			for (auto &part : parts) {
				add(std::move(part), ProjectionIndex(), nullptr);
			}
		}
	}
	return out;
}

//! A block's region (BlockRegion's operators, in its order) with each operator's parent in it.
struct Region {
	std::vector<LogicalOperator *> ops;
	//! The position of each operator's parent in `ops`; invalid for the block's top.
	std::vector<optional_idx> parent;
};

Region RegionOf(LogicalOperator &block) {
	Region region;
	std::function<void(LogicalOperator &, optional_idx)> walk = [&](LogicalOperator &op, optional_idx parent) {
		region.ops.push_back(&op);
		region.parent.push_back(parent);
		auto at = region.ops.size() - 1;
		for (auto &child : op.children) {
			if (IsSpj(*child)) {
				walk(*child, at);
			}
		}
	};
	walk(block, optional_idx());
	return region;
}

//! Where a block's bindings land in the cover's: a table index by its place in the canonical order (CanonicalTables:
//! equal skeletons register their tables in the same order), a get's column by the table's own column, found in the
//! cover's get as it reads once the column union is applied (`to_columns`, correction 3: a get's binding names a
//! position of its column ids). Anything it cannot map refuses the group.
class Rebinder {
public:
	Rebinder(LogicalOperator &from_block, LogicalOperator &to_block,
	         const std::map<idx_t, std::vector<column_t>> &to_columns)
	    : to_columns_(to_columns) {
		auto from = CanonicalTables(from_block);
		auto to = CanonicalTables(to_block);
		if (from.size() != to.size()) {
			throw ShareRefusal("blocks of other shapes");
		}
		std::map<idx_t, idx_t> to_by_canon;
		for (auto &entry : to) {
			to_by_canon[entry.second] = entry.first;
		}
		for (auto &entry : from) {
			auto found = to_by_canon.find(entry.second);
			if (found == to_by_canon.end()) {
				throw ShareRefusal("blocks of other shapes");
			}
			tables_[entry.first] = found->second;
		}
		CollectGets(from_block, from_gets_);
	}

	ColumnBinding Map(const ColumnBinding &binding) const {
		auto table = tables_.find(binding.table_index.index);
		if (table == tables_.end() || !binding.column_index.IsValid()) {
			throw ShareRefusal("a reference outside the block");
		}
		auto from_get = from_gets_.find(binding.table_index.index);
		if (from_get == from_gets_.end()) {
			return ColumnBinding(TableIndex(table->second), binding.column_index);
		}
		auto &ids = from_get->second->GetColumnIds();
		auto at = binding.column_index.GetIndex();
		auto to = to_columns_.find(table->second);
		if (at >= ids.size() || to == to_columns_.end()) {
			throw ShareRefusal("a column the cover does not read");
		}
		auto physical = ids[at].GetPrimaryIndex();
		for (idx_t i = 0; i < to->second.size(); i++) {
			if (to->second[i] == physical) {
				return ColumnBinding(TableIndex(table->second), ProjectionIndex(i));
			}
		}
		throw ShareRefusal("a column the cover does not read");
	}

	unique_ptr<Expression> Rewrite(const Expression &expr) const {
		return Rebound(expr, [&](const BoundColumnRefExpression &ref) { return Map(ref.Binding()); });
	}

private:
	const std::map<idx_t, std::vector<column_t>> &to_columns_;
	std::map<idx_t, idx_t> tables_;
	std::map<idx_t, LogicalGet *> from_gets_;
};

//! The columns appended to the cover's projections so that what a compensation predicate reads below a projection of
//! the region reaches the cover's top: the design's "the cover outputs every column a K_i reads".
class Lifter {
public:
	//! `expr`, over the bindings below `path` (the projections from the predicate's place up to the top, lowest
	//! first), over the bindings of the last one.
	unique_ptr<Expression> Lift(unique_ptr<Expression> expr, const std::vector<LogicalProjection *> &path) {
		for (auto *projection : path) {
			expr = Rebound(*expr, [&](const BoundColumnRefExpression &ref) {
				return ColumnBinding(projection->table_index,
				                     ProjectionIndex(Find(*projection, ref.Binding(), ref.GetReturnType())));
			});
		}
		return expr;
	}

	//! Appends the columns found missing, in the order Lift numbered them.
	void Apply() {
		for (auto &entry : appended_) {
			for (auto &column : entry.second) {
				entry.first->expressions.push_back(std::move(column));
			}
		}
		appended_.clear();
	}

private:
	idx_t Find(LogicalProjection &projection, const ColumnBinding &binding, const LogicalType &type) {
		for (idx_t i = 0; i < projection.expressions.size(); i++) {
			auto &e = *projection.expressions[i];
			if (e.GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF &&
			    e.Cast<BoundColumnRefExpression>().Binding() == binding) {
				return i;
			}
		}
		auto &list = appended_[&projection];
		for (idx_t i = 0; i < list.size(); i++) {
			if (list[i]->Cast<BoundColumnRefExpression>().Binding() == binding) {
				return projection.expressions.size() + i;
			}
		}
		list.push_back(make_uniq<BoundColumnRefExpression>(type, binding));
		return projection.expressions.size() + list.size() - 1;
	}

	std::map<LogicalProjection *, std::vector<unique_ptr<Expression>>> appended_;
};

//! What a group's cover and compensations need, read from plan B before anything moves (rule 10, correction 4: every
//! estimate is read first). Built for every group before any group is applied.
struct Prepared {
	const ShareGroup *group = nullptr;
	std::vector<Region> regions;
	//! Each block's slot in plan B.
	std::vector<unique_ptr<LogicalOperator> *> slots;
	//! Each block's own output bindings, which its parent in plan B reads.
	std::vector<vector<ColumnBinding>> old_bindings;
	bool aggregate = false;
	bool grouped = false;
	//! Rule 4: the table columns appended to block 0's gets, the table filters each keeps (key, conjunct as the filter
	//! holds it), the conjuncts each filter keeps, and the OR put at a position.
	std::map<LogicalGet *, std::vector<column_t>> appended_columns;
	std::map<idx_t, std::vector<std::pair<ProjectionIndex, unique_ptr<Expression>>>> kept_filters;
	std::map<idx_t, vector<unique_ptr<Expression>>> common_conjuncts;
	std::map<idx_t, unique_ptr<Expression>> ors;
	Lifter lifter;
	//! Rule 5: each block's compensation predicate over the cover region's top (an aggregate's input, or an SPJ
	//! block's top); null when the block has no residual.
	std::vector<unique_ptr<Expression>> compensation;
	//! Rule 6: each block's calls over the cover, each with its compensation predicate in its FILTER, and its presence
	//! count (a grouped block with a compensation predicate only).
	std::vector<std::vector<unique_ptr<Expression>>> calls;
	std::vector<unique_ptr<Expression>> presence;
	//! Rule 7: each SPJ block's outputs, as the cover's bindings.
	std::vector<std::vector<ColumnBinding>> outputs;
	//! Rule 10 and the compensations' estimates.
	std::vector<idx_t> cover_estimates;
	std::vector<idx_t> block_estimates;
};

//! The slot holding `target` under `at` (or `at` itself), or nullptr.
unique_ptr<LogicalOperator> *SlotOf(unique_ptr<LogicalOperator> &at, LogicalOperator *target) {
	if (at.get() == target) {
		return &at;
	}
	for (auto &child : at->children) {
		auto found = SlotOf(child, target);
		if (found) {
			return found;
		}
	}
	return nullptr;
}

//! Rule 1, regions: every block's region, of one length and one operator type at each position (the skeletons are
//! equal), each operator read as it answers: no projection map, no projection ids, no input operator under a get.
void Regions(Prepared &p) {
	for (auto *block : p.group->blocks) {
		p.regions.push_back(RegionOf(*block));
	}
	auto &region0 = p.regions[0];
	for (auto &region : p.regions) {
		if (region.ops.size() != region0.ops.size()) {
			throw ShareRefusal("regions of other lengths");
		}
		for (idx_t j = 0; j < region.ops.size(); j++) {
			auto &op = *region.ops[j];
			if (op.type != region0.ops[j]->type || op.HasProjectionMap() ||
			    (op.type == LogicalOperatorType::LOGICAL_GET &&
			     (!op.Cast<LogicalGet>().projection_ids.empty() || !op.children.empty()))) {
				throw ShareRefusal("a region operator the builder does not read");
			}
		}
	}
	auto &top = *p.group->blocks[0];
	p.aggregate = top.type == LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY;
	p.grouped = p.aggregate && !top.Cast<LogicalAggregate>().groups.empty();
}

//! Rule 4's slots, read ahead: each block's slot in plan B (DetachSlot takes block 0 out of it, Compensation fills
//! them all) and the output bindings its parent reads. A block that is plan B's root has no slot of its own.
void Slots(unique_ptr<LogicalOperator> &root, Prepared &p) {
	for (auto *block : p.group->blocks) {
		auto slot = SlotOf(root, block);
		if (!slot || slot == &root) {
			throw ShareRefusal("a block with no slot of its own");
		}
		p.slots.push_back(slot);
		p.old_bindings.push_back(block->GetColumnBindings());
	}
}

//! Rule 10's reads, before anything is rewritten (correction 4): a cover operator answers at most the sum of the
//! blocks' rows at its place; a get at most its table, an ungrouped aggregate one row. Each block's own estimate is
//! its compensation's.
void ReadEstimates(ClientContext &context, Prepared &p) {
	auto &region0 = p.regions[0].ops;
	p.cover_estimates.assign(region0.size(), 0);
	for (idx_t i = 0; i < p.regions.size(); i++) {
		for (idx_t j = 0; j < region0.size(); j++) {
			p.cover_estimates[j] += p.regions[i].ops[j]->EstimateCardinality(context);
		}
		p.block_estimates.push_back(p.group->blocks[i]->EstimateCardinality(context));
	}
	for (idx_t j = 0; j < region0.size(); j++) {
		auto &op = *region0[j];
		if (op.type == LogicalOperatorType::LOGICAL_GET) {
			p.cover_estimates[j] =
			    std::min(p.cover_estimates[j], op.Cast<LogicalGet>().EstimateSourceCardinality(context));
		} else if (j == 0 && p.aggregate && !p.grouped) {
			p.cover_estimates[j] = 1;
		}
	}
}

//! Rule 2: each block's conjuncts at each region position (`at[i][j]`) and the texts common to every block there.
struct Predicates {
	std::vector<std::vector<vector<Conjunct>>> at;
	std::vector<std::set<std::string>> common;
};

Predicates CommonAndResidual(Prepared &p) {
	Predicates preds;
	auto width = p.regions[0].ops.size();
	for (idx_t i = 0; i < p.regions.size(); i++) {
		preds.at.emplace_back();
		for (idx_t j = 0; j < width; j++) {
			preds.at[i].push_back(PredicatesAt(*p.regions[i].ops[j], *p.group->blocks[i]));
		}
	}
	preds.common.resize(width);
	for (idx_t j = 0; j < width; j++) {
		for (auto &conjunct : preds.at[0][j]) {
			preds.common[j].insert(conjunct.text);
		}
		for (idx_t i = 1; i < p.regions.size(); i++) {
			std::set<std::string> here;
			for (auto &conjunct : preds.at[i][j]) {
				if (preds.common[j].count(conjunct.text)) {
					here.insert(conjunct.text);
				}
			}
			preds.common[j] = std::move(here);
		}
	}
	return preds;
}

//! Rule 4, column union: every table column a block's get reads at a position, block 0's get reads too (appended, so
//! block 0's own positions stay). Answers what the cover's gets read once it is applied, by table index.
std::map<idx_t, std::vector<column_t>> UnionColumns(Prepared &p) {
	std::map<idx_t, std::vector<column_t>> cover_columns;
	std::map<idx_t, LogicalGet *> gets;
	CollectGets(*p.group->blocks[0], gets);
	for (auto &entry : gets) {
		for (auto &id : entry.second->GetColumnIds()) {
			cover_columns[entry.first].push_back(id.GetPrimaryIndex());
		}
	}
	auto &region0 = p.regions[0].ops;
	for (idx_t j = 0; j < region0.size(); j++) {
		if (region0[j]->type != LogicalOperatorType::LOGICAL_GET) {
			continue;
		}
		auto &get0 = region0[j]->Cast<LogicalGet>();
		auto &columns = cover_columns[get0.table_index.index];
		for (idx_t i = 1; i < p.regions.size(); i++) {
			for (auto &id : p.regions[i].ops[j]->Cast<LogicalGet>().GetColumnIds()) {
				if (std::find(columns.begin(), columns.end(), id.GetPrimaryIndex()) == columns.end()) {
					columns.push_back(id.GetPrimaryIndex());
					p.appended_columns[&get0].push_back(id.GetPrimaryIndex());
				}
			}
		}
	}
	return cover_columns;
}

//! Rules 3, 4 and 5: what block 0's gets and filters keep (the common conjuncts), the OR of the residuals put at a
//! position where every block has one, and each block's compensation predicate, its residuals rewritten onto the
//! cover. Rule 3 as the design states it ("the cover outputs every column a K_i reads"): a residual under a
//! projection of the region is lifted through it, the projection outputting the columns the residual reads; an
//! aggregate's calls read its input, so an aggregate top is not on the way.
void CoverPredicates(Prepared &p, Predicates &preds, const std::vector<unique_ptr<Rebinder>> &rebind) {
	auto &region0 = p.regions[0];
	auto width = region0.ops.size();
	auto n = p.regions.size();
	std::vector<vector<unique_ptr<Expression>>> compensation_parts(n);
	for (idx_t j = 0; j < width; j++) {
		std::vector<LogicalProjection *> path;
		for (auto up = region0.parent[j]; up.IsValid(); up = region0.parent[up.GetIndex()]) {
			auto *op = region0.ops[up.GetIndex()];
			if (op->type == LogicalOperatorType::LOGICAL_PROJECTION) {
				path.push_back(&op->Cast<LogicalProjection>());
			}
		}
		auto &common = preds.common[j];
		for (auto &conjunct : preds.at[0][j]) {
			if (!common.count(conjunct.text)) {
				continue;
			}
			if (region0.ops[j]->type == LogicalOperatorType::LOGICAL_GET) {
				p.kept_filters[j].emplace_back(conjunct.entry, std::move(conjunct.raw));
			} else {
				p.common_conjuncts[j].push_back(conjunct.expr->Copy());
			}
		}
		vector<unique_ptr<Expression>> per_block;
		bool every_block_differs = true;
		for (idx_t i = 0; i < n; i++) {
			vector<unique_ptr<Expression>> residual;
			for (auto &conjunct : preds.at[i][j]) {
				if (!common.count(conjunct.text)) {
					residual.push_back(rebind[i]->Rewrite(*conjunct.expr));
				}
			}
			every_block_differs = every_block_differs && !residual.empty();
			for (auto &part : residual) {
				compensation_parts[i].push_back(p.lifter.Lift(part->Copy(), path));
			}
			per_block.push_back(AndOf(std::move(residual)));
		}
		// When one block's residual is empty, the OR is true: nothing is put at this position.
		if (every_block_differs) {
			p.ors[j] = OrOf(std::move(per_block));
		}
	}
	for (idx_t i = 0; i < n; i++) {
		p.compensation.push_back(AndOf(std::move(compensation_parts[i])));
	}
}

//! Rule 6, read ahead: every block's calls over the cover, each with its compensation predicate ANDed into its FILTER,
//! and a grouped block's presence count, `count_star() FILTER (WHERE K_i)`. CoverAggregate keeps each once.
void CoverCalls(ClientContext &context, Prepared &p, const std::vector<unique_ptr<Rebinder>> &rebind) {
	for (idx_t i = 0; i < p.regions.size(); i++) {
		std::vector<unique_ptr<Expression>> calls;
		for (auto &call : p.group->blocks[i]->Cast<LogicalAggregate>().expressions) {
			auto rewritten = rebind[i]->Rewrite(*call);
			if (rewritten->GetExpressionClass() != ExpressionClass::BOUND_AGGREGATE) {
				throw ShareRefusal("an aggregate expression that is not a call");
			}
			if (p.compensation[i]) {
				auto &aggregate = rewritten->Cast<BoundAggregateExpression>();
				vector<unique_ptr<Expression>> filter;
				if (aggregate.GetFilter()) {
					filter.push_back(std::move(aggregate.GetFilterMutable()));
				}
				filter.push_back(p.compensation[i]->Copy());
				aggregate.GetFilterMutable() = AndOf(std::move(filter));
			}
			calls.push_back(std::move(rewritten));
		}
		p.calls.push_back(std::move(calls));
		unique_ptr<Expression> presence;
		if (p.grouped && p.compensation[i]) {
			auto count_star = GetBuiltinAggregateFunction(context, CountStarFun::Name, {});
			presence = FunctionBinder(context).BindAggregateFunction(std::move(count_star), {},
			                                                         p.compensation[i]->Copy(),
			                                                         AggregateType::NON_DISTINCT);
		}
		p.presence.push_back(std::move(presence));
	}
}

//! Rule 7: each SPJ block's outputs, as the cover's bindings.
void Outputs(Prepared &p, const std::vector<unique_ptr<Rebinder>> &rebind) {
	for (idx_t i = 0; i < p.regions.size(); i++) {
		std::vector<ColumnBinding> outputs;
		for (auto &binding : p.old_bindings[i]) {
			outputs.push_back(rebind[i]->Map(binding));
		}
		p.outputs.push_back(std::move(outputs));
	}
}

//! Rules 1 to 7 and 10's reads, read-only: answers nullptr, plan B untouched, when a rule cannot be met.
unique_ptr<Prepared> Prepare(ClientContext &context, unique_ptr<LogicalOperator> &root, const ShareGroup &group) {
	auto p = make_uniq<Prepared>();
	p->group = &group;
	try {
		Regions(*p);
		Slots(root, *p);
		ReadEstimates(context, *p);
		auto preds = CommonAndResidual(*p);
		auto cover_columns = UnionColumns(*p);
		std::vector<unique_ptr<Rebinder>> rebind;
		for (auto *block : group.blocks) {
			rebind.push_back(make_uniq<Rebinder>(*block, *group.blocks[0], cover_columns));
		}
		CoverPredicates(*p, preds, rebind);
		if (p->aggregate) {
			CoverCalls(context, *p, rebind);
		} else {
			Outputs(*p, rebind);
		}
	} catch (ShareRefusal &) {
		return nullptr;
	}
	return p;
}

//! Where `binding` is among `bindings`.
idx_t PositionOf(const vector<ColumnBinding> &bindings, const ColumnBinding &binding) {
	for (idx_t i = 0; i < bindings.size(); i++) {
		if (bindings[i] == binding) {
			return i;
		}
	}
	throw std::logic_error("shared scans: a binding the cover does not answer");
}

//! Rule 4: block 0 leaves its slot (Compensation fills it again) and is the cover's base.
unique_ptr<LogicalOperator> DetachSlot(unique_ptr<LogicalOperator> &slot) {
	return std::move(slot);
}

//! Rule 4 applied to block 0, then rule 10's estimates: the column union, the gets' table filters and the filters'
//! conjuncts cut to the common ones, the ORs, the lifted columns, a filter left with nothing removed. Correction 2: a
//! multi-column filter (and an optional one) is a pruning copy of a predicate the filter above holds; block 0's would
//! skip row groups another block reads, so the cover's gets hold none, losing only pruning.
void CoverBase(unique_ptr<LogicalOperator> &cover, Prepared &p) {
	auto &region0 = p.regions[0].ops;
	for (auto &entry : p.appended_columns) {
		for (auto column : entry.second) {
			entry.first->AddColumnId(column);
		}
	}
	for (idx_t j = 0; j < region0.size(); j++) {
		if (region0[j]->type == LogicalOperatorType::LOGICAL_GET) {
			TableFilterSet kept;
			for (auto &entry : p.kept_filters[j]) {
				kept.PushFilter(entry.first, make_uniq<ExpressionFilter>(std::move(entry.second)));
			}
			region0[j]->Cast<LogicalGet>().table_filters = std::move(kept);
		} else if (region0[j]->type == LogicalOperatorType::LOGICAL_FILTER) {
			region0[j]->expressions = std::move(p.common_conjuncts[j]);
		}
		region0[j]->SetEstimatedCardinality(p.cover_estimates[j]);
	}
	for (auto &entry : p.ors) {
		auto j = entry.first;
		if (region0[j]->type == LogicalOperatorType::LOGICAL_FILTER) {
			region0[j]->expressions.push_back(std::move(entry.second));
			continue;
		}
		// An OR over a get answers at most what the get's position answers.
		auto slot = SlotOf(cover, region0[j]);
		auto filter = make_uniq<LogicalFilter>(std::move(entry.second));
		filter->SetEstimatedCardinality(p.cover_estimates[j]);
		filter->children.push_back(std::move(*slot));
		*slot = std::move(filter);
	}
	p.lifter.Apply();
	for (auto *op : region0) {
		if (op->type == LogicalOperatorType::LOGICAL_FILTER && op->expressions.empty()) {
			auto slot = SlotOf(cover, op);
			auto input = std::move((*slot)->children[0]);
			*slot = std::move(input);
		}
	}
}

//! Where each block's columns are in the cover aggregate: its calls' positions among the aggregate's expressions, and
//! its presence count's.
struct CallPositions {
	std::vector<std::vector<idx_t>> calls;
	std::vector<optional_idx> presence;
};

//! Rule 6: the cover aggregate's calls, every block's, each kept once by its canonical text under the cover's input
//! (correction 1: read under the cover's input, once the column union and the predicates are applied).
CallPositions CoverAggregate(LogicalAggregate &aggregate, Prepared &p) {
	CallPositions out;
	vector<unique_ptr<Expression>> expressions;
	std::map<std::string, idx_t> kept;
	auto keep = [&](unique_ptr<Expression> call) -> idx_t {
		auto text = CanonicalExpression(*call, *aggregate.children[0]);
		auto found = kept.find(text);
		if (found != kept.end()) {
			return found->second;
		}
		expressions.push_back(std::move(call));
		kept.emplace(text, expressions.size() - 1);
		return expressions.size() - 1;
	};
	for (idx_t i = 0; i < p.calls.size(); i++) {
		out.calls.emplace_back();
		for (auto &call : p.calls[i]) {
			out.calls[i].push_back(keep(std::move(call)));
		}
		out.presence.push_back(p.presence[i] ? optional_idx(keep(std::move(p.presence[i]))) : optional_idx());
	}
	aggregate.expressions = std::move(expressions);
	return out;
}

//! The cover as its compensations read it: the CTE's index, columns and estimate, and, for each column, the binding of
//! the cover's operators it reads (the projection over the cover reads `bindings[c]` as its column c).
struct CoverShape {
	TableIndex cte_index;
	vector<LogicalType> types;
	vector<Identifier> names;
	vector<ColumnBinding> bindings;
	idx_t estimate = 0;
	LogicalAggregate *aggregate = nullptr;
	CallPositions positions;
};

//! Rule 9: block i's compensation, over a fresh reference of the cover's CTE (D3: it answers the block's columns, in
//! order). Grouped with a compensation predicate: the groups having a row of the block's own (presence > 0), then the
//! groups and its calls; ungrouped: its calls; SPJ: the rows of its own (K_i), then its outputs.
unique_ptr<LogicalOperator> Compensation(Binder &binder, Prepared &p, const CoverShape &cover, idx_t i) {
	auto ref = make_uniq<LogicalCTERef>(binder.GenerateTableIndex(), cover.cte_index, cover.types, cover.names);
	ref->SetEstimatedCardinality(cover.estimate);
	auto ref_index = ref->table_index;
	auto column = [&](const ColumnBinding &binding) {
		auto position = PositionOf(cover.bindings, binding);
		return make_uniq<BoundColumnRefExpression>(cover.types[position],
		                                           ColumnBinding(ref_index, ProjectionIndex(position)));
	};
	unique_ptr<LogicalOperator> below = std::move(ref);
	auto filter_by = [&](unique_ptr<Expression> predicate) {
		auto filter = make_uniq<LogicalFilter>(std::move(predicate));
		filter->children.push_back(std::move(below));
		filter->SetEstimatedCardinality(p.block_estimates[i]);
		below = std::move(filter);
	};
	vector<unique_ptr<Expression>> select;
	if (cover.aggregate) {
		auto &aggregate = *cover.aggregate;
		auto calls = [&](idx_t at) { return ColumnBinding(aggregate.aggregate_index, ProjectionIndex(at)); };
		if (cover.positions.presence[i].IsValid()) {
			filter_by(BoundComparisonExpression::Create(ExpressionType::COMPARE_GREATERTHAN,
			                                            column(calls(cover.positions.presence[i].GetIndex())),
			                                            make_uniq<BoundConstantExpression>(Value::BIGINT(0))));
		}
		for (idx_t g = 0; g < aggregate.groups.size(); g++) {
			select.push_back(column(ColumnBinding(aggregate.group_index, ProjectionIndex(g))));
		}
		for (auto at : cover.positions.calls[i]) {
			select.push_back(column(calls(at)));
		}
	} else {
		if (p.compensation[i]) {
			filter_by(Rebound(*p.compensation[i], [&](const BoundColumnRefExpression &ref_expr) {
				return ColumnBinding(ref_index, ProjectionIndex(PositionOf(cover.bindings, ref_expr.Binding())));
			}));
		}
		for (auto &binding : p.outputs[i]) {
			select.push_back(column(binding));
		}
	}
	auto projection = make_uniq<LogicalProjection>(binder.GenerateTableIndex(), std::move(select));
	projection->children.push_back(std::move(below));
	projection->SetEstimatedCardinality(p.block_estimates[i]);
	projection->ResolveOperatorTypes();
	return std::move(projection);
}

//! What one group's application built.
struct Built {
	//! The group's place in plan B's (and plan A's) groups.
	idx_t group = 0;
	TableIndex cte_index;
	idx_t width = 0;
	unique_ptr<LogicalOperator> cover;
	//! The cover's top once `cover` moved into its CTE.
	LogicalOperator *cover_top = nullptr;
	//! In block order.
	std::vector<LogicalOperator *> replacements;
};

//! Rules 4 to 10 applied to plan B: block 0 leaves its slot and becomes the cover, every block's slot takes its
//! compensation over a reference of the cover's CTE (rule 8), and the blocks' parents read the compensations' columns.
Built Apply(Binder &binder, unique_ptr<LogicalOperator> &root, Prepared &p) {
	Built built;
	auto cover = DetachSlot(*p.slots[0]);
	CoverBase(cover, p);
	CoverShape shape;
	if (p.aggregate) {
		shape.aggregate = &cover->Cast<LogicalAggregate>();
		shape.positions = CoverAggregate(*shape.aggregate, p);
	}
	// Rule 8: the CTE. Its references answer what the cover's top answers, once CoverBase removed a filter left empty,
	// and read it by position. A projection over the cover fixes the order its columns have here, as DuckDB's binder
	// ends every CTE definition with one: a later pass moves a join's columns (BUILD_SIDE_PROBE_SIDE swaps its
	// children, each column keeping its binding), never a projection's.
	cover->ResolveOperatorTypes();
	shape.bindings = cover->GetColumnBindings();
	shape.estimate = cover->estimated_cardinality;
	vector<unique_ptr<Expression>> columns;
	for (idx_t c = 0; c < shape.bindings.size(); c++) {
		columns.push_back(make_uniq<BoundColumnRefExpression>(cover->types[c], shape.bindings[c]));
	}
	auto pinned = make_uniq<LogicalProjection>(binder.GenerateTableIndex(), std::move(columns));
	pinned->SetEstimatedCardinality(shape.estimate);
	pinned->children.push_back(std::move(cover));
	pinned->ResolveOperatorTypes();
	cover = std::move(pinned);
	shape.cte_index = binder.GenerateTableIndex();
	shape.types = cover->types;
	for (idx_t c = 0; c < shape.types.size(); c++) {
		shape.names.emplace_back(Identifier("c" + std::to_string(c)));
	}
	ColumnBindingReplacer replacer;
	for (idx_t i = 0; i < p.slots.size(); i++) {
		auto compensation = Compensation(binder, p, shape, i);
		auto new_bindings = compensation->GetColumnBindings();
		if (new_bindings.size() != p.old_bindings[i].size()) {
			throw std::logic_error("shared scans: a compensation of another width than its block");
		}
		for (idx_t k = 0; k < new_bindings.size(); k++) {
			replacer.replacement_bindings.emplace_back(p.old_bindings[i][k], new_bindings[k]);
		}
		built.replacements.push_back(compensation.get());
		*p.slots[i] = std::move(compensation);
	}
	replacer.VisitOperator(*root);
	built.cte_index = shape.cte_index;
	built.width = shape.types.size();
	built.cover_top = cover.get();
	built.cover = std::move(cover);
	return built;
}

//! The CTE references of `cte_index` under `op`.
void RefsOf(LogicalOperator &op, TableIndex cte_index, std::vector<LogicalCTERef *> &out) {
	if (op.type == LogicalOperatorType::LOGICAL_CTE_REF && op.Cast<LogicalCTERef>().cte_index == cte_index) {
		out.push_back(&op.Cast<LogicalCTERef>());
	}
	for (auto &child : op.children) {
		RefsOf(*child, cte_index, out);
	}
}

//! Whether plan B's groups are plan A's: the same skeletons, block counts and `identical`, in the same order.
bool SameGroups(const std::vector<ShareGroup> &b, const std::vector<ShareGroup> &a) {
	if (b.size() != a.size()) {
		return false;
	}
	for (idx_t g = 0; g < a.size(); g++) {
		if (b[g].skeleton != a[g].skeleton || b[g].blocks.size() != a[g].blocks.size() ||
		    b[g].identical != a[g].identical) {
			return false;
		}
	}
	return true;
}

//! Whether plan B's gets are plan A's, each index shifted by `offset`, each scanning what A's scans.
//! One offset holds for every get when plan B draws from the shared table index counter exactly as plan A did, in the
//! same order, from the start of its bind to the hook: the same statement bound, decorrelated and optimized the same
//! way. Nothing else draws from facts.binder in between: plan A's hooks only read its plan, and FunctionFacts
//! evaluates through the client context, never a binder.
bool SameGets(const std::map<idx_t, ScanOf> &b, const std::map<idx_t, ScanOf> &a, idx_t offset) {
	if (b.size() != a.size()) {
		return false;
	}
	for (auto &entry : a) {
		auto found = b.find(entry.first + offset);
		if (found == b.end() || !(found->second == entry.second)) {
			return false;
		}
	}
	return true;
}

//! Whether plan B's block i of a group is plan A's block i: the same table references of the statement (its gets,
//! shifted by `offset`) and the same FULL signature (each `?` token read alike). Place alone does not pair them: with
//! consumers of one type, a block order of plan B's own would splice one block's compensation at another's slot.
bool SameBlocks(const ShareGroup &b, const ShareGroup &a, idx_t offset) {
	for (idx_t i = 0; i < a.blocks.size(); i++) {
		if (b.gets[i].size() != a.gets[i].size() || b.fulls[i] != a.fulls[i]) {
			return false;
		}
		for (idx_t k = 0; k < a.gets[i].size(); k++) {
			if (b.gets[i][k] != a.gets[i][k] + offset) {
				return false;
			}
		}
	}
	return true;
}

//! Where each of `before`'s bindings is among `after`'s, when `after` holds exactly `before`'s bindings, each once:
//! BUILD_SIDE_PROBE_SIDE swapping a join's children moves its columns, each keeping its binding. False otherwise (a
//! block no longer in the plan where its order was recorded, or a column a later pass renumbered or dropped).
bool PlacesOf(const vector<ColumnBinding> &before, const vector<ColumnBinding> &after, std::vector<idx_t> &places) {
	places.clear();
	if (before.empty() || before.size() != after.size()) {
		return false;
	}
	std::vector<bool> taken(after.size(), false);
	for (auto &binding : before) {
		idx_t at = 0;
		while (at < after.size() && (taken[at] || !(after[at] == binding))) {
			at++;
		}
		if (at == after.size()) {
			return false;
		}
		taken[at] = true;
		places.push_back(at);
	}
	return true;
}

//! Puts the compensation at `slot` (in plan B) in its block's final column order: its column j moves to `places[j]`,
//! under a fresh table index. Plan B answers as before: a projection put over it under its former index answers its
//! columns in their former order, so every operator above reads what it read, a projection map's positions included.
void Reorder(Binder &binder, unique_ptr<LogicalOperator> &slot, const std::vector<idx_t> &places) {
	auto &projection = slot->Cast<LogicalProjection>();
	auto former_index = projection.table_index;
	vector<unique_ptr<Expression>> moved(places.size());
	for (idx_t j = 0; j < places.size(); j++) {
		moved[places[j]] = std::move(projection.expressions[j]);
	}
	projection.expressions = std::move(moved);
	projection.table_index = binder.GenerateTableIndex();
	projection.ResolveOperatorTypes();
	vector<unique_ptr<Expression>> former;
	for (idx_t j = 0; j < places.size(); j++) {
		former.push_back(make_uniq<BoundColumnRefExpression>(
		    projection.types[places[j]], ColumnBinding(projection.table_index, ProjectionIndex(places[j]))));
	}
	auto restore = make_uniq<LogicalProjection>(former_index, std::move(former));
	restore->SetEstimatedCardinality(projection.estimated_cardinality);
	restore->children.push_back(std::move(slot));
	restore->ResolveOperatorTypes();
	slot = std::move(restore);
}

constexpr const char *kShareCtePrefix = "qod_share_";

void PlanSharesOnce(ClientContext &context, const std::string &sql, FactsPlan &facts,
                    const std::vector<ShareGroup> &groups, const std::map<idx_t, ScanOf> &gets) {
	Parser parser(context);
	parser.ParseQuery(sql);
	// A child binder of plan A's: it shares its table index counter (Binder::Binder shares the parent's
	// GlobalBinderState, and Binder::GenerateTableIndex, its one reader, takes the next value), so no index of plan B
	// is one of plan A's. Plan A's binder is a root binder (PlanForFacts), its counter started at 0; plan B's first
	// index is this probe's plus one. Binding the same statement the same way then gives every table reference of
	// plan B plan A's index plus `offset`, and no pass before the hook rewrites a get's index (late materialization,
	// which does, runs after it). SameGets and SameBlocks check that rather than assume it.
	auto binder = Binder::CreateBinder(context, facts.binder.get());
	auto offset = binder->GenerateTableIndex().index + 1;
	auto bound = binder->Bind(*parser.statements[0]);
	auto plan = std::move(bound.plan);
	RecursiveDependentJoinPlanner::Plan(*binder, plan);
	plan = FlattenDependentJoins::DecorrelateIndependent(*binder, std::move(plan));
	std::vector<Built> built;
	plan = OptimizeForFacts(*binder, context, std::move(plan), [](LogicalOperator &) {},
	                        [&](unique_ptr<LogicalOperator> &root) {
		                        auto here = FindShareGroups(context, *root);
		                        if (!SameGroups(here, groups) || !SameGets(PlanGets(*root), gets, offset)) {
			                        return;
		                        }
		                        // Every estimate is read before anything moves (correction 4): the statement's,
		                        // then each group's.
		                        auto root_estimate = root->EstimateCardinality(context);
		                        std::vector<unique_ptr<Prepared>> prepared;
		                        for (idx_t g = 0; g < here.size(); g++) {
			                        prepared.push_back(SameBlocks(here[g], groups[g], offset)
			                                               ? Prepare(context, root, here[g])
			                                               : nullptr);
		                        }
		                        for (idx_t g = 0; g < here.size(); g++) {
			                        if (!prepared[g]) {
				                        continue;
			                        }
			                        auto one = Apply(*binder, root, *prepared[g]);
			                        one.group = g;
			                        root = make_uniq<LogicalMaterializedCTE>(
			                            Identifier(kShareCtePrefix + std::to_string(built.size())), one.cte_index,
			                            one.width, std::move(one.cover), std::move(root),
			                            CTEMaterialize::CTE_MATERIALIZE_ALWAYS);
			                        root->SetEstimatedCardinality(root_estimate);
			                        built.push_back(std::move(one));
		                        }
	                        },
	                        // A compensation's top is a projection, whose columns no pass moves.
	                        [](LogicalOperator &) {});
	if (built.empty()) {
		return;
	}
	plan->ResolveOperatorTypes();
	// The covers as the passes after the hook left them: the wrapper chain at the root, outermost the last built.
	// UNUSED_COLUMNS may put a projection over a cover (its CTE's pruned columns).
	std::vector<LogicalOperator *> covers;
	for (auto *op = plan.get();
	     op->type == LogicalOperatorType::LOGICAL_MATERIALIZED_CTE &&
	     op->Cast<LogicalMaterializedCTE>().ctename.GetIdentifierName().rfind(kShareCtePrefix, 0) == 0;
	     op = op->children[1].get()) {
		covers.insert(covers.begin(), op->children[0].get());
	}
	if (covers.size() != built.size()) {
		return; // a pass rewrote the chain: no share
	}
	// The final plan A's CTE definitions. FindShareGroups refuses a definition where it runs, but a later pass can make
	// a block found below a definition's root that root (LIMIT_PUSHDOWN puts a constant limit under the projection
	// above it): a consumer that is one drops its share.
	std::set<const LogicalOperator *> definitions;
	std::function<void(LogicalOperator &)> find_definitions = [&](LogicalOperator &op) {
		if (op.type == LogicalOperatorType::LOGICAL_MATERIALIZED_CTE) {
			definitions.insert(op.children[0].get());
		}
		for (auto &child : op.children) {
			find_definitions(*child);
		}
	};
	find_definitions(*facts.plan);
	bool reordered = false;
	for (idx_t b = 0; b < built.size(); b++) {
		auto &one = built[b];
		auto &group = groups[one.group];
		// Every reference reads the cover's columns as the cover answers them (a pass that changed the cover's width
		// without its references' drops the share). The cover's top is still a projection, Apply's or the one
		// UNUSED_COLUMNS puts over it to prune it, so its columns are in the order its references read.
		std::vector<LogicalCTERef *> refs;
		RefsOf(*plan, one.cte_index, refs);
		bool keep = covers[b]->type == LogicalOperatorType::LOGICAL_PROJECTION &&
		            Reaches(*covers[b], one.cover_top) && refs.size() == group.blocks.size() &&
		            group.before_build_side.size() == group.blocks.size();
		for (auto *ref : refs) {
			keep = keep && ref->chunk_types == covers[b]->types;
		}
		SharePlan share;
		share.cte_index = one.cte_index;
		share.cover = covers[b];
		for (idx_t i = 0; keep && i < group.blocks.size(); i++) {
			auto *block = group.blocks[i];
			auto *replacement = one.replacements[i];
			keep = Reaches(*facts.plan, block) && !definitions.count(block) && Reaches(*plan, replacement) &&
			       replacement->type == LogicalOperatorType::LOGICAL_PROJECTION;
			// The compensation answers its block's columns in the order they had before BUILD_SIDE_PROBE_SIDE (each
			// cut by UNUSED_COLUMNS to what is read above it); the block's own may have moved since. Each column is
			// paired with its place among the block's final columns, and every place is taken once, or no share.
			std::vector<idx_t> places;
			keep = keep && PlacesOf(group.before_build_side[i], block->GetColumnBindings(), places) &&
			       replacement->GetColumnBindings().size() == places.size() &&
			       replacement->types.size() == places.size() && block->types.size() == places.size();
			for (idx_t j = 0; keep && j < places.size(); j++) {
				keep = replacement->types[j] == block->types[places[j]];
			}
			share.consumers.push_back({block, replacement, std::move(places)});
		}
		if (!keep) {
			continue;
		}
		for (auto &consumer : share.consumers) {
			bool moved = false;
			for (idx_t j = 0; j < consumer.places.size(); j++) {
				moved = moved || consumer.places[j] != j;
			}
			if (moved) {
				Reorder(*binder, *SlotOf(plan, consumer.replacement), consumer.places);
				reordered = true;
			}
		}
		facts.shares.push_back(std::move(share));
	}
	if (reordered) {
		plan->ResolveOperatorTypes();
	}
	if (!facts.shares.empty()) {
		facts.shared_binder = std::move(binder);
		facts.shared_plan = std::move(plan);
	}
}

} // namespace

void PlanShares(ClientContext &context, const std::string &sql, FactsPlan &facts, const std::vector<ShareGroup> &groups,
                const std::map<idx_t, ScanOf> &gets) {
	try {
		PlanSharesOnce(context, sql, facts, groups, gets);
	} catch (std::exception &error) {
		// Plan B is planned again from the statement plan A came from: what fails there costs the shares, never plan
		// A's facts. An interrupt, a fatal error, running out of memory, an internal error (a fault of the rewrite, or a
		// later pass's over it) and anything that is not DuckDB's are not plan B's to answer: thrown on, as Refusable
		// (facts_plan.cpp) and IsPlanFailure (plan_write.cpp) do.
		ErrorData data(error);
		auto type = data.Type();
		if (!dynamic_cast<Exception *>(&error) || type == ExceptionType::INTERRUPT || type == ExceptionType::FATAL ||
		    type == ExceptionType::OUT_OF_MEMORY || type == ExceptionType::INTERNAL) {
			throw;
		}
		facts.shares.clear();
		facts.shared_binder.reset();
		facts.shared_plan.reset();
	}
}

namespace {

//! The slot of the plan at `root` that holds `target`: the child pointer of the operator above it. One walk for both
//! halves of a splice, the block's slot in plan A and the compensation's in plan B (a slot a splice emptied is
//! skipped). A plan's root holds no slot (its owner is the plan); a target outside the plan has none either.
unique_ptr<LogicalOperator> &SlotOf(LogicalOperator &root, const LogicalOperator *target) {
	if (&root == target) {
		throw StageRefusal("unrenderable", "a shared block at the root");
	}
	std::function<unique_ptr<LogicalOperator> *(LogicalOperator &)> find =
	    [&](LogicalOperator &op) -> unique_ptr<LogicalOperator> * {
		for (auto &child : op.children) {
			if (!child) {
				continue;
			}
			if (child.get() == target) {
				return &child;
			}
			if (auto found = find(*child)) {
				return found;
			}
		}
		return nullptr;
	};
	auto found = find(root);
	if (!found) {
		throw StageRefusal("unrenderable", "a shared block outside its plan");
	}
	return *found;
}

} // namespace

void ApplyShares(FactsPlan &facts, const FactsIds &ids, const std::vector<int64_t> &shared) {
	// Every id is checked before anything moves.
	for (auto id : shared) {
		if (id < 0 || static_cast<size_t>(id) >= ids.shares.size() ||
		    ids.shares[static_cast<size_t>(id)] >= facts.shares.size() || !facts.plan || !facts.shared_plan) {
			throw StageRefusal("bad stage graph", "shared");
		}
	}
	for (auto id : shared) {
		auto &share = facts.shares[ids.shares[static_cast<size_t>(id)]];
		for (auto &consumer : share.consumers) {
			auto &block_slot = SlotOf(*facts.plan, consumer.op);
			auto &replacement_slot = SlotOf(*facts.shared_plan, consumer.replacement);
			auto old_bindings = block_slot->GetColumnBindings();
			auto new_bindings = replacement_slot->GetColumnBindings();
			// PlanShares put each compensation's columns in its block's final order, one column per place of the block
			// (PlacesOf), each of the block's type, and dropped a share where it could not: the pairing is by position.
			// The writer planned these facts the same way, so only the width and types are checked again here.
			if (old_bindings.size() != new_bindings.size() || block_slot->types != replacement_slot->types) {
				throw StageRefusal("unrenderable", "a compensation of another shape than its block");
			}
			auto block = std::move(block_slot);
			block_slot = std::move(replacement_slot);
			// The compensation reads the cover through its reference, never one of the block's columns: rewriting the
			// whole plan touches only the operators that read the block.
			ColumnBindingReplacer replacer;
			replacer.AddReplacements(old_bindings, new_bindings);
			replacer.VisitOperator(*facts.plan);
			facts.detached.push_back(std::move(block));
		}
	}
	if (!shared.empty()) {
		facts.plan->ResolveOperatorTypes();
	}
}

} // namespace qod
