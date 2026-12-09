#include "shared_scans.hpp"

#include "facts_expressions.hpp"
#include "share_signature.hpp"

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

} // namespace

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

	std::map<std::string, std::vector<LogicalOperator *>> by_skeleton;
	std::vector<std::string> order;
	for (auto *block : blocks) {
		if (HoldsForbidden(*block)) {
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
	auto inside = [](LogicalOperator *outer, LogicalOperator *inner) {
		std::function<bool(LogicalOperator &)> find = [&](LogicalOperator &op) {
			if (&op == inner) {
				return true;
			}
			for (auto &child : op.children) {
				if (find(*child)) {
					return true;
				}
			}
			return false;
		};
		return find(*outer);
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
					clashes = clashes || inside(a, b) || inside(b, a);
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
	return kept;
}


// ---------------------------------------------------------------------------------------------------------------
// Covers and compensations (plan B). Shared scans design, "Cover (on plan B)": the rules are numbered as there.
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

//! A predicate conjunct of a block, at one region operator.
struct Conjunct {
	//! Over the block's bindings (a get's table filter: over the get's column binding).
	unique_ptr<Expression> expr;
	//! CanonicalExpression under the block (correction 1: the block overload, so a get's column prints as the table's
	//! own column, whatever position it has in the get's column ids).
	std::string text;
	//! A get's table filter: the filter's key, a position of the get's column ids (TableFilterSet), and the conjunct as
	//! the filter holds it (its column a BoundReference), which the cover's get keeps when the conjunct is common.
	ProjectionIndex entry;
	unique_ptr<Expression> raw;
};

//! The predicate conjuncts at one region operator of `block`: a get's table filters or a filter's expressions.
//! A get's filter key is a position of its column ids, so the column is `#get.table_index.<key>`, typed as the column
//! the get reads there (LogicalGet::GetColumnBindings, no projection ids yet: checked by Prepare). An optional filter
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
			auto at = entry.GetIndex();
			if (!filter.column_indexes.empty() || !at.IsValid() || at.GetIndex() >= ids.size()) {
				throw ShareRefusal("a table filter on no column the get reads");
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

void CollectGets(LogicalOperator &op, std::map<idx_t, LogicalGet *> &out) {
	if (op.type == LogicalOperatorType::LOGICAL_GET) {
		out[op.Cast<LogicalGet>().table_index.index] = &op.Cast<LogicalGet>();
	}
	for (auto &child : op.children) {
		CollectGets(*child, out);
	}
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
		auto out = expr.Copy();
		std::function<void(unique_ptr<Expression> &)> walk = [&](unique_ptr<Expression> &e) {
			if (e->GetExpressionClass() == ExpressionClass::BOUND_LAMBDA ||
			    e->GetExpressionClass() == ExpressionClass::BOUND_SUBQUERY) {
				throw ShareRefusal("an expression whose references the rebinder does not walk");
			}
			if (e->GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF) {
				auto &ref = e->Cast<BoundColumnRefExpression>();
				if (ref.Depth() != 0) {
					throw ShareRefusal("a correlated reference");
				}
				ref.BindingMutable() = Map(ref.Binding());
			}
			ExpressionIterator::EnumerateChildren(*e, walk);
		};
		walk(out);
		return out;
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
			std::function<void(unique_ptr<Expression> &)> walk = [&](unique_ptr<Expression> &e) {
				if (e->GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF) {
					auto &ref = e->Cast<BoundColumnRefExpression>();
					auto at = Find(*projection, ref.Binding(), ref.GetReturnType());
					ref.BindingMutable() = ColumnBinding(projection->table_index, ProjectionIndex(at));
				}
				ExpressionIterator::EnumerateChildren(*e, walk);
			};
			walk(expr);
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
	//! Rule 4: block 0's region gets' column union (the table's own columns to append), the table filters each keeps
	//! (key, conjunct as the filter holds it), the conjuncts each filter keeps, and the OR put at a position.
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

//! Rules 1 to 7 and 10, read-only: answers nullptr, plan B untouched, when a rule cannot be met.
unique_ptr<Prepared> Prepare(ClientContext &context, unique_ptr<LogicalOperator> &root, const ShareGroup &group) {
	auto out = make_uniq<Prepared>();
	auto &p = *out;
	p.group = &group;
	auto &blocks = group.blocks;
	auto n = blocks.size();
	try {
		// Rule 1: regions, of equal length and operator types (the skeletons are equal). Every binding below the top
		// is read as the operator answers it: no projection map, no projection ids, no input operator under a get.
		for (auto *block : blocks) {
			p.regions.push_back(RegionOf(*block));
		}
		auto &region0 = p.regions[0];
		auto width = region0.ops.size();
		for (auto &region : p.regions) {
			if (region.ops.size() != width) {
				throw ShareRefusal("regions of other lengths");
			}
			for (idx_t j = 0; j < width; j++) {
				auto &op = *region.ops[j];
				if (op.type != region0.ops[j]->type || op.HasProjectionMap() ||
				    (op.type == LogicalOperatorType::LOGICAL_GET &&
				     (!op.Cast<LogicalGet>().projection_ids.empty() || !op.children.empty()))) {
					throw ShareRefusal("a region operator the builder does not read");
				}
			}
		}
		p.aggregate = blocks[0]->type == LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY;
		p.grouped = p.aggregate && !blocks[0]->Cast<LogicalAggregate>().groups.empty();

		// Each block's slot in plan B; a block that is plan B's root is never one of several.
		for (auto *block : blocks) {
			auto slot = SlotOf(root, block);
			if (!slot || slot == &root) {
				throw ShareRefusal("a block with no slot of its own");
			}
			p.slots.push_back(slot);
			p.old_bindings.push_back(block->GetColumnBindings());
		}

		// Rule 10 and the compensations' estimates, read before anything is rewritten (correction 4). A cover
		// operator answers at most the sum of the blocks' rows at its place; a get at most its table, an ungrouped
		// aggregate one row.
		p.cover_estimates.assign(width, 0);
		for (idx_t i = 0; i < n; i++) {
			for (idx_t j = 0; j < width; j++) {
				p.cover_estimates[j] += p.regions[i].ops[j]->EstimateCardinality(context);
			}
			p.block_estimates.push_back(blocks[i]->EstimateCardinality(context));
		}
		for (idx_t j = 0; j < width; j++) {
			auto &op = *region0.ops[j];
			if (op.type == LogicalOperatorType::LOGICAL_GET) {
				p.cover_estimates[j] =
				    std::min(p.cover_estimates[j], op.Cast<LogicalGet>().EstimateSourceCardinality(context));
			} else if (j == 0 && p.aggregate && !p.grouped) {
				p.cover_estimates[j] = 1;
			}
		}

		// Rule 2: the conjuncts at each position, common to every block or residual to one.
		std::vector<std::vector<vector<Conjunct>>> preds(n);
		for (idx_t i = 0; i < n; i++) {
			for (idx_t j = 0; j < width; j++) {
				preds[i].push_back(PredicatesAt(*p.regions[i].ops[j], *blocks[i]));
			}
		}
		std::vector<std::set<std::string>> common(width);
		for (idx_t j = 0; j < width; j++) {
			for (auto &conjunct : preds[0][j]) {
				common[j].insert(conjunct.text);
			}
			for (idx_t i = 1; i < n; i++) {
				std::set<std::string> here;
				for (auto &conjunct : preds[i][j]) {
					if (common[j].count(conjunct.text)) {
						here.insert(conjunct.text);
					}
				}
				common[j] = std::move(here);
			}
		}

		// Rule 4, column union: every table column a block's get reads at a position, block 0's get reads too
		// (appended, so block 0's own positions stay). What the cover's gets read once it is applied.
		std::map<LogicalGet *, std::vector<column_t>> reads;
		std::map<idx_t, std::vector<column_t>> cover_columns;
		{
			std::map<idx_t, LogicalGet *> gets;
			CollectGets(*blocks[0], gets);
			for (auto &entry : gets) {
				for (auto &id : entry.second->GetColumnIds()) {
					cover_columns[entry.first].push_back(id.GetPrimaryIndex());
				}
			}
		}
		for (idx_t j = 0; j < width; j++) {
			if (region0.ops[j]->type != LogicalOperatorType::LOGICAL_GET) {
				continue;
			}
			auto &get0 = region0.ops[j]->Cast<LogicalGet>();
			auto &columns = cover_columns[get0.table_index.index];
			for (idx_t i = 1; i < n; i++) {
				for (auto &id : p.regions[i].ops[j]->Cast<LogicalGet>().GetColumnIds()) {
					if (std::find(columns.begin(), columns.end(), id.GetPrimaryIndex()) == columns.end()) {
						columns.push_back(id.GetPrimaryIndex());
						p.appended_columns[&get0].push_back(id.GetPrimaryIndex());
					}
				}
			}
		}
		std::vector<unique_ptr<Rebinder>> rebind;
		for (idx_t i = 0; i < n; i++) {
			rebind.push_back(make_uniq<Rebinder>(*blocks[i], *blocks[0], cover_columns));
		}

		// Rule 3 (as the design states it: the cover outputs every column a compensation predicate reads): a
		// residual under a projection of the region is lifted through it, the projection outputting the columns
		// the residual reads. The projections from each position up to the top, lowest first; an aggregate's own
		// calls read its input, so an aggregate top is not on a path.
		std::vector<std::vector<LogicalProjection *>> paths(width);
		for (idx_t j = 0; j < width; j++) {
			for (auto up = region0.parent[j]; up.IsValid(); up = region0.parent[up.GetIndex()]) {
				auto *op = region0.ops[up.GetIndex()];
				if (op->type == LogicalOperatorType::LOGICAL_PROJECTION) {
					paths[j].push_back(&op->Cast<LogicalProjection>());
				}
			}
		}

		// Rules 4 (gets, filters, ORs) and 5: the residuals rewritten onto the cover.
		std::vector<vector<unique_ptr<Expression>>> compensation_parts(n);
		for (idx_t j = 0; j < width; j++) {
			for (auto &conjunct : preds[0][j]) {
				if (!common[j].count(conjunct.text)) {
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
				for (auto &conjunct : preds[i][j]) {
					if (!common[j].count(conjunct.text)) {
						residual.push_back(rebind[i]->Rewrite(*conjunct.expr));
					}
				}
				every_block_differs = every_block_differs && !residual.empty();
				for (auto &part : residual) {
					compensation_parts[i].push_back(p.lifter.Lift(part->Copy(), paths[j]));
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

		// Rule 6: every block's calls over the cover, each with its compensation predicate ANDed into its FILTER, and a
		// grouped block's presence count. Kept once by canonical text when applied.
		if (p.aggregate) {
			for (idx_t i = 0; i < n; i++) {
				std::vector<unique_ptr<Expression>> calls;
				for (auto &call : blocks[i]->Cast<LogicalAggregate>().expressions) {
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
					presence = FunctionBinder(context).BindAggregateFunction(
					    std::move(count_star), {}, p.compensation[i]->Copy(), AggregateType::NON_DISTINCT);
				}
				p.presence.push_back(std::move(presence));
			}
		} else {
			// Rule 7: each SPJ block's outputs, as the cover's bindings.
			for (idx_t i = 0; i < n; i++) {
				std::vector<ColumnBinding> outputs;
				for (auto &binding : p.old_bindings[i]) {
					outputs.push_back(rebind[i]->Map(binding));
				}
				p.outputs.push_back(std::move(outputs));
			}
		}
	} catch (ShareRefusal &) {
		return nullptr;
	}
	return out;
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

//! What one group's application built.
struct Built {
	idx_t group = 0;
	TableIndex cte_index;
	idx_t width = 0;
	unique_ptr<LogicalOperator> cover;
	//! In block order.
	std::vector<LogicalOperator *> replacements;
};

//! Rules 4 to 9 applied to plan B: block 0 leaves its slot and becomes the cover, every block's slot takes its
//! compensation over a reference of the cover's CTE, and the blocks' parents read the compensations' columns.
Built Apply(ClientContext &context, Binder &binder, unique_ptr<LogicalOperator> &root, Prepared &p) {
	auto &blocks = p.group->blocks;
	auto n = blocks.size();
	auto &region0 = p.regions[0].ops;
	auto width = region0.size();
	Built built;

	// Rule 4: block 0 is the cover's base.
	auto cover = std::move(*p.slots[0]);
	for (auto &entry : p.appended_columns) {
		for (auto column : entry.second) {
			entry.first->AddColumnId(column);
		}
	}
	// Gets keep their common table filters only. Correction 2: a multi-column filter (and an optional one) is a
	// pruning copy of a predicate the filter above holds; block 0's would skip row groups another block reads, so the
	// cover's gets hold none. The cover's own predicates are all in its filters, so nothing is lost but pruning.
	std::vector<std::pair<idx_t, LogicalFilter *>> inserted;
	for (idx_t j = 0; j < width; j++) {
		if (region0[j]->type == LogicalOperatorType::LOGICAL_GET) {
			TableFilterSet kept;
			for (auto &entry : p.kept_filters[j]) {
				kept.PushFilter(entry.first, make_uniq<ExpressionFilter>(std::move(entry.second)));
			}
			region0[j]->Cast<LogicalGet>().table_filters = std::move(kept);
		} else if (region0[j]->type == LogicalOperatorType::LOGICAL_FILTER) {
			region0[j]->expressions = std::move(p.common_conjuncts[j]);
		}
	}
	for (auto &entry : p.ors) {
		auto j = entry.first;
		if (region0[j]->type == LogicalOperatorType::LOGICAL_FILTER) {
			region0[j]->expressions.push_back(std::move(entry.second));
			continue;
		}
		auto slot = SlotOf(cover, region0[j]);
		auto filter = make_uniq<LogicalFilter>(std::move(entry.second));
		filter->children.push_back(std::move(*slot));
		inserted.emplace_back(j, filter.get());
		*slot = std::move(filter);
	}
	p.lifter.Apply();

	// Rule 6: the cover aggregate's calls, each kept once by its canonical text under the cover's input.
	std::vector<std::vector<idx_t>> calls(n);
	std::vector<optional_idx> presence(n);
	if (p.aggregate) {
		auto &aggregate = cover->Cast<LogicalAggregate>();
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
		for (idx_t i = 0; i < n; i++) {
			for (auto &call : p.calls[i]) {
				calls[i].push_back(keep(std::move(call)));
			}
			if (p.presence[i]) {
				presence[i] = keep(std::move(p.presence[i]));
			}
		}
		aggregate.expressions = std::move(expressions);
	}

	// Rule 10: the cover's estimates; an OR filter put over a get answers what the get's position answers.
	for (idx_t j = 0; j < width; j++) {
		region0[j]->SetEstimatedCardinality(p.cover_estimates[j]);
	}
	for (auto &entry : inserted) {
		entry.second->SetEstimatedCardinality(p.cover_estimates[entry.first]);
	}
	// A filter left with no expression is replaced by its input.
	for (idx_t j = 0; j < width; j++) {
		if (region0[j]->type == LogicalOperatorType::LOGICAL_FILTER && region0[j]->expressions.empty()) {
			auto slot = SlotOf(cover, region0[j]);
			auto input = std::move((*slot)->children[0]);
			*slot = std::move(input);
		}
	}

	// Rule 8: the CTE.
	cover->ResolveOperatorTypes();
	auto cover_bindings = cover->GetColumnBindings();
	auto &cover_types = cover->types;
	built.cte_index = binder.GenerateTableIndex();
	built.width = cover_types.size();
	vector<Identifier> names;
	for (idx_t c = 0; c < cover_types.size(); c++) {
		names.emplace_back(Identifier("c" + std::to_string(c)));
	}
	auto cover_estimate = p.cover_estimates[0];

	// Rule 9: the compensations, and the blocks' parents rebound to them (D3: a compensation answers its block's
	// columns, in order).
	ColumnBindingReplacer replacer;
	for (idx_t i = 0; i < n; i++) {
		auto ref = make_uniq<LogicalCTERef>(binder.GenerateTableIndex(), built.cte_index, cover_types, names);
		ref->SetEstimatedCardinality(cover_estimate);
		auto ref_index = ref->table_index;
		auto column = [&](idx_t position) {
			return make_uniq<BoundColumnRefExpression>(cover_types[position],
			                                           ColumnBinding(ref_index, ProjectionIndex(position)));
		};
		auto onto_ref = [&](const Expression &expr) {
			auto out = expr.Copy();
			std::function<void(unique_ptr<Expression> &)> walk = [&](unique_ptr<Expression> &e) {
				if (e->GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF) {
					auto &ref_expr = e->Cast<BoundColumnRefExpression>();
					ref_expr.BindingMutable() =
					    ColumnBinding(ref_index, ProjectionIndex(PositionOf(cover_bindings, ref_expr.Binding())));
				}
				ExpressionIterator::EnumerateChildren(*e, walk);
			};
			walk(out);
			return out;
		};
		unique_ptr<LogicalOperator> below = std::move(ref);
		auto filter_by = [&](unique_ptr<Expression> predicate) {
			auto filter = make_uniq<LogicalFilter>(std::move(predicate));
			filter->children.push_back(std::move(below));
			filter->SetEstimatedCardinality(p.block_estimates[i]);
			below = std::move(filter);
		};
		vector<unique_ptr<Expression>> select;
		if (p.aggregate) {
			auto &aggregate = cover->Cast<LogicalAggregate>();
			if (presence[i].IsValid()) {
				auto count = column(PositionOf(
				    cover_bindings, ColumnBinding(aggregate.aggregate_index, ProjectionIndex(presence[i].GetIndex()))));
				filter_by(BoundComparisonExpression::Create(ExpressionType::COMPARE_GREATERTHAN, std::move(count),
				                                            make_uniq<BoundConstantExpression>(Value::BIGINT(0))));
			}
			for (idx_t g = 0; g < aggregate.groups.size(); g++) {
				select.push_back(
				    column(PositionOf(cover_bindings, ColumnBinding(aggregate.group_index, ProjectionIndex(g)))));
			}
			for (auto call : calls[i]) {
				select.push_back(
				    column(PositionOf(cover_bindings, ColumnBinding(aggregate.aggregate_index, ProjectionIndex(call)))));
			}
		} else {
			if (p.compensation[i]) {
				filter_by(onto_ref(*p.compensation[i]));
			}
			for (auto &binding : p.outputs[i]) {
				select.push_back(column(PositionOf(cover_bindings, binding)));
			}
		}
		auto projection = make_uniq<LogicalProjection>(binder.GenerateTableIndex(), std::move(select));
		projection->children.push_back(std::move(below));
		projection->SetEstimatedCardinality(p.block_estimates[i]);
		projection->ResolveOperatorTypes();
		auto new_bindings = projection->GetColumnBindings();
		if (new_bindings.size() != p.old_bindings[i].size()) {
			throw std::logic_error("shared scans: a compensation of another width than its block");
		}
		for (idx_t k = 0; k < new_bindings.size(); k++) {
			replacer.replacement_bindings.emplace_back(p.old_bindings[i][k], new_bindings[k]);
		}
		built.replacements.push_back(projection.get());
		*p.slots[i] = std::move(projection);
	}
	replacer.VisitOperator(*root);
	built.cover = std::move(cover);
	return built;
}

//! Whether `target` is `from` or under it.
bool Reaches(LogicalOperator &from, LogicalOperator *target) {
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

//! The CTE references of `cte_index` under `op`.
void RefsOf(LogicalOperator &op, TableIndex cte_index, std::vector<LogicalCTERef *> &out) {
	if (op.type == LogicalOperatorType::LOGICAL_CTE_REF && op.Cast<LogicalCTERef>().cte_index == cte_index) {
		out.push_back(&op.Cast<LogicalCTERef>());
	}
	for (auto &child : op.children) {
		RefsOf(*child, cte_index, out);
	}
}

constexpr const char *kShareCtePrefix = "qod_share_";

void PlanSharesOnce(ClientContext &context, const std::string &sql, FactsPlan &facts,
                    const std::vector<ShareGroup> &groups) {
	Parser parser(context);
	parser.ParseQuery(sql);
	// A child binder of plan A's: it shares its table index counter, so no index of plan B is one of plan A's.
	auto binder = Binder::CreateBinder(context, facts.binder.get());
	auto bound = binder->Bind(*parser.statements[0]);
	auto plan = std::move(bound.plan);
	RecursiveDependentJoinPlanner::Plan(*binder, plan);
	plan = FlattenDependentJoins::DecorrelateIndependent(*binder, std::move(plan));
	struct Share {
		idx_t group;
		TableIndex cte_index;
		idx_t width;
		LogicalOperator *cover;
		std::vector<LogicalOperator *> replacements;
	};
	std::vector<Share> built;
	plan = OptimizeForFacts(*binder, context, std::move(plan), [](LogicalOperator &) {},
	                        [&](unique_ptr<LogicalOperator> &root) {
		                        auto here = FindShareGroups(context, *root);
		                        if (here.size() != groups.size()) {
			                        return;
		                        }
		                        for (idx_t g = 0; g < groups.size(); g++) {
			                        if (here[g].skeleton != groups[g].skeleton ||
			                            here[g].blocks.size() != groups[g].blocks.size() ||
			                            here[g].identical != groups[g].identical) {
				                        return;
			                        }
		                        }
		                        // Every estimate is read before anything moves (correction 4): the statement's, then
		                        // each group's.
		                        auto root_estimate = root->EstimateCardinality(context);
		                        std::vector<unique_ptr<Prepared>> prepared;
		                        for (auto &group : here) {
			                        prepared.push_back(Prepare(context, root, group));
		                        }
		                        for (idx_t g = 0; g < here.size(); g++) {
			                        if (!prepared[g]) {
				                        continue;
			                        }
			                        auto one = Apply(context, *binder, root, *prepared[g]);
			                        auto *cover = one.cover.get();
			                        root = make_uniq<LogicalMaterializedCTE>(
			                            Identifier(kShareCtePrefix + std::to_string(built.size())), one.cte_index,
			                            one.width, std::move(one.cover), std::move(root),
			                            CTEMaterialize::CTE_MATERIALIZE_ALWAYS);
			                        root->SetEstimatedCardinality(root_estimate);
			                        built.push_back({g, one.cte_index, one.width, cover, std::move(one.replacements)});
		                        }
	                        });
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
	for (idx_t b = 0; b < built.size(); b++) {
		auto &one = built[b];
		auto &group = groups[one.group];
		// Every reference reads the cover's columns as the cover answers them (a pass that changed the cover's width
		// without its references', DUPLICATE_GROUPS on a cover aggregate say, drops the share).
		std::vector<LogicalCTERef *> refs;
		RefsOf(*plan, one.cte_index, refs);
		bool keep = Reaches(*covers[b], one.cover) && refs.size() == group.blocks.size();
		for (auto *ref : refs) {
			keep = keep && ref->chunk_types == covers[b]->types;
		}
		SharePlan share;
		share.cte_index = one.cte_index;
		share.cover = covers[b];
		for (idx_t i = 0; keep && i < group.blocks.size(); i++) {
			auto *block = group.blocks[i];
			auto *replacement = one.replacements[i];
			keep = Reaches(*facts.plan, block) && Reaches(*plan, replacement) && block->types == replacement->types &&
			       block->GetColumnBindings().size() == replacement->GetColumnBindings().size();
			share.consumers.push_back({block, replacement});
		}
		if (keep) {
			facts.shares.push_back(std::move(share));
		}
	}
	if (!facts.shares.empty()) {
		facts.shared_binder = std::move(binder);
		facts.shared_plan = std::move(plan);
	}
}

} // namespace

void PlanShares(ClientContext &context, const std::string &sql, FactsPlan &facts, const std::vector<ShareGroup> &groups) {
	try {
		PlanSharesOnce(context, sql, facts, groups);
	} catch (std::exception &error) {
		// Plan B is planned again from the statement plan A came from: what fails there costs the shares, never plan
		// A's facts. Only an interrupt, a fatal error, running out of memory or a fault of this code is not plan B's.
		ErrorData data(error);
		auto type = data.Type();
		if (!dynamic_cast<Exception *>(&error) || type == ExceptionType::INTERRUPT || type == ExceptionType::FATAL ||
		    type == ExceptionType::OUT_OF_MEMORY) {
			throw;
		}
		facts.shares.clear();
		facts.shared_binder.reset();
		facts.shared_plan.reset();
	}
}

} // namespace qod
