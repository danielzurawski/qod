#include "shared_scans.hpp"

#include "facts_expressions.hpp"
#include "share_signature.hpp"

#include "duckdb/planner/expression/bound_aggregate_expression.hpp"
#include "duckdb/planner/operator/logical_aggregate.hpp"
#include "duckdb/planner/operator/logical_comparison_join.hpp"

#include <algorithm>
#include <functional>
#include <map>
#include <set>

namespace qod {

using namespace duckdb;

namespace {

//! An operator of an SPJ region: a get, a filter, a projection, a cross product or an inner comparison join.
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
//! each call's arguments (DuckDB computes them in a projection below the aggregate, for every row) and each call's
//! FILTER. Any other operator: every expression it holds, a get's table filters included.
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
		auto &call = expr->Cast<BoundAggregateExpression>();
		for (auto &child : call.GetChildren()) {
			if (Holds(*child, may_raise)) {
				return false;
			}
		}
		if (call.GetFilter() && Holds(*call.GetFilter(), may_raise)) {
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

	// Rank (D6) and bound.
	std::function<idx_t(LogicalOperator &)> largest = [&](LogicalOperator &op) {
		idx_t most = op.type == LogicalOperatorType::LOGICAL_GET ? op.EstimateCardinality(context) : 0;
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

} // namespace qod
