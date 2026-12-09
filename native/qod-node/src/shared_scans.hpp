#pragma once

// Shared scans (TPC-DS speedups, Phase 3): the groups of similar blocks a statement's facts plan offers for sharing,
// found on the statement's own plan (plan A) without changing it. A block is a plain aggregate (one grouping set at
// most, no GROUPING call) over an SPJ region, or a maximal SPJ region (gets, filters, projections, inner comparison
// joins and cross products); blocks group by their skeleton signature (share_signature.hpp).

#include "facts_plan.hpp"

#include "duckdb.hpp"
#include "duckdb/planner/logical_operator.hpp"

#include <string>
#include <vector>

namespace qod {

//! The most groups a statement offers (D6).
constexpr size_t kMaxShareGroups = 8;

//! A group of at least two similar blocks of one plan (none inside another), in post-order.
struct ShareGroup {
	std::string skeleton;
	//! Every block's full signature is the same: no predicate, call or column read differs.
	bool identical = false;
	std::vector<duckdb::LogicalOperator *> blocks;
};

//! The operators of the block at `block` itself: an aggregate block's aggregate, then its SPJ region; an SPJ block's
//! region, in pre-order. An operator outside the SPJ list under the region is an opaque leaf and not listed.
std::vector<duckdb::LogicalOperator *> BlockRegion(duckdb::LogicalOperator &block);

//! The groups `root` offers (shared_scans design, "Blocks" and "Groups"), at most kMaxShareGroups, ranked by
//! (blocks - 1) * the largest estimate of a get in a block, then by the first block's post-order place.
//! `root` is read, never changed.
std::vector<ShareGroup> FindShareGroups(duckdb::ClientContext &context, duckdb::LogicalOperator &root);

//! Plans `sql` again on a child binder of `facts.binder` (table indexes never collide with plan A's), finds the groups
//! there where plan A found `groups` (the same skeletons, block counts and `identical`, in the same order: else no
//! share at all), builds each group's cover and compensations (shared scans design, "Cover (on plan B)"), and keeps a
//! share only when every block of plan A is still in `facts.plan` and each compensation answers its block's types.
//! Fills facts.shares, facts.shared_binder and facts.shared_plan; plan A is never touched. A plan B that cannot be
//! planned leaves no share (an interrupt is thrown on).
void PlanShares(duckdb::ClientContext &context, const std::string &sql, FactsPlan &facts,
                const std::vector<ShareGroup> &groups);

} // namespace qod
