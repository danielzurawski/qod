#pragma once

// Shared scans (TPC-DS speedups, Phase 3): the groups of similar blocks a statement's facts plan offers for sharing,
// found on the statement's own plan (plan A) without changing it. A block is a plain aggregate (one grouping set at
// most, no GROUPING call) over an SPJ region, or a maximal SPJ region (gets, filters, projections, inner comparison
// joins and cross products); blocks group by their skeleton signature (share_signature.hpp).

#include "facts_plan.hpp"

#include "duckdb.hpp"
#include "duckdb/planner/logical_operator.hpp"

#include <cstdint>
#include <map>
#include <string>
#include <vector>

namespace qod {

struct FactsIds;

//! The most groups a statement offers (D6).
constexpr size_t kMaxShareGroups = 8;

//! A group of at least two similar blocks of one plan (none inside another), in post-order.
struct ShareGroup {
	std::string skeleton;
	//! Every block's full signature is the same: no predicate, call or column read differs.
	bool identical = false;
	std::vector<duckdb::LogicalOperator *> blocks;
	//! Each block's identity, read where the group was found (later passes prune what a block reads): the table indexes
	//! of the gets under it, sorted, and its FULL signature with every `?` token read alike. PlanShares pairs plan B's
	//! blocks with plan A's by these, not by place alone.
	std::vector<std::vector<duckdb::idx_t>> gets;
	std::vector<std::string> fulls;
	//! Each block's output bindings right before BUILD_SIDE_PROBE_SIDE (RecordBlockOrders), empty for a block no
	//! longer in the plan there. UNUSED_COLUMNS has cut a block to the columns read above it by then, as it cut the
	//! block's compensation in plan B, and numbered them as they stay; BUILD_SIDE_PROBE_SIDE may then swap a join's
	//! children, which moves a block's columns, each keeping its binding. PlanShares puts each compensation in its
	//! block's final order from these.
	std::vector<duckdb::vector<duckdb::ColumnBinding>> before_build_side;
};

//! What one get scans: its table function and its table entry (null for a table function over no table).
struct ScanOf {
	std::string function;
	const void *table = nullptr;
	bool operator==(const ScanOf &other) const {
		return function == other.function && table == other.table;
	}
};

//! Every get of the plan at `root`, by table index.
std::map<duckdb::idx_t, ScanOf> PlanGets(duckdb::LogicalOperator &root);

//! The operators of the block at `block` itself: an aggregate block's aggregate, then its SPJ region; an SPJ block's
//! region, in pre-order. An operator outside the SPJ list under the region is an opaque leaf and not listed.
std::vector<duckdb::LogicalOperator *> BlockRegion(duckdb::LogicalOperator &block);

//! The groups `root` offers (shared_scans design, "Blocks" and "Groups"), at most kMaxShareGroups, ranked by
//! (blocks - 1) * the largest estimate of a get in a block, then by the first block's post-order place.
//! `root` is read, never changed.
std::vector<ShareGroup> FindShareGroups(duckdb::ClientContext &context, duckdb::LogicalOperator &root);

//! Fills each group's `before_build_side` from the plan at `root`, where OptimizeForFacts runs `before_build_side`.
void RecordBlockOrders(duckdb::LogicalOperator &root, std::vector<ShareGroup> &groups);

//! Plans `sql` again on a child binder of `facts.binder` (table indexes never collide with plan A's), finds the groups
//! there where plan A found `groups` (the same skeletons, block counts and `identical`, in the same order: else no
//! share at all), builds each group's cover and compensations (shared scans design, "Cover (on plan B)"), and keeps a
//! share only when every block of plan A is still in `facts.plan`, none is a materialized CTE's definition there
//! (a pass after the finder can make it one), and each compensation answers its block's types.
//! A cover's columns keep the order they had where it was built (a projection over it fixes them, as DuckDB's binder
//! ends every CTE definition with one), since its references read it by position. A block may still move its columns
//! afterwards (a join whose children BUILD_SIDE_PROBE_SIDE swaps): each compensation is put in its block's final order,
//! column by column through the bindings `groups` recorded before that pass, and a share whose block's final columns
//! are not exactly those bindings, each once, is dropped.
//! `gets` is PlanGets of plan A where `groups` were found. Plan B's block i of a group is plan A's block i only when
//! it is the same block of the statement: plan B's gets are plan A's shifted by one constant, the block's gets are A's
//! block's shifted, and their FULL signatures agree; a group that cannot be paired so gets no share.
//! Fills facts.shares, facts.shared_binder and facts.shared_plan; plan A is never touched. A plan B that cannot be
//! planned leaves no share (an interrupt, a fault or an internal error is thrown on).
void PlanShares(duckdb::ClientContext &context, const std::string &sql, FactsPlan &facts,
                const std::vector<ShareGroup> &groups, const std::map<duckdb::idx_t, ScanOf> &gets);

//! Puts each shared group's compensations in place of its blocks in facts.plan (plan A), and rebinds every operator
//! above a block from the block's columns to its compensation's (DuckDB's ColumnBindingReplacer); keeps each block in
//! facts.detached, as `ids` still names it. Throws StageRefusal("bad stage graph", "shared") for an id the facts do
//! not hold, before anything is moved; that check alone comes first: a later refusal (a block or compensation not
//! found, one of another width or types) can leave the facts half-spliced. Either way the facts serve no other
//! rendering: call once, before rendering.
void ApplyShares(FactsPlan &facts, const FactsIds &ids, const std::vector<int64_t> &shared);

} // namespace qod
