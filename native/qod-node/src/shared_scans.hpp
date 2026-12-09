#pragma once

// Shared scans (TPC-DS speedups, Phase 3): the groups of similar blocks a statement's facts plan offers for sharing,
// found on the statement's own plan (plan A) without changing it. A block is a plain aggregate (one grouping set at
// most, no GROUPING call) over an SPJ region, or a maximal SPJ region (gets, filters, projections, inner comparison
// joins and cross products); blocks group by their skeleton signature (share_signature.hpp).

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

} // namespace qod
