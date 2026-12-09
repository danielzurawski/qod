#pragma once

// The canonical text of a block of a bound plan, the key by which the shared scans group similar subexpressions of a
// statement (shared_scans.cpp), after DuckDB's PlanSignature (common_subplan_optimizer.cpp): table indexes are
// renumbered in the order the walk meets them. DuckDB's serializes the operators, which a scan whose bind data has no
// serializer cannot do, and has no form that leaves the predicates out: this one prints what it reads itself.

#include "duckdb.hpp"
#include "duckdb/planner/expression.hpp"
#include "duckdb/planner/logical_operator.hpp"

#include <map>
#include <string>

namespace qod {

enum class SignatureForm { SKELETON, FULL };

//! Whether `op` is an operator of an SPJ region: a get, a filter, a projection, a cross product or an inner comparison
//! join. The one definition of the region, read by BlockSignature's skeleton and the shared scans' blocks.
bool IsSpj(const duckdb::LogicalOperator &op);

//! The canonical text of the subtree at `op`. Table indexes are renumbered in the order a post-order walk registers
//! them (children first, left to right, then the operator's own), so two subtrees with the same shape over the same
//! tables print the same text whatever indexes their binders gave them.
//! A get's column prints as the table's own column (`#<table>.p<column>`), so scans of one table reading other
//! columns print alike. SKELETON reads `op` as a block: `op` itself and the SPJ region under it (the operators IsSpj
//! answers true for, reached from `op` through such operators). In them it leaves out the columns a get reads, every
//! get's table filters, the expressions of every filter operator (its position stays) and every aggregate call (its
//! groups stay). A subtree hanging below the region (a child of one of them that IsSpj answers false for, with all
//! under it) is an opaque leaf, compared whole: SKELETON prints it as FULL does. FULL prints all of it, a get's
//! columns as a set. Names (catalog, schema, table, function) print double-quoted, their quotes doubled. DuckDB's
//! own cast (the __cast function) prints by the types it casts between, TRY or not, and the cast set that bound it,
//! when both types are a scalar type with no parameters, a DECIMAL or a VARCHAR (its collation printed). A part the
//! printer does not read fully (a function with any other bind data, a cast from or to another type, a volatile
//! expression, in either form, a subquery expression, an operator outside the list below) prints a token unique to
//! this call: no two subtrees holding one are ever equal.
//! Read fully: LOGICAL_GET (catalog, schema, table, function name; FULL: the columns read and the table filters through
//! TableFilter::ToExpression), LOGICAL_FILTER, LOGICAL_PROJECTION, LOGICAL_COMPARISON_JOIN (join type, conditions),
//! LOGICAL_CROSS_PRODUCT, LOGICAL_AGGREGATE_AND_GROUP_BY with at most one grouping set and no GROUPING calls.
//! A get is read fully only when it reads whole table columns and nothing but its table and filters decides its rows:
//! one reading a field of a column, at an AT clause, under a pushed-down sample, over a subset of the table's
//! partitions, with predicates consumed into its file list or a projection consumed into it prints a unique token.
std::string BlockSignature(duckdb::LogicalOperator &op, SignatureForm form);

//! The canonical text of `expr` with its column references renumbered by `tables` (filled by BlockSignature's walk;
//! exposed for the cover builder, which compares conjuncts across consumers).
//! It knows no get, so a reference to a get's column prints by its position in the get's column ids
//! (`#<table>.<position>`), not as the table's own column: two gets reading other columns, or the same ones in
//! another order, can print one reference alike for other columns. Compare a block's conjuncts with the overload
//! that takes the block.
std::string CanonicalExpression(const duckdb::Expression &expr, const std::map<duckdb::idx_t, duckdb::idx_t> &tables);

//! The canonical text of `expr`, an expression over the bindings of the subtree at `block`, exactly as BlockSignature
//! prints it in FULL: its column references renumbered by CanonicalTables(block), a get's column as the table's own
//! column. Two conjuncts of two blocks print alike only when they read the same table columns.
std::string CanonicalExpression(const duckdb::Expression &expr, duckdb::LogicalOperator &block);

//! The table index renumbering BlockSignature's walk gives the subtree at `op`.
std::map<duckdb::idx_t, duckdb::idx_t> CanonicalTables(duckdb::LogicalOperator &op);

} // namespace qod
