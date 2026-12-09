#pragma once

// The expression walks of a bound plan that the facts re-plan (facts_plan.cpp) makes, shared so that every caller
// reads one copy: whether an expression, an operator or a subtree holds one that a test answers true for, and the
// tests it asks, for a VOLATILE call and for an expression that may raise when it runs.

#include "duckdb.hpp"
#include "duckdb/planner/expression.hpp"
#include "duckdb/planner/logical_operator.hpp"

#include <functional>

namespace qod {

//! What the side walk looks for: whether one expression, its children aside, is of the kind asked.
using ExpressionTest = std::function<bool(const duckdb::Expression &)>;

//! Whether `expr` or an expression under it is one `test` answers true for.
bool Holds(const duckdb::Expression &expr, const ExpressionTest &test);

//! Whether `expr` is a call of a VOLATILE function.
bool IsVolatileCall(const duckdb::Expression &expr);

//! Whether `expr`, its children aside, is a test that raises nothing over operands that raise nothing: a comparison
//! (IS [NOT] DISTINCT FROM included), BETWEEN, AND, OR, NOT, IS NULL or IS NOT NULL. DuckDB 2.0.1 binds a comparison
//! and BETWEEN as functions, of their own expression types.
bool IsRaiseFreeTest(const duckdb::Expression &expr);

//! Whether `expr` is a column reference, a constant or a test IsRaiseFreeTest names: an operand such a test reads
//! without raising.
bool IsRaiseFreeOperand(const duckdb::Expression &expr);

//! Whether `expr` may raise when it runs, its children aside (Holds looks at them): anything but a column reference, a
//! constant, a TRY_CAST, which answers NULL where its cast fails, and a test IsRaiseFreeTest names whose operands are
//! all IsRaiseFreeOperand. Fail closed: every other expression counts, whatever it calls, a cast that cannot fail
//! included, and so does such a test over anything else, a TRY_CAST or an implicit cast included.
bool MayRaise(const duckdb::Expression &expr);

//! Whether an expression of `op` itself, a scan's pushed filters included, holds one `test` answers true for. A
//! filter of another kind than an expression counts as one that does.
bool OperatorHolds(duckdb::LogicalOperator &op, const ExpressionTest &test);

//! Whether `op`, an operator under it or a CTE they read (by its index, in `ctes`: a materialized CTE's definition, a
//! recursive CTE's both parts) holds an expression `test` answers true for (OperatorHolds). A CTE read whose CTE is
//! not in `ctes` counts as one that does.
bool SubtreeHolds(duckdb::LogicalOperator &op,
                  const duckdb::unordered_map<duckdb::TableIndex, duckdb::LogicalOperator *> &ctes,
                  duckdb::unordered_set<duckdb::TableIndex> &read, const ExpressionTest &test);

} // namespace qod
