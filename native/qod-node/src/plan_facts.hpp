#pragma once

// Plan facts v2: the optimized logical plan of a facts call's statement (facts_plan.hpp) as the JSON the
// manager's planner reads, its operators in post-order, their output columns by stable id, the keys the planner
// needs and nothing else of their expressions, which stay on the node. The format is fixed by the distributed
// SELECT engine's plan 1 ("Plan facts v2: the format").

#include "column_policies.hpp"
#include "facts_plan.hpp"
#include "json.hpp"
#include "row_policies.hpp"

#include <cstdint>
#include <map>
#include <utility>
#include <string>
#include <vector>

namespace qod {

//! v5 adds `shares`: the shared-scan candidates of a second planning of the statement (FactsPlan::shares), each a
//! cover and its consumers' compensations, described after the statement's root (plan A, as v4 describes it), each
//! compensation's top answering its consumer's column ids. v6 adds a column's `"merge": [a, b]`, on a projection's
//! column that is the first non-NULL of columns a and b (COALESCE or its CASE forms), a first.
constexpr int64_t kPlanFactsVersion = 6;

//! The one column a facts call answers under.
constexpr const char *kPlanFactsColumn = "plan_facts";

//! The facts `type` of an operator of the closed list; otherwise "" with `refusal` set to its code (sampling,
//! recursive_cte, positional_join, asof_join, secure_view, unknown_operator).
std::string PlanFactsOperatorName(duckdb::LogicalOperatorType type, std::string &refusal);

//! What the ids of a facts answer name in its plan (a stage graph names operators and columns by them):
//! operator id i is `operators[i]`, and a column binding's id is `columns[{table index, column index}]`.
struct FactsIds {
	std::vector<duckdb::LogicalOperator *> operators;
	std::map<std::pair<duckdb::idx_t, duckdb::idx_t>, int64_t> columns;
	//! Every CTE definition by its cte index: a materialized CTE's child 0, and each share's cover.
	std::map<duckdb::idx_t, duckdb::LogicalOperator *> cte_definitions;
	//! The described shares, by share id (the facts' `shares[i].id` is i): their index in FactsPlan::shares.
	std::vector<size_t> shares;
};

//! The facts of `facts` as plan facts v6; `column_policies` are the caller's (masked columns) and `row_policies` the
//! caller's row policies (a get's "rowFiltered", which the hash leaves out). When `ids` is given and the facts are not
//! refused, it receives what their ids name in `facts.plan` and, past the root, in `facts.shared_plan`.
JsonValue DescribePlanFacts(duckdb::ClientContext &context, FactsPlan &facts,
                            const std::vector<ColumnPolicy> &column_policies,
                            const std::vector<RowPolicy> &row_policies, FactsIds *ids = nullptr);

//! `facts` without what the hash leaves out: its "hash", its "timeValues", its "clock", every "estimate" and every
//! get's "rowFiltered" member. The TPC-H goldens are written through it too, so they carry no clock.
JsonValue WithoutUnhashed(const JsonValue &facts);

//! A facts call's answer: `sql` planned again (PlanForFacts) and described, as canonical JSON. Call inside the
//! statement's transaction, only once the statement was decided. `column_policies` and `row_policies` are the
//! caller's (none for a superuser): a grouped average of an exact type over a table one of them covers is refused
//! policy_average, since the node runs that table behind a policy boundary, through which DuckDB cannot prove a
//! column holds no NULL, so it may keep an average native that the facts, planned without the policies, rewrite
//! to SUM / COUNT, and the two give different doubles.
std::string AnswerPlanFacts(duckdb::ClientContext &context, const std::string &sql,
                            const std::vector<ColumnPolicy> &column_policies,
                            const std::vector<RowPolicy> &row_policies);

} // namespace qod
