// Engine tests for shared scans (shared_scans.hpp): the groups a statement offers, and (Task 4) the covers and
// compensations built for them. Built with -DQOD_NODE_TESTS=ON.
#include "facts_plan.hpp"
#include "shared_scans.hpp"

#include "duckdb.hpp"
#include "duckdb/parser/parser.hpp"
#include "duckdb/parser/statement/logical_plan_statement.hpp"
#include "duckdb/planner/binder.hpp"
#include "duckdb/planner/logical_plan_sql_exporter.hpp"
#include "duckdb/planner/operator/logical_aggregate.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/planner/operator/logical_materialized_cte.hpp"
#include "duckdb/planner/subquery/flatten_dependent_join.hpp"
#include "duckdb/planner/subquery/recursive_dependent_join_planner.hpp"

#include <algorithm>
#include <cstdlib>
#include <functional>
#include <iostream>
#include <map>
#include <utility>
#include <vector>

namespace {
int failures = 0;
void Expect(bool ok, const std::string &what) {
	if (!ok) {
		std::cerr << "FAIL " << what << std::endl;
		++failures;
	}
}

using Groups = std::vector<std::pair<size_t, bool>>;

//! The groups of `sql`'s plan A as (blocks, identical), in rank order; {{0, false}} when the facts are refused.
Groups GroupsOf(duckdb::Connection &con, const std::string &sql) {
	con.BeginTransaction();
	auto facts = qod::PlanForFacts(*con.context, sql);
	Groups out;
	if (!facts.refusal.empty()) {
		out.push_back({0, false});
	} else {
		for (auto &group : qod::FindShareGroups(*con.context, *facts.plan)) {
			out.push_back({group.blocks.size(), group.identical});
		}
	}
	con.Rollback();
	return out;
}

//! A group as (blocks, identical, what its blocks are): "grouped" for aggregates with GROUP BY keys, "ungrouped" for
//! aggregates with none, "spj" for SPJ regions.
struct Shape {
	size_t blocks;
	bool identical;
	std::string kind;
	bool operator==(const Shape &other) const {
		return blocks == other.blocks && identical == other.identical && kind == other.kind;
	}
};
using Shapes = std::vector<Shape>;

//! The groups of `sql`'s plan A as Shapes, in rank order; {{0, false, "refused"}} when the facts are refused.
Shapes ShapesOf(duckdb::Connection &con, const std::string &sql) {
	con.BeginTransaction();
	auto facts = qod::PlanForFacts(*con.context, sql);
	Shapes out;
	if (!facts.refusal.empty()) {
		out.push_back({0, false, "refused"});
	} else {
		for (auto &group : qod::FindShareGroups(*con.context, *facts.plan)) {
			auto *first = group.blocks[0];
			std::string kind = "spj";
			if (first->type == duckdb::LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY) {
				kind = first->Cast<duckdb::LogicalAggregate>().groups.empty() ? "ungrouped" : "grouped";
			}
			out.push_back({group.blocks.size(), group.identical, kind});
		}
	}
	con.Rollback();
	return out;
}

//! A result's rows as text, sorted: two answers compare whatever order their rows came in.
std::vector<std::string> RowsOf(duckdb::QueryResult &result) {
	std::vector<std::string> rows;
	if (result.HasError()) {
		rows.push_back("error: " + result.GetError());
		return rows;
	}
	while (auto chunk = result.FetchRaw()) {
		for (duckdb::idx_t row = 0; row < chunk->size(); row++) {
			std::string text;
			for (duckdb::idx_t col = 0; col < chunk->ColumnCount(); col++) {
				text += chunk->GetValue(col, row).ToString() + "|";
			}
			rows.push_back(text);
		}
	}
	std::sort(rows.begin(), rows.end());
	return rows;
}

//! The SQL text of the subtree at `op`, as the stage writer renders a plan; "" when it cannot.
std::string SqlOf(duckdb::Connection &con, duckdb::LogicalOperator &op) {
	auto exported = duckdb::LogicalPlanSQLExporter::Export(*con.context, op);
	if (exported.HasError()) {
		return "";
	}
	return exported.GetValue().query->ToString();
}

//! Every get under `op` (a cover) holds no multi-column filter: DuckDB prunes row groups with one (RowGroup's zone
//! map check), so one consumer's would skip rows another consumer reads.
bool NoMultiColumnFilter(duckdb::LogicalOperator &op) {
	if (op.type == duckdb::LogicalOperatorType::LOGICAL_GET &&
	    op.Cast<duckdb::LogicalGet>().table_filters.HasMultiColumnFilters()) {
		return false;
	}
	for (auto &child : op.children) {
		if (!NoMultiColumnFilter(*child)) {
			return false;
		}
	}
	return true;
}

//! How many shares `sql`'s facts offer, and whether the statement answers the same rows three ways: run as written
//! (one node), plan B with its covers and compensations exported to SQL and run, and plan B itself run (DuckDB plans
//! it physically, table filters and multi-column filters included). With no share there is no plan B to run.
struct Answers {
	size_t shares = 0;
	bool exported_equal = false;
	bool executed_equal = false;
	bool no_multi_column_filter = true;
	std::string detail;
};
Answers AnswersOf(duckdb::Connection &con, const std::string &sql) {
	Answers out;
	con.BeginTransaction();
	auto facts = qod::PlanForFacts(*con.context, sql);
	out.shares = facts.shares.size();
	auto one_node = RowsOf(*con.Query(sql));
	if (facts.shares.empty()) {
		out.exported_equal = out.executed_equal = true;
		con.Rollback();
		return out;
	}
	for (auto &share : facts.shares) {
		out.no_multi_column_filter = out.no_multi_column_filter && NoMultiColumnFilter(*share.cover);
	}
	auto exported = SqlOf(con, *facts.shared_plan);
	if (exported.empty()) {
		out.detail = "plan B does not export";
	} else {
		auto rows = RowsOf(*con.Query(exported));
		out.exported_equal = rows == one_node;
		if (!out.exported_equal) {
			out.detail = "exported: " + exported + " answers " + (rows.empty() ? "nothing" : rows[0]) + " for " +
			             (one_node.empty() ? "nothing" : one_node[0]);
		}
	}
	auto executed =
	    RowsOf(*con.Query(duckdb::make_uniq<duckdb::LogicalPlanStatement>(std::move(facts.shared_plan))));
	out.executed_equal = executed == one_node;
	if (!out.executed_equal) {
		out.detail += " executed answers " + (executed.empty() ? std::string("nothing") : executed[0]) + " for " +
		              (one_node.empty() ? std::string("nothing") : one_node[0]);
	}
	con.Rollback();
	return out;
}

//! The slot holding `target` under `at` (or `at` itself), or nullptr.
duckdb::unique_ptr<duckdb::LogicalOperator> *SlotIn(duckdb::unique_ptr<duckdb::LogicalOperator> &at,
                                                    duckdb::LogicalOperator *target) {
	if (at.get() == target) {
		return &at;
	}
	for (auto &child : at->children) {
		auto found = SlotIn(child, target);
		if (found) {
			return found;
		}
	}
	return nullptr;
}

//! Whether every consumer of every share answers what its own block of plan A answers, one consumer at a time: plan
//! A's block alone, exported and run, against plan B's CTE chain over that consumer's compensation alone, exported and
//! run, and run as a plan. Plan B's whole answer cannot show a mis-pairing (each of its blocks is replaced by its own
//! compensation); this does, wherever two consumers of one type answer differently. Each consumer is checked on a
//! plan of its own, since its compensation is moved out of plan B.
struct ConsumerAnswers {
	size_t checked = 0;
	std::vector<std::string> mismatches;
};
ConsumerAnswers ConsumersOf(duckdb::Connection &con, const std::string &sql) {
	ConsumerAnswers out;
	con.BeginTransaction();
	std::vector<size_t> sizes;
	{
		auto facts = qod::PlanForFacts(*con.context, sql);
		for (auto &share : facts.shares) {
			sizes.push_back(share.consumers.size());
		}
	}
	for (size_t s = 0; s < sizes.size(); s++) {
		for (size_t i = 0; i < sizes[s]; i++) {
			auto where = "share " + std::to_string(s) + " consumer " + std::to_string(i) + ": ";
			auto facts = qod::PlanForFacts(*con.context, sql);
			if (facts.shares.size() != sizes.size() || facts.shares[s].consumers.size() != sizes[s]) {
				out.mismatches.push_back(where + "planned again, other shares");
				continue;
			}
			auto &consumer = facts.shares[s].consumers[i];
			auto block_sql = SqlOf(con, *consumer.op);
			if (block_sql.empty()) {
				out.mismatches.push_back(where + "plan A's block does not export");
				continue;
			}
			auto expected = RowsOf(*con.Query(block_sql));
			// The innermost CTE of plan B's chain answers this compensation alone.
			auto slot = SlotIn(facts.shared_plan, consumer.replacement);
			if (!slot) {
				out.mismatches.push_back(where + "the compensation is not in plan B");
				continue;
			}
			auto replacement = std::move(*slot);
			auto *inner = facts.shared_plan.get();
			while (inner->children[1]->type == duckdb::LogicalOperatorType::LOGICAL_MATERIALIZED_CTE &&
			       inner->children[1]
			               ->Cast<duckdb::LogicalMaterializedCTE>()
			               .ctename.GetIdentifierName()
			               .rfind("qod_share_", 0) == 0) {
				inner = inner->children[1].get();
			}
			inner->children[1] = std::move(replacement);
			facts.shared_plan->ResolveOperatorTypes();
			auto exported = SqlOf(con, *facts.shared_plan);
			auto exported_rows = exported.empty() ? std::vector<std::string> {"error: does not export"}
			                                      : RowsOf(*con.Query(exported));
			auto executed =
			    RowsOf(*con.Query(duckdb::make_uniq<duckdb::LogicalPlanStatement>(std::move(facts.shared_plan))));
			out.checked++;
			if (exported_rows != expected || executed != expected) {
				auto first = [](const std::vector<std::string> &rows) {
					return rows.empty() ? std::string("nothing") : rows[0];
				};
				out.mismatches.push_back(where + "block " + block_sql + " answers " + first(expected) +
				                         ", its compensation exported " + first(exported_rows) + ", run " +
				                         first(executed));
			}
		}
	}
	con.Rollback();
	return out;
}
//! The column pairing of every share's consumers, checked on `sql`'s facts: each compensation answers its block's
//! columns position by position (every place of the block taken once, PlanShares' `places`; each column of the
//! block's type), and each cover's top is a projection, whose columns no pass after the hook moves. Answers how many
//! consumers PlanShares had to reorder (a block whose join BUILD_SIDE_PROBE_SIDE flipped).
struct Pairing {
	size_t moved = 0;
	std::vector<std::string> faults;
};
Pairing PairingOf(duckdb::Connection &con, const std::string &sql) {
	Pairing out;
	con.BeginTransaction();
	auto facts = qod::PlanForFacts(*con.context, sql);
	for (size_t s = 0; s < facts.shares.size(); s++) {
		auto &share = facts.shares[s];
		auto where = "share " + std::to_string(s);
		if (share.cover->type != duckdb::LogicalOperatorType::LOGICAL_PROJECTION) {
			out.faults.push_back(where + ": the cover's top is not a projection");
		}
		for (size_t i = 0; i < share.consumers.size(); i++) {
			auto &consumer = share.consumers[i];
			auto at = where + " consumer " + std::to_string(i) + ": ";
			auto width = consumer.op->GetColumnBindings().size();
			std::vector<bool> taken(width, false);
			bool moved = false;
			for (size_t j = 0; j < consumer.places.size(); j++) {
				auto place = consumer.places[j];
				if (place >= width || taken[place]) {
					out.faults.push_back(at + "place " + std::to_string(place) + " is past the block or taken twice");
					continue;
				}
				taken[place] = true;
				moved = moved || place != j;
			}
			if (consumer.places.size() != width) {
				out.faults.push_back(at + std::to_string(consumer.places.size()) + " places for " +
				                     std::to_string(width) + " columns");
			}
			if (consumer.replacement->GetColumnBindings().size() != width ||
			    consumer.replacement->types != consumer.op->types) {
				out.faults.push_back(at + "the compensation does not answer the block's columns in order");
			}
			out.moved += moved ? 1 : 0;
		}
	}
	con.Rollback();
	return out;
}

//! Plan A of `sql` as PlanForFacts plans it (bound by `facts.binder`, decorrelated, through OptimizeForFacts), with the
//! groups and gets PlanShares is given, read where PlanForFacts reads them. The statements given hold nothing
//! PlanForFacts refuses or folds, so its function and session checks are left out.
struct PlanA {
	qod::FactsPlan facts;
	std::vector<qod::ShareGroup> groups;
	std::map<duckdb::idx_t, qod::ScanOf> gets;
};
PlanA PlanAOf(duckdb::ClientContext &context, const std::string &sql) {
	PlanA a;
	duckdb::Parser parser(context);
	parser.ParseQuery(sql);
	a.facts.binder = duckdb::Binder::CreateBinder(context);
	auto bound = a.facts.binder->Bind(*parser.statements[0]);
	a.facts.names = bound.names;
	a.facts.types = bound.types;
	auto plan = std::move(bound.plan);
	duckdb::RecursiveDependentJoinPlanner::Plan(*a.facts.binder, plan);
	plan = duckdb::FlattenDependentJoins::DecorrelateIndependent(*a.facts.binder, std::move(plan));
	plan = qod::OptimizeForFacts(
	    *a.facts.binder, context, std::move(plan), [](duckdb::LogicalOperator &) {},
	    [&](duckdb::unique_ptr<duckdb::LogicalOperator> &at) {
		    a.groups = qod::FindShareGroups(context, *at);
		    a.gets = qod::PlanGets(*at);
	    },
	    [&](duckdb::LogicalOperator &at) { qod::RecordBlockOrders(at, a.groups); });
	a.facts.plan = std::move(plan);
	a.facts.plan->ResolveOperatorTypes();
	return a;
}

using Change = std::function<void(std::vector<qod::ShareGroup> &, std::map<duckdb::idx_t, qod::ScanOf> &)>;

//! How many shares PlanShares keeps for `sql` when plan A's groups and gets are first passed through `change`.
size_t SharesWith(duckdb::Connection &con, const std::string &sql, const Change &change) {
	con.BeginTransaction();
	size_t shares = 0;
	{
		auto a = PlanAOf(*con.context, sql);
		change(a.groups, a.gets);
		qod::PlanShares(*con.context, sql, a.facts, a.groups, a.gets);
		shares = a.facts.shares.size();
	}
	con.Rollback();
	return shares;
}

//! Swaps block `i` of `a` and block `j` of `b` with everything recorded of each: where it is, its gets, its FULL
//! signature and its column order.
void SwapBlocks(qod::ShareGroup &a, size_t i, qod::ShareGroup &b, size_t j) {
	std::swap(a.blocks[i], b.blocks[j]);
	std::swap(a.gets[i], b.gets[j]);
	std::swap(a.fulls[i], b.fulls[j]);
	std::swap(a.before_build_side[i], b.before_build_side[j]);
}
} // namespace

int main() {
	duckdb::DuckDB db(nullptr);
	duckdb::Connection con(db);
	con.Query("CREATE TABLE t AS SELECT i::BIGINT AS k, 'g' || (i % 5)::VARCHAR AS g, (i * 1.25)::DECIMAL(15,2) AS v, "
	          "CASE WHEN i % 4 = 0 THEN NULL ELSE i % 9 END::INTEGER AS n FROM range(1000) r(i)");
	con.Query("CREATE TABLE u AS SELECT i::BIGINT AS k, (i % 7)::BIGINT AS w FROM range(100) r(i)");

	Expect(GroupsOf(con, "SELECT (SELECT count(*) FROM t WHERE k < 100) a, (SELECT sum(v) FROM t WHERE k >= 300 AND "
	                     "k < 600) b, (SELECT avg(n) FROM t WHERE g = 'g1') c") == Groups {{3, false}},
	       "three ungrouped aggregates over t, other predicates and calls: one group of three");
	Expect(GroupsOf(con, "SELECT x.g, x.s, y.s FROM (SELECT g, sum(v) s FROM t WHERE k > 10 GROUP BY g) x JOIN "
	                     "(SELECT g, sum(v) s FROM t WHERE k > 10 GROUP BY g) y ON x.g = y.g") == Groups {{2, true}},
	       "the same grouped aggregate twice: one identical group");
	Expect(GroupsOf(con, "SELECT x.g, x.s, y.c FROM (SELECT g, sum(v) s FROM t WHERE k < 500 GROUP BY g) x JOIN "
	                     "(SELECT g, count(n) c FROM t WHERE n IS NULL GROUP BY g) y ON x.g = y.g") == Groups {{2, false}},
	       "equal groups, other predicates and calls: one similar group");
	Expect(GroupsOf(con, "SELECT * FROM (SELECT g, count(*) c FROM t WHERE k < 10 GROUP BY g) x JOIN "
	                     "(SELECT n, count(*) c FROM t WHERE k > 20 GROUP BY n) y ON x.c = y.c") == Groups {{2, false}},
	       "other groups: the aggregates do not group, the scans under them do");
	Expect(GroupsOf(con, "SELECT (SELECT count(*) FROM t WHERE k < 100) a, "
	                     "(SELECT count(*) FROM t WHERE CAST(g AS INTEGER) > 0) b").empty(),
	       "a predicate that may raise where predicates differ: no group");
	Expect(GroupsOf(con, "SELECT (SELECT sum(CAST(g AS INTEGER)) FROM t WHERE k < 100) a, "
	                     "(SELECT sum(v) FROM t WHERE k > 900) b").empty(),
	       "an argument that may raise where predicates differ: no group (it runs over every row of a cover)");
	Expect(GroupsOf(con, "SELECT (SELECT sum(CAST(g AS INTEGER)) FROM t WHERE k < 100) a, "
	                     "(SELECT sum(CAST(g AS INTEGER)) FROM t WHERE k < 100) b") == Groups {{2, true}},
	       "the same raising aggregate twice: identical, so no row is read that the consumers do not read");
	Expect(GroupsOf(con, "SELECT (SELECT count(*) FROM t) a, (SELECT count(*) FROM u) b").empty(), "two tables: no group");
	Expect(GroupsOf(con, "SELECT (SELECT count(*) FROM t JOIN u ON t.k = u.k WHERE w = 1) a, "
	                     "(SELECT count(*) FROM t JOIN u ON t.k = u.k WHERE w = 2 AND v > 10) b") == Groups {{2, false}},
	       "a join, other predicates on both sides: one group");
	Expect(GroupsOf(con, "SELECT (SELECT count(*) FROM t WHERE random() < 2) a, (SELECT count(*) FROM t) b") ==
	           Groups {{0, false}},
	       "a volatile call: the facts are refused, so there is nothing to group");
	Expect(GroupsOf(con, "SELECT g, sum(v) FROM t GROUP BY ROLLUP (g)").empty(), "grouping sets: no group");
	{
		// Two tables, ten blocks each: two groups, the larger table's first.
		std::string sql = "SELECT 1";
		for (int i = 0; i < 10; i++) {
			sql += ", (SELECT count(*) FROM t WHERE k < " + std::to_string(i) + ") * (SELECT count(*) FROM u WHERE k < " +
			       std::to_string(i) + ")";
		}
		Expect(GroupsOf(con, sql) == Groups({{10, false}, {10, false}}), "two groups of ten, within the bound");
	}
	{
		// More groups than the bound: kMaxShareGroups kept.
		for (int i = 0; i < 9; i++) {
			con.Query("CREATE TABLE b" + std::to_string(i) + " AS SELECT i::BIGINT AS k FROM range(" +
			          std::to_string(100 * (i + 1)) + ") r(i)");
		}
		std::string sql = "SELECT 1";
		for (int i = 0; i < 9; i++) {
			auto b = "b" + std::to_string(i);
			sql += ", (SELECT count(*) FROM " + b + " WHERE k < 5) + (SELECT count(*) FROM " + b + " WHERE k > 50)";
		}
		Expect(GroupsOf(con, sql).size() == qod::kMaxShareGroups, "at most kMaxShareGroups groups");
	}

	// A subtree below a block's SPJ region (an aggregate under a filter, a grouped subquery joined) is an opaque leaf,
	// compared whole: blocks whose opaque leaves differ do not group, and the blocks inside those leaves may.
	Expect(ShapesOf(con, "SELECT (SELECT count(*) FROM (SELECT g, sum(k) s FROM t WHERE k < 10 GROUP BY g) WHERE s > 0) a, "
	                     "(SELECT count(*) FROM (SELECT g, sum(k) s FROM t WHERE k > 500 GROUP BY g) WHERE s > 0) b") ==
	           Shapes {{2, false, "grouped"}},
	       "aggregates over other grouped aggregates: the inner aggregates group, the outer ones do not");
	Expect(ShapesOf(con, "SELECT (SELECT count(*) FROM u JOIN (SELECT k, sum(v) s FROM t WHERE k < 10 GROUP BY k) x "
	                     "ON u.k = x.k) a, (SELECT count(*) FROM u JOIN (SELECT k, sum(v) s FROM t WHERE k > 50 GROUP BY k) "
	                     "x ON u.k = x.k) b") == Shapes {{2, false, "grouped"}},
	       "joins with other grouped subqueries: the inner aggregates group, the outer ones do not");

	// D4 at an aggregate: its calls' order keys run over every row of a cover, as their arguments do.
	con.Query("CREATE TABLE t2 AS SELECT i::BIGINT AS k, CASE WHEN i < 500 THEN i::VARCHAR ELSE 'x' END AS s "
	          "FROM range(1000) r(i)");
	Expect(GroupsOf(con, "SELECT (SELECT list(k ORDER BY CAST(s AS INTEGER)) FROM t2 WHERE k < 10) a, "
	                     "(SELECT count(*) FROM t2 WHERE k > 900) b").empty(),
	       "an order key that may raise where predicates differ: no group");
	Expect(GroupsOf(con, "SELECT (SELECT list(k ORDER BY k) FROM t2 WHERE k < 10) a, "
	                     "(SELECT count(*) FROM t2 WHERE k > 900) b") == Groups {{2, false}},
	       "an order key that raises nothing: one group");

	// Covers: the shares plan A ends with, their consumers, and what each compensation answers.
	struct ShareShape {
		size_t shares;
		std::vector<size_t> consumers;
	};
	auto shares_of = [&](const std::string &sql) {
		con.BeginTransaction();
		auto facts = qod::PlanForFacts(*con.context, sql);
		ShareShape out {facts.shares.size(), {}};
		for (auto &share : facts.shares) {
			out.consumers.push_back(share.consumers.size());
			for (auto &consumer : share.consumers) {
				Expect(consumer.op->types == consumer.replacement->types, "a compensation answers its block's types");
				Expect(consumer.replacement->GetColumnBindings().size() == consumer.op->GetColumnBindings().size(),
				       "a compensation answers as many columns as its block");
			}
			Expect(share.cover != nullptr, "a share has a cover");
		}
		con.Rollback();
		return out;
	};
	{
		auto s = shares_of("SELECT (SELECT count(*) FROM t WHERE k < 100) a, (SELECT sum(v) FROM t WHERE k >= 300) b, "
		                   "(SELECT avg(n) FROM t WHERE g = 'g1') c");
		Expect(s.shares == 1 && s.consumers == std::vector<size_t> {3}, "ungrouped aggregates: one share of three");
	}
	{
		auto s = shares_of("SELECT x.g, x.s, y.c FROM (SELECT g, sum(v) s FROM t WHERE k < 500 GROUP BY g) x JOIN "
		                   "(SELECT g, count(n) c FROM t WHERE n IS NULL GROUP BY g) y ON x.g = y.g");
		Expect(s.shares == 1 && s.consumers == std::vector<size_t> {2}, "grouped aggregates, equal groups: one share");
	}
	{
		auto s = shares_of("SELECT k FROM t WHERE k < 10 UNION ALL SELECT k FROM t WHERE k > 990");
		Expect(s.shares == 1 && s.consumers == std::vector<size_t> {2}, "two filtered scans: one share");
	}
	{
		auto s = shares_of("SELECT (SELECT count(*) FROM t) a, (SELECT count(*) FROM u) b");
		Expect(s.shares == 0, "nothing to share: no share");
	}
	{
		// The cover of differing predicates holds their OR and every call under its own FILTER: exported, it reads t
		// once and answers one row with every call.
		con.BeginTransaction();
		auto facts = qod::PlanForFacts(*con.context, "SELECT (SELECT count(*) FROM t WHERE k < 100) a, "
		                                             "(SELECT count(*) FROM t WHERE k >= 900) b");
		Expect(facts.shares.size() == 1, "two counts: one share");
		if (facts.shares.size() == 1) {
			auto sql = SqlOf(con, *facts.shares[0].cover);
			Expect(sql.find("FILTER") != std::string::npos, "the cover's calls carry FILTER: " + sql);
			Expect(sql.find(" OR ") != std::string::npos, "the cover reads the OR of the predicates: " + sql);
		}
		con.Rollback();
	}

	// Every share answers what one node answers: plan B, with its covers and compensations, exported and run, and
	// run as a plan.
	auto same_answers = [&](const std::string &sql, size_t shares, const std::string &what) {
		auto answers = AnswersOf(con, sql);
		Expect(answers.shares == shares, what + ": " + std::to_string(answers.shares) + " share(s)");
		Expect(answers.exported_equal && answers.executed_equal, what + ": one node's answer. " + answers.detail);
		Expect(answers.no_multi_column_filter, what + ": no cover holds a multi-column filter");
		auto consumers = ConsumersOf(con, sql);
		Expect(shares == 0 || consumers.checked > 0, what + ": its consumers are checked");
		for (auto &mismatch : consumers.mismatches) {
			Expect(false, what + ": each consumer answers its own block. " + mismatch);
		}
		for (auto &fault : PairingOf(con, sql).faults) {
			Expect(false, what + ": " + fault);
		}
	};
	same_answers("SELECT (SELECT count(*) FROM t WHERE k < 100) a, (SELECT sum(v) FROM t WHERE k >= 300) b, "
	             "(SELECT avg(n) FROM t WHERE g = 'g1') c",
	             1, "ungrouped aggregates");
	same_answers("SELECT x.g, x.s, y.c FROM (SELECT g, sum(v) s FROM t WHERE k < 500 GROUP BY g) x JOIN "
	             "(SELECT g, count(n) c FROM t WHERE n IS NULL GROUP BY g) y ON x.g = y.g",
	             1, "grouped aggregates");
	same_answers("SELECT x.g, x.s, y.c FROM (SELECT g, sum(v) s FROM t WHERE k < 3 GROUP BY g) x FULL JOIN "
	             "(SELECT g, count(n) c FROM t WHERE k > 990 GROUP BY g) y ON x.g = y.g",
	             1, "grouped aggregates whose own predicates empty some groups: the presence count drops them");
	same_answers("SELECT x.g, x.s, y.s FROM (SELECT g, sum(v) s FROM t WHERE k > 10 GROUP BY g) x JOIN "
	             "(SELECT g, sum(v) s FROM t WHERE k > 10 GROUP BY g) y ON x.g = y.g",
	             1, "the same grouped aggregate twice");
	same_answers("SELECT k FROM t WHERE k < 10 UNION ALL SELECT k FROM t WHERE k > 990", 1, "two filtered scans");
	same_answers("SELECT (SELECT count(*) FROM t WHERE k < 100) a, (SELECT count(*) FROM t WHERE k >= 900) b", 1,
	             "two counts");
	same_answers("SELECT (SELECT count(*) FILTER (WHERE n > 3) FROM t WHERE k < 600) a, "
	             "(SELECT count(*) FROM t WHERE k > 300) b",
	             1, "a call's own FILTER, ANDed with its compensation");
	same_answers("SELECT (SELECT count(*) FROM t JOIN u ON t.k = u.k WHERE w = 1) a, "
	             "(SELECT count(*) FROM t JOIN u ON t.k = u.k WHERE w = 2 AND v > 10) b",
	             1, "a join, other predicates on both sides");
	same_answers("SELECT (SELECT count(*) FROM t WHERE k < 100 AND g = 'g1') a, "
	             "(SELECT count(*) FROM t WHERE k < 100 AND g = 'g2') b",
	             1, "a common predicate and a differing one");
	same_answers("SELECT (SELECT count(*) FROM t WHERE k < 100) a, (SELECT count(*) FROM t) b", 1,
	             "one block with no predicate: the cover reads every row, no OR");
	// Consumers of one type whose answers differ: a compensation spliced at another block's slot would pass every
	// type check and answer the other block's count.
	same_answers("SELECT (SELECT count(*) FROM t WHERE k < 100) a, (SELECT count(*) FROM t WHERE k >= 300) b, "
	             "(SELECT count(*) FROM t WHERE g = 'g1') c",
	             1, "three counts of one type, three answers");
	same_answers("SELECT x.g, x.c, y.c FROM (SELECT g, count(*) c FROM t WHERE k < 50 GROUP BY g) x JOIN "
	             "(SELECT g, count(*) c FROM t WHERE k > 700 GROUP BY g) y ON x.g = y.g",
	             1, "two grouped counts of one type, two answers");
	// A residual under a projection that does not output its column: the cover's projection outputs it too (the
	// Lifter's appended column), and n is NULL on every fourth row, where both residuals are NULL.
	same_answers("SELECT k FROM t WHERE n > 3 UNION ALL SELECT k FROM t WHERE n < 2", 1,
	             "residuals over a column no block outputs, NULL on some rows");
	{
		con.BeginTransaction();
		auto facts = qod::PlanForFacts(*con.context, "SELECT k FROM t WHERE n > 3 UNION ALL SELECT k FROM t WHERE n < 2");
		Expect(facts.shares.size() == 1 && facts.shares[0].cover->types.size() >
		                                       facts.shares[0].consumers[0].op->types.size(),
		       "the cover outputs the residuals' column, which no block outputs");
		con.Rollback();
	}
	same_answers("SELECT (SELECT count(*) FROM t WHERE n > 3) a, (SELECT sum(v) FROM t WHERE n < 2) b", 1,
	             "ungrouped calls whose residuals are NULL on some rows");
	same_answers("SELECT x.g, x.c, y.s FROM (SELECT g, count(*) c FROM t WHERE n > 3 GROUP BY g) x FULL JOIN "
	             "(SELECT g, sum(v) s FROM t WHERE n < 2 GROUP BY g) y ON x.g = y.g",
	             1, "grouped calls whose residuals are NULL on some rows");

	// D4 over casts: a cast raises only when DuckDB bound it able to fail (its error mode, from BoundCastCanThrow).
	// DuckDB's BETWEEN binder casts a DECIMAL(7,2) column to DECIMAL(12,2) against integer bounds, a widening cast,
	// so blocks whose BETWEENs differ share.
	con.Query("CREATE TABLE d AS SELECT (i % 40)::INTEGER AS qty, ((i * 7) % 20000 / 100)::DECIMAL(7,2) AS lp, "
	          "((i * 13) % 1500000 / 100)::DECIMAL(7,2) AS ca, ((i * 3) % 10000 / 100)::DECIMAL(7,2) AS wc "
	          "FROM range(4000) r(i)");
	same_answers("SELECT (SELECT count(*) FROM d WHERE lp BETWEEN 8 AND 18) a, "
	             "(SELECT sum(lp) FROM d WHERE lp BETWEEN 90 AND 100) b",
	             1, "a DECIMAL column under BETWEEN with integer bounds, other ranges");
	{
		// Three blocks of one shape, each with a quantity range and an OR of DECIMAL BETWEENs.
		std::string sql = "SELECT * FROM ";
		std::vector<std::vector<int>> ranges {{0, 5, 8, 459, 57}, {6, 10, 90, 2323, 31}, {11, 15, 142, 12214, 79}};
		for (size_t i = 0; i < ranges.size(); i++) {
			auto &r = ranges[i];
			auto b = "b" + std::to_string(i + 1);
			sql += std::string(i ? ", " : "") + "(SELECT avg(lp) " + b + "_lp, count(lp) " + b +
			       "_cnt, count(DISTINCT lp) " + b + "_cntd FROM d WHERE qty BETWEEN " + std::to_string(r[0]) +
			       " AND " + std::to_string(r[1]) + " AND (lp BETWEEN " + std::to_string(r[2]) + " AND " +
			       std::to_string(r[2]) + " + 10 OR ca BETWEEN " + std::to_string(r[3]) + " AND " +
			       std::to_string(r[3]) + " + 1000 OR wc BETWEEN " + std::to_string(r[4]) + " AND " +
			       std::to_string(r[4]) + " + 20)) " + b;
		}
		same_answers(sql, 1, "averages, counts and distinct counts under DECIMAL BETWEENs, other ranges");
	}
	// A cast that may fail stays refused where predicates differ: a narrowing one (v reaches 1248.75, past
	// DECIMAL(5,2), on the rows the other block reads), whatever the rows of its own block.
	{
		auto sql = std::string("SELECT (SELECT sum(CAST(v AS DECIMAL(5,2))) FROM t WHERE k < 100) a, "
		                       "(SELECT count(*) FROM t WHERE k > 900) b");
		Expect(GroupsOf(con, sql).empty(), "a narrowing cast where predicates differ: no group");
		Expect(!con.Query(sql)->HasError(), "a narrowing cast where predicates differ: one node answers");
	}
	// So does a TRY_CAST between alias types: an extension implements it, and DuckDB marks it able to throw (a JSON
	// key that fails a MAP's key type). A TRY_CAST of built-in types, which DuckDB binds unable to fail, groups.
	{
		auto loaded = con.Query("LOAD json");
		if (loaded->HasError()) {
			auto required = std::getenv("QOD_NODE_REQUIRE_JSON");
			Expect(!(required && std::string(required) == "1"),
			       "the json extension loads (QOD_NODE_REQUIRE_JSON=1): " + loaded->GetError());
			std::cerr << "SKIP the TRY_CAST of an alias type: the json extension does not load" << std::endl;
		} else {
			con.Query("CREATE TABLE jt AS SELECT i::BIGINT AS k, ('{\"' || i::VARCHAR || '\": 1}')::JSON AS j "
			          "FROM range(100) r(i)");
			Expect(GroupsOf(con, "SELECT (SELECT count(TRY_CAST(j AS MAP(INTEGER, INTEGER))) FROM jt WHERE k < 10) a, "
			                     "(SELECT count(*) FROM jt WHERE k > 50) b")
			           .empty(),
			       "a TRY_CAST of an alias type where predicates differ: no group");
			Expect(GroupsOf(con, "SELECT (SELECT count(TRY_CAST(k AS INTEGER)) FROM jt WHERE k < 10) a, "
			                     "(SELECT count(*) FROM jt WHERE k > 50) b") == Groups {{2, false}},
			       "a TRY_CAST of built-in types where predicates differ: one group");
		}
	}

	// D4 over CASE: the node runs each THEN over the rows its WHEN keeps and the ELSE over the rest, and raises
	// nothing of its own, so a CASE whose parts raise nothing shares.
	same_answers("SELECT (SELECT sum(CASE WHEN n > 3 THEN v ELSE 0 END) FROM t WHERE k < 600) a, "
	             "(SELECT count(*) FROM t WHERE k > 300) b",
	             1, "a CASE argument whose parts raise nothing, other predicates");
	same_answers("SELECT x.g, x.s, y.c FROM (SELECT g, sum(CASE WHEN n > 3 THEN v ELSE 0 END) s FROM t WHERE k < 500 "
	             "GROUP BY g) x FULL JOIN (SELECT g, count(*) c FROM t WHERE k > 700 GROUP BY g) y ON x.g = y.g",
	             1, "grouped, a CASE argument whose parts raise nothing, other predicates");
	// A THEN that may raise stays refused, though its WHEN holds on no row of its own block: a cover runs the WHEN
	// over every block's rows, so the THEN over rows of another block where it holds.
	Expect(GroupsOf(con, "SELECT (SELECT sum(CASE WHEN k > 0 THEN CAST(g AS INTEGER) ELSE 0 END) FROM t "
	                     "WHERE k < 0) a, (SELECT count(*) FROM t WHERE k > 10) b")
	           .empty(),
	       "a THEN that may raise, its block with no row: no group");
	con.Query("CREATE TABLE cs AS SELECT i::BIGINT AS a, (999 - i)::BIGINT AS b, 'x' || i::VARCHAR AS s "
	          "FROM range(1000) r(i)");
	{
		auto sql = std::string("SELECT (SELECT sum(CASE WHEN a > b THEN CAST(s AS INTEGER) ELSE 0 END) FROM cs "
		                       "WHERE a < b) x, (SELECT count(*) FROM cs WHERE a > b) y");
		Expect(GroupsOf(con, sql).empty(), "a THEN that may raise where its block's WHEN never holds: no group");
		Expect(!con.Query(sql)->HasError(),
		       "a THEN that may raise where its block's WHEN never holds: one node answers");
	}
	same_answers("SELECT (SELECT sum(CASE WHEN a > b THEN a ELSE 0 END) FROM cs WHERE a < b) x, "
	             "(SELECT count(*) FROM cs WHERE a > b) y",
	             1, "the same blocks with a THEN that raises nothing");

	// A predicate over two columns is also pushed into the get as a multi-column filter, which only prunes row groups
	// whose zone maps exclude it (the predicate stays in the filter above). One block's must not prune the cover: with
	// k always above w, `k < w` would skip every row group the other block reads.
	con.Query("CREATE TABLE m AS SELECT (1000 + i)::BIGINT AS k, (i % 10)::BIGINT AS w FROM range(1000) r(i)");
	same_answers("SELECT (SELECT count(*) FROM m WHERE k < w) a, (SELECT count(*) FROM m WHERE k > w) b", 1,
	             "two multi-column predicates");
	// One block with a predicate over two columns and one without: a filter operator in one region only, so the
	// skeletons differ and there is no group.
	same_answers("SELECT (SELECT count(*) FROM m WHERE k < w) a, (SELECT count(*) FROM m WHERE k > 1500) b", 0,
	             "a multi-column predicate in one block only");

	// A materialized CTE's definition is never a share's consumer: the writer and the planner name that operator, so
	// it stays in plan A. A block inside a definition, below its root, may still be one. Judged on facts.shares
	// against the definitions of the final plan A, the plan the writer splices: a pass after the finder (LIMIT_PUSHDOWN
	// swapping a limit and the projection above it) can make a block found below a definition's root its root.
	struct InDefinitions {
		size_t shares = 0;
		size_t definitions = 0; // consumers that are a materialized CTE's definition
		size_t inside = 0;      // consumers under a materialized CTE's definition, not its root
	};
	auto in_definitions = [&](const std::string &sql) {
		con.BeginTransaction();
		auto facts = qod::PlanForFacts(*con.context, sql);
		InDefinitions out;
		Expect(facts.refusal.empty(), sql + ": the statement has facts");
		if (facts.refusal.empty()) {
			std::vector<duckdb::LogicalOperator *> definitions;
			std::function<void(duckdb::LogicalOperator &)> walk = [&](duckdb::LogicalOperator &op) {
				if (op.type == duckdb::LogicalOperatorType::LOGICAL_MATERIALIZED_CTE) {
					definitions.push_back(op.children[0].get());
				}
				for (auto &child : op.children) {
					walk(*child);
				}
			};
			walk(*facts.plan);
			std::function<bool(duckdb::LogicalOperator &, const duckdb::LogicalOperator *)> reaches =
			    [&](duckdb::LogicalOperator &from, const duckdb::LogicalOperator *target) {
				    if (&from == target) {
					    return true;
				    }
				    for (auto &child : from.children) {
					    if (reaches(*child, target)) {
						    return true;
					    }
				    }
				    return false;
			    };
			out.shares = facts.shares.size();
			for (auto &share : facts.shares) {
				for (auto &consumer : share.consumers) {
					for (auto *definition : definitions) {
						if (consumer.op == definition) {
							out.definitions++;
						} else if (reaches(*definition, consumer.op)) {
							out.inside++;
						}
					}
				}
			}
		}
		con.Rollback();
		return out;
	};
	for (auto materialized : {true, false}) {
		auto with = std::string(materialized ? " AS MATERIALIZED (" : " AS (");
		auto sql = "WITH a" + with + "SELECT k FROM t WHERE k < 10), b" + with +
		           "SELECT k FROM t WHERE k > 990) SELECT * FROM a UNION ALL SELECT * FROM b";
		Expect(in_definitions(sql).definitions == 0, sql + ": no consumer is a CTE definition");
	}
	{
		auto sql = std::string("WITH a AS MATERIALIZED (SELECT k FROM t WHERE k < 10), b AS MATERIALIZED (SELECT k "
		                       "FROM t WHERE k > 990) SELECT * FROM a UNION ALL SELECT * FROM b");
		Expect(in_definitions(sql).shares == 0, "two materialized definitions alike: no share");
		same_answers(sql, 0, "two materialized definitions alike");
	}
	for (auto &sql : std::vector<std::string> {
	         "WITH a AS MATERIALIZED (SELECT count(*) AS c FROM t WHERE k < 100), b AS MATERIALIZED (SELECT sum(v) "
	         "AS s FROM t WHERE k > 900) SELECT * FROM a, b",
	         "WITH a AS MATERIALIZED (SELECT g, count(*) AS c FROM t WHERE k < 100 GROUP BY g), b AS MATERIALIZED "
	         "(SELECT g, sum(v) AS s FROM t WHERE k > 900 GROUP BY g) SELECT * FROM a JOIN b USING (g)",
	         "WITH a AS MATERIALIZED (SELECT count(*) AS c FROM t WHERE k < 100) SELECT a.c, (SELECT sum(v) FROM t "
	         "WHERE k > 900) AS s FROM a, a a2"}) {
		Expect(in_definitions(sql).definitions == 0, sql + ": no consumer is a CTE definition");
	}
	// A constant LIMIT in each definition: the projection over it is a block where the finder runs, and LIMIT_PUSHDOWN
	// then puts the limit under it, so the projection becomes the definition's root. The share is dropped, not the
	// statement. The plain form is referenced twice, so its CTEs stay materialized.
	for (auto &sql : std::vector<std::string> {
	         "WITH a AS MATERIALIZED (SELECT k FROM t WHERE k < 10 LIMIT 3), b AS MATERIALIZED (SELECT k FROM t "
	         "WHERE k > 990 LIMIT 3) SELECT * FROM a UNION ALL SELECT * FROM b",
	         "WITH a AS (SELECT k FROM t WHERE k < 10 LIMIT 3), b AS (SELECT k FROM t WHERE k > 990 LIMIT 3) "
	         "SELECT * FROM a, a a2, b, b b2"}) {
		auto found = in_definitions(sql);
		Expect(found.definitions == 0, sql + ": no consumer is a CTE definition (" +
		                                   std::to_string(found.definitions) + " are)");
		same_answers(sql, 0, "a limit under each definition's projection");
	}
	{
		// The definition's root is a union, so its two scans are blocks below it: they are a share's consumers, and the
		// share answers what one node answers.
		auto sql = std::string("WITH a AS MATERIALIZED (SELECT k FROM t WHERE k < 10 UNION ALL SELECT k FROM t "
		                       "WHERE k > 990) SELECT * FROM a");
		auto found = in_definitions(sql);
		Expect(found.shares == 1 && found.inside == 2 && found.definitions == 0,
		       "blocks inside a CTE definition, below its root: one share of two");
		same_answers(sql, 1, "blocks inside a CTE definition, below its root");
	}

	// Blocks topped by a join, every output read: BUILD_SIDE_PROBE_SIDE, after the hook, may swap a join's children,
	// which reorders its output columns (each keeps its binding). In plan B the cover's top is such a join and a CTE
	// reference reads its definition by position; in plan A each consumer is one, flipped on its own. Both sides of
	// each join read nation, so their outputs are all BIGINT and a column read in the wrong place passes every type
	// and width check.
	con.Query("CREATE TABLE nation AS SELECT i::BIGINT AS n_nationkey, ([0, 1, 1, 1, 4, 0, 3, 3, 2, 2, 4, 4, 2, 4, 0, 0, "
	          "0, 1, 2, 3, 4, 2, 3, 3, 1])[i + 1]::BIGINT AS n_regionkey FROM range(25) r(i)");
	std::vector<std::pair<std::string, std::string>> flipped {
	    {"SELECT 1 AS t, b.n_regionkey AS g1, a.n_nationkey AS g2, count(b.n_nationkey) AS c1, "
	     "count(a.n_regionkey) AS c2 FROM nation b JOIN nation a ON b.n_nationkey = a.n_regionkey "
	     "WHERE b.n_regionkey = 0 GROUP BY b.n_regionkey, a.n_nationkey UNION ALL SELECT 2 AS t, "
	     "a.n_nationkey AS g1, b.n_regionkey AS g2, count(b.n_nationkey) AS c1, count(a.n_regionkey) AS c2 "
	     "FROM nation b JOIN nation a ON b.n_nationkey = a.n_regionkey WHERE b.n_regionkey = 1 "
	     "GROUP BY a.n_nationkey, b.n_regionkey",
	     "joins under GROUP BYs of other key orders, every output read"},
	    {"SELECT 1 AS t, b.n_regionkey AS g1, a.n_nationkey AS g2, b.n_nationkey AS k1, a.n_regionkey AS k2 "
	     "FROM nation b JOIN nation a ON b.n_nationkey = a.n_regionkey WHERE b.n_regionkey = 0 GROUP BY ALL "
	     "UNION ALL SELECT 2 AS t, a.n_nationkey AS g1, b.n_regionkey AS g2, b.n_nationkey AS k1, "
	     "a.n_regionkey AS k2 FROM nation b JOIN nation a ON b.n_nationkey = a.n_regionkey "
	     "WHERE b.n_regionkey = 1 GROUP BY ALL",
	     "joins under GROUP BY ALL, every output read"},
	    {"SELECT 1 AS t, b.n_regionkey AS g1, a.n_nationkey AS g2, b.n_nationkey AS k1, a.n_regionkey AS k2, "
	     "count(*) AS c FROM nation b JOIN nation a ON b.n_nationkey = a.n_regionkey WHERE b.n_regionkey = 0 "
	     "GROUP BY b.n_regionkey, a.n_nationkey, b.n_nationkey, a.n_regionkey UNION ALL SELECT 2 AS t, "
	     "a.n_nationkey AS g1, b.n_regionkey AS g2, b.n_nationkey AS k1, a.n_regionkey AS k2, count(*) "
	     "FROM nation b JOIN nation a ON b.n_nationkey = a.n_regionkey WHERE b.n_regionkey = 1 "
	     "GROUP BY a.n_nationkey, b.n_regionkey, b.n_nationkey, a.n_regionkey",
	     "joins under a count of every pair, every output read"}};
	for (auto &query : flipped) {
		same_answers(query.first, 1, query.second);
		// The case the pairing exists for: some consumer's join was flipped after the hook, so its compensation was
		// put in the flipped order.
		Expect(PairingOf(con, query.first).moved > 0, query.second + ": a consumer's columns moved after the hook");
	}

	// The identity guard: plan B's groups, gets and blocks are paired with plan A's only when they are the same ones of
	// the statement. Each change below leaves plan A's record describing a plan A that is not the one PlanShares meets,
	// in a way the types cannot tell (every block answers one BIGINT), so only the guard keeps the share away.
	auto two_groups = std::string("SELECT (SELECT count(*) FROM t WHERE k < 100) a, (SELECT count(*) FROM t WHERE "
	                              "k >= 900) b, (SELECT count(*) FROM u WHERE w = 1) c, (SELECT count(*) FROM u WHERE "
	                              "w = 2) d");
	auto one_group = std::string("SELECT (SELECT count(*) FROM t WHERE k < 100) a, (SELECT count(*) FROM t WHERE "
	                             "k >= 900) b");
	auto unchanged = [](std::vector<qod::ShareGroup> &, std::map<duckdb::idx_t, qod::ScanOf> &) {};
	Expect(SharesWith(con, two_groups, unchanged) == 2, "two groups as recorded: two shares");
	Expect(SharesWith(con, one_group, unchanged) == 1, "one group as recorded: one share");
	Expect(SharesWith(con, two_groups,
	                  [](std::vector<qod::ShareGroup> &groups, std::map<duckdb::idx_t, qod::ScanOf> &) {
		                  // Each group keeps its skeleton and `identical`, so SameGroups reads them as before.
		                  for (size_t i = 0; i < groups[0].blocks.size(); i++) {
			                  SwapBlocks(groups[0], i, groups[1], i);
		                  }
	                  }) == 0,
	       "two groups' blocks swapped, with their gets, FULL signatures and orders: no share (SameBlocks)");
	Expect(SharesWith(con, one_group,
	                  [](std::vector<qod::ShareGroup> &groups, std::map<duckdb::idx_t, qod::ScanOf> &) {
		                  SwapBlocks(groups[0], 0, groups[0], 1);
	                  }) == 0,
	       "one group's blocks reordered, with their gets, FULL signatures and orders: no share (SameBlocks)");
	Expect(SharesWith(con, one_group,
	                  [](std::vector<qod::ShareGroup> &, std::map<duckdb::idx_t, qod::ScanOf> &gets) {
		                  std::map<duckdb::idx_t, qod::ScanOf> shifted;
		                  for (auto &entry : gets) {
			                  shifted[entry.first + 1] = entry.second;
		                  }
		                  gets = std::move(shifted);
	                  }) == 0,
	       "plan A's gets shifted by one: no share (SameGets)");
	Expect(SharesWith(con, two_groups,
	                  [](std::vector<qod::ShareGroup> &groups, std::map<duckdb::idx_t, qod::ScanOf> &) {
		                  std::swap(groups[0].skeleton, groups[1].skeleton);
	                  }) == 0,
	       "two groups' skeletons swapped, their blocks left: no share (SameGroups)");

	if (failures) {
		std::cerr << failures << " failure(s)" << std::endl;
		return 1;
	}
	return 0;
}
