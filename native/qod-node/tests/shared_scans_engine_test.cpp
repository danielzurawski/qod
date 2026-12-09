// Engine tests for shared scans (shared_scans.hpp): the groups a statement offers, and (Task 4) the covers and
// compensations built for them. Built with -DQOD_NODE_TESTS=ON.
#include "facts_plan.hpp"
#include "shared_scans.hpp"

#include "duckdb.hpp"

#include <iostream>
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

	if (failures) {
		std::cerr << failures << " failure(s)" << std::endl;
		return 1;
	}
	return 0;
}
