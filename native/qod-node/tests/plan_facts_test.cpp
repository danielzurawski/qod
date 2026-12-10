// Tests for plan facts v2 (plan_facts.hpp) on a plain DuckDB: every operator of the closed list described with
// the members the planner reads, every refusal, the columns the caller's column policies cover, the hash, and
// a DuckLake table (skipped when ducklake does not load, unless QOD_NODE_REQUIRE_DUCKLAKE=1).

#include "crypto.hpp"
#include "facts_plan.hpp"
#include "json_writer.hpp"
#include "plan_facts.hpp"
#include "row_policies.hpp"
#include "duckdb.hpp"
#include "duckdb/common/enum_util.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/transaction/meta_transaction.hpp"

#include <chrono>
#include <cstdlib>
#include <filesystem>
#include <iostream>
#include <map>
#include <set>
#include <string>
#include <thread>
#include <vector>

namespace {

int failures = 0;

void Expect(bool condition, const std::string &what) {
	if (!condition) {
		std::cerr << "FAIL: " << what << std::endl;
		failures++;
	}
}

std::string Text(const qod::JsonValue &value) {
	return qod::CanonicalJson(value);
}

//! The facts of `sql` on `con`, with the caller's column `policies` and `row_policies`; a throw is a failure and
//! answers null.
qod::JsonValue FactsOf(duckdb::Connection &con, const std::string &sql,
                       const std::vector<qod::ColumnPolicy> &policies = {},
                       const std::vector<qod::RowPolicy> &row_policies = {}) {
	qod::JsonValue facts;
	try {
		con.context->RunFunctionInTransaction([&] {
			auto plan = qod::PlanForFacts(*con.context, sql);
			facts = qod::DescribePlanFacts(*con.context, plan, policies, row_policies);
		});
	} catch (std::exception &error) {
		std::cerr << "FAIL: " << sql << " threw: " << error.what() << std::endl;
		failures++;
	}
	return facts;
}

//! FactsOf under a ClockPin set to `clock` (a facts answer's "clock" member), in a transaction of its own.
qod::JsonValue PinnedFactsOf(duckdb::Connection &con, const std::string &sql, const qod::JsonValue &clock) {
	qod::JsonValue facts;
	try {
		con.context->RunFunctionInTransaction([&] {
			qod::ClockPin pin(*con.context, qod::FactsClock {clock.object.at("start").integer,
			                                                 clock.object.at("timeZone").string,
			                                                 clock.object.at("calendar").string});
			auto plan = qod::PlanForFacts(*con.context, sql);
			facts = qod::DescribePlanFacts(*con.context, plan, {}, {});
		});
	} catch (std::exception &error) {
		std::cerr << "FAIL: " << sql << " (pinned) threw: " << error.what() << std::endl;
		failures++;
	}
	return facts;
}

std::string RefusalOf(const qod::JsonValue &facts) {
	auto found = facts.object.find("refusal");
	return found == facts.object.end() ? "<absent>" : found->second.string;
}

void ExpectRefusal(duckdb::Connection &con, const std::string &sql, const std::string &refusal) {
	auto facts = FactsOf(con, sql);
	Expect(RefusalOf(facts) == refusal, sql + ": refusal \"" + RefusalOf(facts) + "\", expected \"" + refusal + "\"");
	Expect(facts.object.size() == 2, sql + ": a refused answer holds only v and refusal");
}

//! The operators of `type`.
std::vector<const qod::JsonValue *> Ops(const qod::JsonValue &facts, const std::string &type) {
	std::vector<const qod::JsonValue *> out;
	auto found = facts.object.find("operators");
	if (found == facts.object.end()) {
		return out;
	}
	for (auto &op : found->second.array) {
		if (op.object.at("type").string == type) {
			out.push_back(&op);
		}
	}
	return out;
}

const qod::JsonValue &Column(const qod::JsonValue &facts, int64_t id) {
	return facts.object.at("columns").array.at(static_cast<size_t>(id));
}

//! "<table>.<column>" a key reads, through its column's source; "" for an expression key.
std::string SourceOf(const qod::JsonValue &facts, const qod::JsonValue &key) {
	auto col = key.object.find("col");
	if (col == key.object.end()) {
		return "";
	}
	auto &column = Column(facts, col->second.integer);
	auto source = column.object.find("source");
	if (source == column.object.end()) {
		return "";
	}
	auto &get = facts.object.at("operators").array.at(static_cast<size_t>(source->second.object.at("op").integer));
	return get.object.at("table").string + "." + source->second.object.at("column").string;
}

void CheckOperatorNames() {
	std::set<std::string> described;
	for (int i = 0; i < 256; i++) {
		auto type = static_cast<duckdb::LogicalOperatorType>(i);
		std::string name;
		try {
			name = duckdb::EnumUtil::ToString(type);
		} catch (std::exception &) {
			continue;
		}
		std::string refusal;
		auto facts_name = qod::PlanFactsOperatorName(type, refusal);
		Expect(facts_name.empty() != refusal.empty(), name + ": either described or refused");
		if (!facts_name.empty()) {
			described.insert(name);
		}
	}
	std::set<std::string> expected {
	    "LOGICAL_GET",         "LOGICAL_FILTER",       "LOGICAL_PROJECTION",       "LOGICAL_AGGREGATE_AND_GROUP_BY",
	    "LOGICAL_COMPARISON_JOIN", "LOGICAL_DELIM_JOIN", "LOGICAL_DELIM_GET",      "LOGICAL_ANY_JOIN",
	    "LOGICAL_CROSS_PRODUCT", "LOGICAL_WINDOW",     "LOGICAL_ORDER_BY",         "LOGICAL_TOP_N",
	    "LOGICAL_LIMIT",       "LOGICAL_DISTINCT",     "LOGICAL_UNION",            "LOGICAL_EXCEPT",
	    "LOGICAL_INTERSECT",   "LOGICAL_MATERIALIZED_CTE", "LOGICAL_CTE_REF",      "LOGICAL_EMPTY_RESULT",
	    "LOGICAL_DUMMY_SCAN"};
	Expect(described == expected, "the closed operator list");
}

} // namespace

int main() {
	CheckOperatorNames();

	duckdb::DuckDB db(nullptr);
	duckdb::Connection con(db);
	con.Query("CREATE TABLE t AS SELECT range::INTEGER AS k, (range % 7)::INTEGER AS g, range * 0.5 AS v FROM range(100)");
	con.Query("CREATE TABLE u AS SELECT range::INTEGER AS k, (range % 7)::INTEGER AS w FROM range(50)");
	con.Query("CREATE TABLE ev AS SELECT range::INTEGER AS k, {'a': (range % 10)::INTEGER} AS s FROM range(100)");
	con.Query("CREATE VIEW pv AS SELECT k, g FROM t");
	con.Query("CREATE SECURE VIEW sv AS SELECT k FROM t");

	// ---- the envelope
	auto constant = FactsOf(con, "SELECT 42 AS answer");
	Expect(constant.object.at("v").integer == qod::kPlanFactsVersion && qod::kPlanFactsVersion == 6, "version 6");
	Expect(constant.object.count("shares") && Text(constant.object.at("shares")) == "[]",
	       "shares is always present, empty when nothing is shared");
	Expect(RefusalOf(constant).empty(), "no refusal");
	Expect(Text(constant.object.at("schema")) == R"([{"name":"answer","type":"INTEGER"}])", "the schema");
	Expect(constant.object.at("result").array.size() == 1, "one result column");
	auto &root = constant.object.at("operators").array.at(static_cast<size_t>(constant.object.at("root").integer));
	Expect(root.object.at("id").integer == constant.object.at("root").integer, "an operator's index is its id");
	Expect(Text(root.object.at("output")) == Text(constant.object.at("result")), "the result is the root's output");
	Expect(Ops(constant, "dummy_scan").size() == 1, "a constant reads a dummy scan");
	Expect(constant.object.at("hash").string.size() == 64, "a SHA-256 hash");

	// ---- a get: identity, kind, filters, keys, lineage; an aggregate
	auto grouped = FactsOf(con, "SELECT g, sum(v) AS s FROM t WHERE k < 50 GROUP BY g");
	auto gets = Ops(grouped, "get");
	Expect(gets.size() == 1, "one get");
	if (gets.size() == 1) {
		auto &get = *gets[0];
		Expect(get.object.at("catalog").string == "memory" && get.object.at("schema").string == "main" &&
		           get.object.at("table").string == "t",
		       "the get's table");
		Expect(get.object.at("kind").string == "duckdb", "a DuckDB table's kind: " + get.object.at("kind").string);
		Expect(Text(get.object.at("filters")) == R"([{"column":"k","op":"<","type":"INTEGER","value":"50"}])",
		       "the pushed filter: " + Text(get.object.at("filters")));
		Expect(Text(get.object.at("keys")) == R"(["g"])", "the group key is the get's key");
		Expect(Text(get.object.at("masked")) == "[]", "nothing masked");
	}
	auto aggregates = Ops(grouped, "aggregate");
	Expect(aggregates.size() == 1, "one aggregate");
	if (aggregates.size() == 1) {
		auto &aggregate = *aggregates[0];
		auto &groups = aggregate.object.at("groups").array;
		Expect(groups.size() == 1 && SourceOf(grouped, groups[0].object.at("key")) == "t.g", "group by t.g");
		auto &calls = aggregate.object.at("aggregates").array;
		Expect(calls.size() == 1 && calls[0].object.at("function").string == "sum" &&
		           !calls[0].object.at("distinct").boolean,
		       "sum, not distinct");
		if (groups.size() == 1) {
			auto &out = Column(grouped, groups[0].object.at("column").integer);
			Expect(out.object.count("from") == 1, "a group of a bare column passes it through");
		}
	}

	// ---- joins
	auto joined = FactsOf(con, "SELECT t.k, u.w FROM t JOIN u ON t.k = u.k");
	auto joins = Ops(joined, "comparison_join");
	Expect(joins.size() == 1, "one comparison join");
	if (joins.size() == 1) {
		auto &join = *joins[0];
		Expect(join.object.at("joinType").string == "inner", "an inner join");
		auto &conditions = join.object.at("conditions").array;
		Expect(conditions.size() == 1, "one condition");
		if (conditions.size() == 1) {
			auto &condition = conditions[0];
			Expect(condition.object.at("op").string == "=", "an equality");
			Expect(condition.object.at("hashType").string == "INTEGER", "its hash type");
			std::set<std::string> sides {SourceOf(joined, condition.object.at("left")),
			                             SourceOf(joined, condition.object.at("right"))};
			Expect(sides == std::set<std::string> {"t.k", "u.k"}, "it compares t.k with u.k");
		}
	}
	for (auto *get : Ops(joined, "get")) {
		Expect(Text(get->object.at("keys")) == R"(["k"])", "each side's join key");
	}
	auto not_in = FactsOf(con, "SELECT k FROM t WHERE k NOT IN (SELECT k FROM u)");
	bool null_aware = false;
	for (auto *join : Ops(not_in, "comparison_join")) {
		if (join->object.at("joinType").string == "mark") {
			null_aware = join->object.at("nullAware").boolean && join->object.count("mark") == 1;
		}
	}
	Expect(null_aware, "NOT IN keeps a null-aware mark join");
	Expect(Ops(FactsOf(con, "SELECT * FROM t, u"), "cross_product").size() == 1, "a cross product");

	// ---- a full join's merged keys (format 6 "merge")
	{
		const std::string joined = " FROM (SELECT k, sum(v) AS s FROM t GROUP BY k) x FULL JOIN (SELECT k, count(*) AS c "
		                           "FROM u GROUP BY k) y ON x.k = y.k";
		// The full join's two key columns, as its one condition names them.
		auto keys_of = [](const qod::JsonValue &facts) {
			std::set<int64_t> keys;
			auto joins = Ops(facts, "comparison_join");
			if (joins.size() == 1) {
				auto &condition = joins[0]->object.at("conditions").array.at(0);
				keys.insert(condition.object.at("left").object.at("col").integer);
				keys.insert(condition.object.at("right").object.at("col").integer);
			}
			return keys;
		};
		// Every column's "merge", in column order.
		auto merges_of = [](const qod::JsonValue &facts) {
			std::vector<std::vector<int64_t>> merges;
			for (auto &column : facts.object.at("columns").array) {
				auto found = column.object.find("merge");
				if (found != column.object.end()) {
					std::vector<int64_t> ids;
					for (auto &id : found->second.array) {
						ids.push_back(id.integer);
					}
					merges.push_back(ids);
				}
			}
			return merges;
		};
		// Each form, x's key first then y's: one merge naming the join's two keys.
		std::map<std::string, std::vector<int64_t>> first;
		for (auto &select : std::vector<std::string> {
		         "COALESCE(x.k, y.k)", "COALESCE(y.k, x.k)", "CASE WHEN x.k IS NOT NULL THEN x.k ELSE y.k END",
		         "CASE WHEN y.k IS NOT NULL THEN y.k ELSE x.k END", "CASE WHEN y.k IS NULL THEN x.k ELSE y.k END"}) {
			auto facts = FactsOf(con, "SELECT " + select + " AS m, x.s, y.c" + joined);
			auto merges = merges_of(facts);
			auto keys = keys_of(facts);
			Expect(keys.size() == 2 && merges.size() == 1 && merges[0].size() == 2 &&
			           std::set<int64_t>(merges[0].begin(), merges[0].end()) == keys,
			       select + ": one merge of the full join's two keys");
			if (merges.size() == 1) {
				first[select] = merges[0];
			}
		}
		// The column taken first is named first: x's in the forms that take x first, y's otherwise.
		auto x_first = first["COALESCE(x.k, y.k)"];
		auto y_first = first["COALESCE(y.k, x.k)"];
		Expect(first["CASE WHEN x.k IS NOT NULL THEN x.k ELSE y.k END"] == x_first, "IS NOT NULL takes its column first");
		Expect(y_first == std::vector<int64_t>(x_first.rbegin(), x_first.rend()), "COALESCE(y, x) names y's key first");
		Expect(first["CASE WHEN y.k IS NOT NULL THEN y.k ELSE x.k END"] == y_first, "IS NOT NULL on y takes y first");
		// CASE WHEN y IS NULL THEN x ELSE y END answers y unless y is NULL: y first, its ELSE.
		Expect(first["CASE WHEN y.k IS NULL THEN x.k ELSE y.k END"] == y_first, "IS NULL takes its ELSE first");
		// Anything else merges nothing.
		for (auto &select : std::vector<std::string> {
		         "COALESCE(x.k, y.k, 0)", "CASE WHEN x.k IS NOT NULL THEN y.k ELSE x.k END",
		         "CASE WHEN x.k > 3 THEN x.k ELSE y.k END", "COALESCE(x.k::BIGINT, y.k::BIGINT)",
		         "COALESCE(x.k, x.k + 1)", "CASE WHEN x.k IS NOT NULL THEN x.k WHEN y.k > 0 THEN y.k ELSE 0 END"}) {
			auto facts = FactsOf(con, "SELECT " + select + " AS m, x.s, y.c" + joined);
			Expect(merges_of(facts).empty(), select + ": no merge");
		}
		// One column twice, in each form, merges nothing: a merge names two distinct columns, and the manager refuses
		// the whole statement's facts over any other (facts_unreadable), so the column is left unmarked.
		for (auto &select : std::vector<std::string> {"COALESCE(x.k, x.k)",
		                                              "CASE WHEN x.k IS NOT NULL THEN x.k ELSE x.k END",
		                                              "CASE WHEN x.k IS NULL THEN x.k ELSE x.k END"}) {
			auto facts = FactsOf(con, "SELECT " + select + " AS m, x.s, y.c" + joined);
			Expect(merges_of(facts).empty(), select + ": one column twice, no merge");
		}
		// A merged column comes after the two it names.
		auto facts = FactsOf(con, "SELECT COALESCE(x.k, y.k) AS m, x.s, y.c" + joined);
		auto &columns = facts.object.at("columns").array;
		for (size_t i = 0; i < columns.size(); i++) {
			auto found = columns[i].object.find("merge");
			if (found != columns[i].object.end()) {
				for (auto &id : found->second.array) {
					Expect(id.integer < static_cast<int64_t>(i), "a merge names columns before its own");
				}
			}
		}
	}

	// ---- window, order, top-n, limit, distinct, set operations, CTEs, empty result
	auto windowed = FactsOf(con, "SELECT k, sum(v) OVER (PARTITION BY g ORDER BY k) AS s FROM t");
	auto windows = Ops(windowed, "window");
	Expect(windows.size() == 1, "one window");
	if (windows.size() == 1) {
		auto &w = windows[0]->object.at("windows").array;
		Expect(w.size() == 1 && w[0].object.at("function").string == "sum", "a windowed sum");
		Expect(w.size() == 1 && w[0].object.at("partitions").array.size() == 1 &&
		           SourceOf(windowed, w[0].object.at("partitions").array[0]) == "t.g",
		       "partitioned by t.g");
		Expect(w.size() == 1 && w[0].object.at("orders").array.size() == 1, "ordered by one key");
	}
	auto top_facts = FactsOf(con, "SELECT k FROM t ORDER BY v DESC LIMIT 5");
	auto top = Ops(top_facts, "top_n");
	Expect(top.size() == 1 && top[0]->object.at("limit").integer == 5 && top[0]->object.at("offset").integer == 0,
	       "a top-n of 5");
	Expect(top.size() == 1 && top[0]->object.at("orders").array[0].object.at("order").string == "DESCENDING",
	       "descending");
	auto limited_facts = FactsOf(con, "SELECT k FROM t LIMIT 3 OFFSET 2");
	auto limited = Ops(limited_facts, "limit");
	Expect(limited.size() == 1 && limited[0]->object.at("limit").integer == 3 &&
	           limited[0]->object.at("offset").integer == 2,
	       "LIMIT 3 OFFSET 2");
	Expect(Ops(FactsOf(con, "SELECT k FROM t ORDER BY k"), "order").size() == 1, "an order");
	auto nullspelled_facts = FactsOf(con, "SELECT k FROM t ORDER BY k DESC NULLS FIRST");
	auto nullspelled = Ops(nullspelled_facts, "order");
	Expect(nullspelled.size() == 1 && nullspelled[0]->object.at("orders").array[0].object.at("order").string == "DESCENDING" &&
	           nullspelled[0]->object.at("orders").array[0].object.at("nulls").string == "NULLS_FIRST",
	       "DESC NULLS FIRST is spelled as the format does");
	auto nullplain_facts = FactsOf(con, "SELECT k FROM t ORDER BY k");
	auto nullplain = Ops(nullplain_facts, "order");
	Expect(nullplain.size() == 1 && nullplain[0]->object.at("orders").array[0].object.at("order").string == "ASCENDING" &&
	           nullplain[0]->object.at("orders").array[0].object.at("nulls").string == "NULLS_LAST",
	       "ORDER BY k is ASCENDING NULLS_LAST");
	auto distinct_facts = FactsOf(con, "SELECT DISTINCT ON (g) g, k FROM t ORDER BY g, k");
	auto distinct = Ops(distinct_facts, "distinct");
	Expect(distinct.size() == 1 && distinct[0]->object.at("distinctType").string == "distinct_on" &&
	           distinct[0]->object.at("on").array.size() == 1,
	       "DISTINCT ON one key");
	auto unioned_facts = FactsOf(con, "SELECT k FROM t UNION ALL SELECT k FROM u");
	auto unioned = Ops(unioned_facts, "set_operation");
	Expect(unioned.size() == 1 && unioned[0]->object.at("setOp").string == "union" &&
	           unioned[0]->object.at("all").boolean,
	       "UNION ALL");
	auto except_facts = FactsOf(con, "SELECT k FROM t EXCEPT SELECT k FROM u");
	auto except = Ops(except_facts, "set_operation");
	Expect(except.size() == 1 && except[0]->object.at("setOp").string == "except" &&
	           !except[0]->object.at("all").boolean,
	       "EXCEPT");
	auto cte = FactsOf(con, "WITH c AS MATERIALIZED (SELECT g, sum(v) AS s FROM t GROUP BY g) "
	                        "SELECT a.g, b.s FROM c a JOIN c b ON a.g = b.g");
	auto materialized = Ops(cte, "materialized_cte");
	auto refs = Ops(cte, "cte_ref");
	Expect(materialized.size() == 1 && refs.size() == 2, "one materialized CTE read twice");
	for (auto *ref : refs) {
		Expect(!materialized.empty() &&
		           ref->object.at("cteId").integer == materialized[0]->object.at("cteId").integer,
		       "each read names the CTE");
	}
	Expect(Ops(FactsOf(con, "SELECT k FROM t WHERE false"), "empty_result").size() == 1, "an empty result");
	auto viewed = FactsOf(con, "SELECT g, count(*) AS c FROM pv GROUP BY g");
	Expect(RefusalOf(viewed).empty() && Ops(viewed, "get").size() == 1, "a plain view expands to its table");

	// ---- refusals
	ExpectRefusal(con, "SELECT * FROM sv", "secure_view");
	ExpectRefusal(con, "SELECT * FROM range(10)", "unsupported_source");
	ExpectRefusal(con, "SELECT k FROM t USING SAMPLE 10%", "sampling");
	ExpectRefusal(con, "WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r WHERE n < 3) SELECT * FROM r",
	              "recursive_cte");
	ExpectRefusal(con, "SELECT * FROM t POSITIONAL JOIN u", "positional_join");
	ExpectRefusal(con, "SELECT * FROM t ASOF JOIN u ON t.g = u.w AND t.k >= u.k", "asof_join");
	// ---- grouping sets: described; the group columns of a rolled-up aggregate pass nothing through
	{
		auto facts = FactsOf(con, "SELECT g, k, count(*) AS c, GROUPING(g, k) AS gr FROM t GROUP BY ROLLUP (g, k)");
		auto aggregates = Ops(facts, "aggregate");
		Expect(aggregates.size() == 1, "a rollup is one aggregate");
		if (aggregates.size() == 1) {
			auto &op = aggregates[0]->object;
			// DuckDB lists a rollup's sets from the coarsest one.
			Expect(Text(op.at("sets")) == "[[],[0],[0,1]]", "rollup sets (), (g), (g, k): " + Text(op.at("sets")));
			auto &calls = op.at("groupingCalls").array;
			Expect(calls.size() == 1 && calls[0].object.at("groups").array.size() == 2, "one GROUPING(g, k) call");
			auto &output = op.at("output").array;
			Expect(calls.size() == 1 && output.back().integer == calls[0].object.at("column").integer,
			       "the GROUPING() column is the aggregate's last");
			for (auto &group : op.at("groups").array) {
				auto &column = Column(facts, group.object.at("column").integer);
				Expect(column.object.find("from") == column.object.end(), "a rolled-up group passes nothing through");
			}
		}
	}
	{
		auto facts = FactsOf(con, "SELECT g, k, sum(k) AS s FROM t GROUP BY CUBE (g, k)");
		auto aggregates = Ops(facts, "aggregate");
		Expect(aggregates.size() == 1 && aggregates[0]->object.at("sets").array.size() == 4, "a cube of two has four sets");
		Expect(aggregates.size() == 1 && aggregates[0]->object.at("groupingCalls").array.empty(), "no GROUPING call");
	}
	{
		auto facts = FactsOf(con, "SELECT g, k, count(*) AS c FROM t GROUP BY GROUPING SETS ((g), (k))");
		auto aggregates = Ops(facts, "aggregate");
		Expect(aggregates.size() == 1 && aggregates[0]->object.at("sets").array.size() == 2, "two grouping sets");
	}
	{
		// A plain GROUP BY keeps the format it had: no sets, no calls, its groups passed through.
		auto facts = FactsOf(con, "SELECT g, count(*) AS c FROM t GROUP BY g");
		auto aggregates = Ops(facts, "aggregate");
		Expect(aggregates.size() == 1 && aggregates[0]->object.find("sets") == aggregates[0]->object.end(),
		       "a plain aggregate has no sets member");
		if (aggregates.size() == 1) {
			auto group = aggregates[0]->object.at("groups").array.at(0).object.at("column").integer;
			Expect(Column(facts, group).object.count("from") == 1, "a plain group passes its column through");
		}
	}
	ExpectRefusal(con, "SELECT k FROM t LIMIT 10%", "limit_expression");
	ExpectRefusal(con, "SELECT * FROM (VALUES (1), (2)) AS v(x)", "unknown_operator");
	ExpectRefusal(con, "SELECT unnest([1, 2, 3]) AS x", "unknown_operator");
	ExpectRefusal(con, "SELECT random() AS r", "volatile_function");
	// ---- DuckDB's scalar-subquery guard (CASE WHEN count > 1 THEN error(...) ELSE first END) is admitted
	auto guarded = FactsOf(con, "SELECT k FROM t WHERE k = (SELECT w FROM u WHERE k = 3)");
	Expect(RefusalOf(guarded).empty(), "an uncorrelated scalar subquery has facts: " + RefusalOf(guarded));
	Expect(Ops(guarded, "aggregate").size() == 1, "the guard's aggregate is described");
	auto guarded_twice =
	    FactsOf(con, "SELECT (SELECT w FROM u WHERE k = 3) AS a, (SELECT w FROM u WHERE k = 4) AS b FROM t");
	Expect(RefusalOf(guarded_twice).empty(), "two guarded subqueries have facts: " + RefusalOf(guarded_twice));
	// A CASE of the user's own over first and count calling error() stays refused: SQL cannot build the guard's
	// exact shape (DuckDB binds the CASE's WHEN, so count, before first, and casts the user's error() under THEN).
	// So do a volatile call beside the guard and a bare error().
	ExpectRefusal(con,
	              "SELECT CASE WHEN c > 1 THEN error('boom') ELSE f END AS x "
	              "FROM (SELECT first(w) AS f, count(*) AS c FROM u)",
	              "volatile_function");
	ExpectRefusal(con, "SELECT k FROM t WHERE k = (SELECT w + (random() * 0)::INTEGER FROM u WHERE k = 3)",
	              "volatile_function");
	ExpectRefusal(con, "SELECT k FROM t WHERE k = 1 OR error('boom') IS NULL", "volatile_function");
	// A guard on a side of a join that DuckDB's JoinElimination, which the facts do not run, may remove on one node
	// (the inner side of a LEFT or SINGLE join, of a RIGHT join, either side of a FULL join, which may become
	// either): one node would then never raise where the stages do. Through a CTE, inlined or materialized, and in
	// a correlated scalar subquery's body (a SINGLE join) too.
	for (auto sql : {"SELECT count(*) AS c FROM t LEFT JOIN (SELECT DISTINCT (SELECT w FROM u WHERE k < 5) AS x "
	                 "FROM t) s ON t.k = s.x",
	                 "SELECT t.k, t.v FROM t LEFT JOIN (SELECT DISTINCT (SELECT w FROM u WHERE k < 5) AS x FROM u) s "
	                 "ON t.k = s.x",
	                 "SELECT count(*) AS c FROM (SELECT DISTINCT (SELECT w FROM u WHERE k < 5) AS x FROM t) s "
	                 "RIGHT JOIN t ON t.k = s.x",
	                 "SELECT count(*) AS c FROM t FULL JOIN (SELECT DISTINCT (SELECT w FROM u WHERE k < 5) AS x "
	                 "FROM t) s ON t.k = s.x",
	                 "WITH c AS (SELECT DISTINCT (SELECT w FROM u WHERE k < 5) AS x FROM t) "
	                 "SELECT count(*) AS n FROM t LEFT JOIN c ON t.k = c.x",
	                 "WITH c AS MATERIALIZED (SELECT DISTINCT (SELECT w FROM u WHERE k < 5) AS x FROM t) "
	                 "SELECT count(*) AS n FROM t LEFT JOIN c ON t.k = c.x",
	                 "SELECT k, (SELECT max(w) FROM u WHERE u.k = t.k AND u.w <> (SELECT w FROM u WHERE k = 3)) AS m "
	                 "FROM t"}) {
		ExpectRefusal(con, sql, "volatile_function");
	}
	// On a LEFT join's kept side, and under an inner join, the guard is admitted. With the side read above the join:
	// over a side nothing reads, a condition reading the kept side's computed column refuses the statement as
	// eliminable_join, whether or not the node could remove the side (t is not unique on k here). Over a side nothing
	// reads, a guard in a kept-side column the condition does not read is admitted: the kept side stays.
	ExpectRefusal(con,
	              "SELECT count(*) AS c FROM (SELECT DISTINCT (SELECT w FROM u WHERE k = 3) AS x FROM t) s "
	              "LEFT JOIN t ON t.k = s.x",
	              "eliminable_join");
	for (auto sql : {"SELECT count(t.v) AS c FROM (SELECT DISTINCT (SELECT w FROM u WHERE k = 3) AS x FROM t) s "
	                 "LEFT JOIN t ON t.k = s.x",
	                 "SELECT count(*) AS c FROM t JOIN (SELECT DISTINCT (SELECT w FROM u WHERE k = 3) AS x FROM t) s "
	                 "ON t.k = s.x",
	                 "SELECT count(*) AS c FROM (SELECT k AS x, (SELECT w FROM u WHERE k = 3) AS g FROM t) s "
	                 "LEFT JOIN t t2 ON t2.k = s.x"}) {
		auto kept = FactsOf(con, sql);
		Expect(RefusalOf(kept).empty(), std::string(sql) + ": refusal " + RefusalOf(kept));
	}
	// Any expression that may raise (a cast of every name here) on such a side, when nothing above the join reads
	// the side: one node removes the side and answers, the stages would run it and fail. In a filter pushed into a
	// scan under a join of the side too, which does not keep the node from removing it, through a CTE, inlined or
	// materialized, and on a RIGHT join's left side: the binder keeps a join RIGHT only while build_side_probe_side
	// is disabled, and the facts' own pass, which runs whatever the setting says, keeps it RIGHT only while its right
	// side is the smaller.
	con.Query("CREATE TABLE nn AS SELECT range::INTEGER AS k, 'name ' || range AS name FROM range(25)");
	for (auto sql : {"SELECT count(*) AS c FROM t LEFT JOIN (SELECT DISTINCT CAST(name AS INTEGER) AS x FROM nn) s "
	                 "ON t.k = s.x",
	                 "SELECT count(*) AS c FROM t LEFT JOIN (SELECT DISTINCT u.k AS x FROM u JOIN nn ON u.w = nn.k "
	                 "WHERE CAST(nn.name AS INTEGER) > 3) s ON t.k = s.x",
	                 "WITH s AS (SELECT DISTINCT CAST(name AS INTEGER) AS x FROM nn) "
	                 "SELECT count(*) AS c FROM t LEFT JOIN s ON t.k = s.x",
	                 "WITH s AS MATERIALIZED (SELECT DISTINCT CAST(name AS INTEGER) AS x FROM nn) "
	                 "SELECT count(*) AS c FROM t LEFT JOIN s ON t.k = s.x"}) {
		ExpectRefusal(con, sql, "eliminable_join");
	}
	con.Query("SET disabled_optimizers = 'build_side_probe_side'");
	ExpectRefusal(con,
	              "SELECT count(*) AS c FROM (SELECT DISTINCT CAST(name AS INTEGER) AS x FROM nn) s "
	              "RIGHT JOIN (SELECT k FROM t WHERE k = 3) o ON o.k = s.x",
	              "eliminable_join");
	con.Query("RESET disabled_optimizers");
	// Judged where the node runs JoinElimination, so before UNUSED_COLUMNS drops a cast that nothing reads.
	ExpectRefusal(con,
	              "SELECT count(*) AS c FROM t LEFT JOIN (SELECT DISTINCT k AS x FROM (SELECT k, CAST(name AS INTEGER) "
	              "AS y FROM nn)) s ON t.k = s.x",
	              "eliminable_join");
	// A test that cannot raise itself still counts with a cast DuckDB bound able to fail under it, an implicit one (a
	// VARCHAR column compared with a number) and a narrowing one included, and a function call counts wherever it
	// is. So does a CASE whose THEN may raise, though its WHEN holds on no row.
	for (auto sql : {"SELECT count(*) AS c FROM t LEFT JOIN (SELECT DISTINCT k AS x FROM nn WHERE CAST(name AS INTEGER) "
	                 "> 0) s ON t.k = s.x",
	                 "SELECT count(*) AS c FROM t LEFT JOIN (SELECT DISTINCT k AS x FROM nn WHERE name = 3) s "
	                 "ON t.k = s.x",
	                 "SELECT count(*) AS c FROM t LEFT JOIN (SELECT DISTINCT k AS x FROM nn WHERE upper(name) = 'NAME 3') s "
	                 "ON t.k = s.x",
	                 "SELECT count(*) AS c FROM t LEFT JOIN (SELECT DISTINCT CAST(k AS TINYINT) AS x FROM nn) s "
	                 "ON t.k = s.x",
	                 "SELECT count(*) AS c FROM t LEFT JOIN (SELECT DISTINCT k AS x, CASE WHEN k > 100 THEN "
	                 "CAST(name AS INTEGER) ELSE 0 END AS y FROM nn) s ON t.k = s.x"}) {
		ExpectRefusal(con, sql, "eliminable_join");
	}
	// Admitted: the side read above the join, a side of columns only, the cast under an inner join, and a side whose
	// only expressions are comparisons, BETWEEN, AND, OR, NOT and IS [NOT] NULL over columns and constants, in a filter
	// (pushed into the scan, as a LEFT join's ON clause filter is) or projected. A BETWEEN whose input is a column
	// binds as two comparisons; one whose input is a constant stays a BETWEEN.
	for (auto sql : {"SELECT count(s.x) AS c FROM t LEFT JOIN (SELECT DISTINCT CAST(name AS INTEGER) AS x FROM nn) s "
	                 "ON t.k = s.x",
	                 "SELECT count(*) AS c FROM t LEFT JOIN (SELECT DISTINCT k AS x FROM nn) s ON t.k = s.x",
	                 "SELECT count(*) AS c FROM t JOIN (SELECT DISTINCT CAST(name AS INTEGER) AS x FROM nn) s "
	                 "ON t.k = s.x",
	                 "SELECT count(*) AS c FROM t LEFT JOIN u ON t.k = u.k AND u.w > 3",
	                 "SELECT count(*) AS c FROM t LEFT JOIN (SELECT DISTINCT k AS x FROM nn WHERE k > 3 AND (k < 20 OR "
	                 "name IS NULL)) s ON t.k = s.x",
	                 "SELECT count(*) AS c FROM t LEFT JOIN (SELECT DISTINCT k AS x, k BETWEEN 2 AND 9 AS b, NOT (k <> 4) "
	                 "AS n, name IS NOT DISTINCT FROM 'name 1' AS d FROM nn) s ON t.k = s.x",
	                 "SELECT count(*) AS c FROM t LEFT JOIN (SELECT DISTINCT k AS x, 3 BETWEEN k AND w AS b FROM u) s "
	                 "ON t.k = s.x",
	                 "SELECT count(*) AS c FROM t LEFT JOIN (SELECT DISTINCT k AS x FROM u WHERE 3 BETWEEN k AND w) s "
	                 "ON t.k = s.x"}) {
		auto kept = FactsOf(con, sql);
		Expect(RefusalOf(kept).empty(), std::string(sql) + ": refusal " + RefusalOf(kept));
	}
	// Admitted too: casts DuckDB bound unable to fail (a widening one, as the side's key and in a test, and a TRY_CAST
	// of built-in types, which answers NULL where it fails), and a CASE whose parts raise nothing.
	for (auto sql : {"SELECT count(*) AS c FROM t LEFT JOIN (SELECT DISTINCT CAST(k AS BIGINT) AS x FROM nn) s "
	                 "ON t.k = s.x",
	                 "SELECT count(*) AS c FROM t LEFT JOIN (SELECT DISTINCT k AS x FROM nn WHERE CAST(k AS "
	                 "DECIMAL(18,2)) BETWEEN 2 AND 9) s ON t.k = s.x",
	                 "SELECT count(*) AS c FROM t LEFT JOIN (SELECT DISTINCT k AS x FROM nn WHERE TRY_CAST(name AS "
	                 "INTEGER) > 0) s ON t.k = s.x",
	                 "SELECT count(*) AS c FROM t LEFT JOIN (SELECT DISTINCT k AS x, CASE WHEN k > 3 THEN name ELSE "
	                 "'none' END AS y FROM nn) s ON t.k = s.x"}) {
		auto kept = FactsOf(con, sql);
		Expect(RefusalOf(kept).empty(), std::string(sql) + ": refusal " + RefusalOf(kept));
	}
	// On TPC-H's customer and nation, with dbgen's types. JoinElimination drops the join with the side, its own
	// conditions included, which need not be column equalities when a DISTINCT over the join covers the kept side, and
	// a side needs no DISTINCT of its own under such a DISTINCT: an expression that may raise in a condition counts as
	// one on the side. One node answers each, and raises with join_elimination disabled.
	con.Query("CREATE TABLE nation AS SELECT range::INTEGER AS n_nationkey, 'NATION ' || range AS n_name "
	          "FROM range(25)");
	con.Query("CREATE TABLE customer AS SELECT (range + 1)::BIGINT AS c_custkey, 'Customer#' || "
	          "lpad((range + 1)::VARCHAR, 9, '0') AS c_name, (range % 25)::INTEGER AS c_nationkey FROM range(1500)");
	for (auto sql : {"SELECT DISTINCT c_nationkey FROM customer LEFT JOIN (SELECT CAST(n_name AS BIGINT) AS x "
	                 "FROM nation) s ON c_custkey = s.x",
	                 "SELECT DISTINCT c_custkey AS k1 FROM customer LEFT JOIN nation ON c_nationkey = n_nationkey AND "
	                 "CAST(c_name AS BIGINT) > 0",
	                 "SELECT DISTINCT c_nationkey AS k1 FROM customer LEFT JOIN (SELECT DISTINCT n_name AS n "
	                 "FROM nation) s ON c_custkey = CAST(s.n AS BIGINT)"}) {
		ExpectRefusal(con, sql, "eliminable_join");
		Expect(!con.Query(sql)->HasError(), std::string(sql) + ": one node answers");
		con.Query("SET disabled_optimizers = 'join_elimination'");
		Expect(con.Query(sql)->HasError(), std::string(sql) + ": one node raises without join_elimination");
		con.Query("RESET disabled_optimizers");
	}
	// A side read only by a column that UNUSED_COLUMNS drops is judged after the facts optimizers: one node, which
	// runs JoinElimination before UNUSED_COLUMNS, keeps the side and raises, where the stages, rendered without the
	// column, would let their own JoinElimination drop it and answer.
	auto unused = "SELECT c_custkey AS k1 FROM (SELECT c_custkey, s.x + 1 AS y FROM customer LEFT JOIN "
	              "(SELECT DISTINCT CAST(n_name AS BIGINT) AS x FROM nation) s ON c_custkey = s.x)";
	ExpectRefusal(con, unused, "eliminable_join");
	Expect(con.Query(unused)->HasError(), "one node keeps the side a column UNUSED_COLUMNS drops reads, and raises");
	Expect(!con.Query("SELECT c_custkey AS k1 FROM customer LEFT JOIN (SELECT DISTINCT CAST(n_name AS BIGINT) AS x "
	                  "FROM nation) s ON c_custkey = s.x")
	            ->HasError(),
	       "without the column, one node drops the side and answers");
	// A condition of a join whose side is unread that reads a column of the kept side other than a table column:
	// once JoinElimination drops the join, UNUSED_COLUMNS prunes what computes that column, whatever it is, so it
	// runs on neither one node nor stages that drop the join. Refused, fail closed: a column is a table column only
	// through bare column references of projections, joins and filters down to a scan. In the first two, a column
	// over the join reads the side where one node runs JoinElimination, so one node keeps the join and raises in the
	// computed column, and UNUSED_COLUMNS then drops that column; without it, as the stages run the statement, one
	// node drops the join and answers. The third pins the check after the facts optimizers on a side of its own that
	// raises: one node raises, and without the column answers.
	for (auto [with_column, without_column] : std::vector<std::pair<const char *, const char *>> {
	         {"SELECT c_custkey AS k1 FROM (SELECT c.c_custkey, s.x + 1 AS y FROM (SELECT *, CAST(c_name AS INTEGER) "
	          "AS zz FROM customer) c LEFT JOIN (SELECT n_nationkey AS x FROM nation GROUP BY n_nationkey) s "
	          "ON c.zz = s.x)",
	          "SELECT c.c_custkey AS k1 FROM (SELECT *, CAST(c_name AS INTEGER) AS zz FROM customer) c LEFT JOIN "
	          "(SELECT n_nationkey AS x FROM nation GROUP BY n_nationkey) s ON c.zz = s.x"},
	         {"SELECT DISTINCT c_custkey AS k1 FROM (SELECT c.c_custkey, n_name AS y FROM (SELECT *, CAST(c_name AS "
	          "BIGINT) AS z FROM customer) c LEFT JOIN nation ON c_nationkey = n_nationkey AND z > 0)",
	          "SELECT DISTINCT c_custkey AS k1 FROM (SELECT *, CAST(c_name AS BIGINT) AS z FROM customer) c "
	          "LEFT JOIN nation ON c_nationkey = n_nationkey AND z > 0"},
	         {"SELECT c_custkey AS k1 FROM (SELECT c_custkey, s.x + 1 AS y FROM customer LEFT JOIN (SELECT "
	          "CAST(n_name AS INTEGER) AS x FROM nation GROUP BY 1) s ON c_nationkey = s.x)",
	          "SELECT c_custkey AS k1 FROM customer LEFT JOIN (SELECT CAST(n_name AS INTEGER) AS x FROM nation "
	          "GROUP BY 1) s ON c_nationkey = s.x"}}) {
		ExpectRefusal(con, with_column, "eliminable_join");
		ExpectRefusal(con, without_column, "eliminable_join");
		Expect(con.Query(with_column)->HasError(), std::string(with_column) + ": one node keeps the join and raises");
		Expect(!con.Query(without_column)->HasError(),
		       std::string(without_column) + ": one node drops the join and answers");
	}
	// Admitted: conditions of column equalities and of tests over columns and constants, a kept-side column renamed
	// by a projection of a bare column included.
	for (auto sql : {"SELECT DISTINCT c_custkey AS k1 FROM customer LEFT JOIN nation ON c_nationkey = n_nationkey",
	                 "SELECT DISTINCT c_custkey AS k1 FROM customer LEFT JOIN nation ON c_nationkey = n_nationkey AND "
	                 "c_custkey > 3",
	                 "SELECT DISTINCT k AS k1 FROM (SELECT c_custkey AS k, c_nationkey AS nk FROM customer) c "
	                 "LEFT JOIN nation ON c.nk = n_nationkey"}) {
		auto kept = FactsOf(con, sql);
		Expect(RefusalOf(kept).empty(), std::string(sql) + ": refusal " + RefusalOf(kept));
	}
	// A setting's value can be a secret: refused, so the answer holds no value (only v and refusal).
	ExpectRefusal(con, "SELECT current_setting('threads') AS s", "session_dependent_function");
	ExpectRefusal(con, "WITH d AS (DELETE FROM u WHERE k < 0 RETURNING k) SELECT * FROM d", "unknown_operator");

	// ---- collations: DuckDB applies a column's collation to a DISTINCT and to a set operation's DISTINCT only when
	// it plans them physically, while the facts' type is plain VARCHAR, so a split plan would compare the column
	// case-sensitively. Every statement whose plan reads a collated string is refused, whatever reads it.
	con.Query("CREATE TABLE nc (k INTEGER, l VARCHAR COLLATE NOCASE, m VARCHAR)");
	con.Query("INSERT INTO nc SELECT range, (['abc', 'ABC', 'Abc'])[range % 3 + 1], 'm' || (range % 3) FROM range(30)");
	auto one_node = con.Query("SELECT count(*) FROM (SELECT DISTINCT l FROM nc)");
	auto one_chunk = one_node->HasError() ? nullptr : one_node->Fetch();
	Expect(one_chunk && one_chunk->size() == 1 && one_chunk->GetValue(0, 0).ToString() == "1",
	       "one node's DISTINCT of a NOCASE column keeps one of 'abc', 'ABC' and 'Abc'");
	ExpectRefusal(con, "SELECT DISTINCT l FROM nc", "collated_column");
	ExpectRefusal(con, "SELECT l FROM nc INTERSECT SELECT l FROM nc WHERE k < 10", "collated_column");
	ExpectRefusal(con, "SELECT l FROM nc", "collated_column");
	ExpectRefusal(con, "SELECT k FROM nc WHERE l = 'ABC'", "collated_column");
	ExpectRefusal(con, "SELECT DISTINCT m COLLATE NOCASE AS m FROM nc", "collated_column");
	ExpectRefusal(con, "SELECT count(DISTINCT m COLLATE NOCASE) AS c FROM nc", "collated_column");
	ExpectRefusal(con, "SELECT DISTINCT [l] AS s FROM nc", "collated_column");
	for (auto sql : {"SELECT DISTINCT m FROM nc", "SELECT k, m FROM nc WHERE m = 'm1' AND k < 20",
	                 "SELECT m FROM nc INTERSECT SELECT m FROM nc WHERE k < 10"}) {
		auto plain = FactsOf(con, sql);
		Expect(RefusalOf(plain).empty(), std::string(sql) + ": a table's other columns are described, refusal \"" +
		                                     RefusalOf(plain) + "\"");
	}
	// The session's default collation applies to every string the plan reads.
	con.Query("SET default_collation = 'nocase'");
	ExpectRefusal(con, "SELECT DISTINCT m FROM nc", "collated_column");
	ExpectRefusal(con, "SELECT DISTINCT {'a': m} AS s FROM nc WHERE k < 10", "collated_column");
	Expect(RefusalOf(FactsOf(con, "SELECT count(*) AS c FROM nc WHERE k < 10")).empty(),
	       "a statement reading no string is described under a default collation");
	con.Query("RESET default_collation");
	Expect(RefusalOf(FactsOf(con, "SELECT DISTINCT m FROM nc")).empty(), "described again once it is reset");

	// A collation a get pushes into its scan filters is judged too: the optimizer decides where the comparison stays.
	ExpectRefusal(con, "SELECT k FROM nc WHERE m COLLATE NOCASE = 'M1'", "collated_column");
	ExpectRefusal(con, "SELECT k FROM nc WHERE m COLLATE NOCASE IN ('M1', 'M2')", "collated_column");
	ExpectRefusal(con, "SELECT k FROM nc WHERE k IN (SELECT k FROM nc WHERE m COLLATE NOCASE = 'M1')",
	              "collated_column");
	Expect(RefusalOf(FactsOf(con, "SELECT k FROM nc WHERE m = 'm1' AND k IN (SELECT k FROM nc WHERE m IN ('m1', 'm2'))"))
	           .empty(),
	       "a pushed filter with no collation is described");

	// A collation inside a lambda's body, which the expression iterator does not enter, nested lambdas included.
	ExpectRefusal(con, "SELECT k, len(list_filter([m], lambda x: x COLLATE NOCASE = 'M1')) AS f FROM nc",
	              "collated_column");
	ExpectRefusal(con, "SELECT k FROM nc WHERE len(list_filter([m], lambda x: x COLLATE NOCASE = 'M1')) > 0",
	              "collated_column");
	ExpectRefusal(con,
	              "SELECT k, len(list_transform([[m]], lambda y: list_filter(y, lambda x: x COLLATE NOCASE = 'M1'))) "
	              "AS f FROM nc",
	              "collated_column");
	Expect(RefusalOf(FactsOf(con, "SELECT k, len(list_filter([m], lambda x: x = 'm1')) AS f FROM nc")).empty(),
	       "a lambda over a plain string is described");

	// A string nested in a column that is itself no collated string, under a default collation.
	con.Query("CREATE TABLE nest (k INTEGER, a VARCHAR[], s STRUCT(x VARCHAR))");
	con.Query("INSERT INTO nest VALUES (1, ['a'], {'x': 'b'})");
	Expect(RefusalOf(FactsOf(con, "SELECT k FROM nest")).empty(), "a table with nested strings is described, not read");
	con.Query("SET default_collation = 'nocase'");
	ExpectRefusal(con, "SELECT a FROM nest", "collated_column");
	ExpectRefusal(con, "SELECT s FROM nest", "collated_column");
	con.Query("RESET default_collation");

	// The GLOBAL default collation, and a session value that overrides it.
	con.Query("SET GLOBAL default_collation = 'nocase'");
	ExpectRefusal(con, "SELECT DISTINCT m FROM nc", "collated_column");
	con.Query("SET default_collation = ''");
	Expect(RefusalOf(FactsOf(con, "SELECT DISTINCT m FROM nc")).empty(), "a session's empty collation overrides GLOBAL");
	con.Query("RESET default_collation");
	con.Query("SET GLOBAL default_collation = ''");
	Expect(RefusalOf(FactsOf(con, "SELECT DISTINCT m FROM nc")).empty(), "described again once GLOBAL is reset");

	// ---- the settings a stage task reads at their defaults (StageSettings): a statement planned under another
	// value, the session's own or the node's GLOBAL one, is refused before anything is described, and described as
	// before once the value is back. default_collation is judged by what the plan reads (collated_column, above).
	const std::map<std::string, std::string> other_values {
	    {"ieee_floating_point_ops", "false"},
	    {"error_on_division_by_zero", "false"},
	    {"dialect_compatibility_mode", "'spark'"},
	    {"scalar_subquery_error_on_multiple_rows", "false"},
	    {"legacy_disable_null_type", "true"},
	    {"old_implicit_casting", "true"},
	    {"json_geometry_format", "'geojson'"},
	    {"parquet_can_have_nan", "true"},
	    {"binary_as_string", "true"},
	    {"enable_geoparquet_conversion", "false"},
	    {"preserve_identifier_case", "'lowercase'"},
	    {"allow_parser_override_extension", "'fallback'"},
	};
	auto shown = [&](const std::string &name) {
		auto result = con.Query("SELECT current_setting('" + name + "')");
		auto chunk = result->HasError() ? nullptr : result->Fetch();
		return chunk && chunk->size() == 1 ? chunk->GetValue(0, 0).ToString() : std::string("<undeclared>");
	};
	auto set = [&](const std::string &sql) {
		auto result = con.Query(sql);
		Expect(!result->HasError(), sql + ": " + (result->HasError() ? result->GetError() : ""));
	};
	const std::string settled = "SELECT g, sum(v) AS s FROM t WHERE k < 50 GROUP BY g";
	auto at_defaults = FactsOf(con, settled);
	Expect(RefusalOf(at_defaults).empty(), "at the defaults a statement is described");
	auto hash_at_defaults = at_defaults.object.at("hash").string;
	Expect(qod::StageSettings().size() == other_values.size() + 1 &&
	           std::string(qod::StageSettings()[0].name) == "default_collation",
	       "the test knows every listed setting");
	for (auto &setting : qod::StageSettings()) {
		std::string name = setting.name;
		auto value = shown(name);
		if (setting.extension && value == "<undeclared>") {
			std::cout << "SKIP: no loaded extension declares " << name << std::endl;
			continue;
		}
		Expect(duckdb::StringUtil::CIEquals(value, setting.value),
		       name + ": DuckDB's default is \"" + value + "\", the list says \"" + setting.value + "\"");
		auto other = other_values.find(name);
		if (other == other_values.end()) {
			Expect(name == "default_collation", name + ": no other value to test");
			continue;
		}
		for (std::string scope : {"SESSION", "GLOBAL"}) {
			set("SET " + scope + " " + name + " = " + other->second);
			ExpectRefusal(con, settled, "session_setting");
			ExpectRefusal(con, "SELECT 42 AS answer", "session_setting");
			set("RESET " + scope + " " + name);
			Expect(duckdb::StringUtil::CIEquals(shown(name), setting.value), name + ": " + scope + " is back");
			auto again = FactsOf(con, settled);
			Expect(RefusalOf(again).empty() && again.object.at("hash").string == hash_at_defaults,
			       name + ": described as before once " + scope + " is reset");
		}
		// The value the binder would read decides: the session's own default over another GLOBAL value.
		set("SET GLOBAL " + name + " = " + other->second);
		set("SET SESSION " + name + " = '" + setting.value + "'");
		Expect(RefusalOf(FactsOf(con, settled)).empty(), name + ": a session's default overrides GLOBAL");
		set("RESET SESSION " + name);
		ExpectRefusal(con, settled, "session_setting");
		set("RESET GLOBAL " + name);
		Expect(RefusalOf(FactsOf(con, settled)).empty(), name + ": described once GLOBAL is reset");
	}
	// A refusal that needs no setting still comes first where the statement is no lone SELECT.
	set("SET ieee_floating_point_ops = false");
	ExpectRefusal(con, "SELECT 1; SELECT 2", "not_a_lone_select");
	set("RESET ieee_floating_point_ops");

	// ---- masked columns: listed, and never reported as a filter
	std::vector<qod::ColumnPolicy> mask {{"cp", "memory", "main", "t", "v", "mask", "0"}};
	auto masked = FactsOf(con, "SELECT count(*) AS c FROM t WHERE v > 3 AND k < 50", mask);
	auto masked_gets = Ops(masked, "get");
	Expect(masked_gets.size() == 1 && Text(masked_gets[0]->object.at("masked")) == R"(["v"])", "v is masked");
	Expect(masked_gets.size() == 1 &&
	           Text(masked_gets[0]->object.at("filters")) == R"([{"column":"k","op":"<","type":"INTEGER","value":"50"}])",
	       "a filter on a masked column is not reported");

	// ---- masked names follow the table's spelling
	std::vector<qod::ColumnPolicy> spelled {{"p1", "memory", "main", "t", "V", "mask", "0"},
	                                        {"p2", "memory", "main", "t", "v", "mask", "0"},
	                                        {"p3", "memory", "main", "t", "nope", "mask", "0"}};
	auto spelled_facts = FactsOf(con, "SELECT count(*) AS c FROM t WHERE v > 3 AND k < 50", spelled);
	auto spelled_gets = Ops(spelled_facts, "get");
	Expect(spelled_gets.size() == 1 && Text(spelled_gets[0]->object.at("masked")) == R"(["v"])",
	       "masked names: the table's spelling, once, none for a missing column: " +
	           (spelled_gets.size() == 1 ? Text(spelled_gets[0]->object.at("masked")) : std::string("no get")));
	Expect(spelled_gets.size() == 1 &&
	           Text(spelled_gets[0]->object.at("filters")) == R"([{"column":"k","op":"<","type":"INTEGER","value":"50"}])",
	       "a filter on a column masked under another spelling is not reported");

	// ---- a filter operator's terms: its column-against-constant conjuncts, each naming the child's column by id
	{
		// A sparse IN is pushed into the scan only as an optional filter; the filter operator keeps it.
		auto in_facts = FactsOf(con, "SELECT count(*) AS c FROM t WHERE g IN (1, 5)");
		auto filters = Ops(in_facts, "filter");
		Expect(filters.size() == 1 && filters[0]->object.at("terms").array.size() == 1,
		       "a sparse IN is one term of the filter operator: " + Text(in_facts.object.at("operators")));
		if (filters.size() == 1 && filters[0]->object.at("terms").array.size() == 1) {
			auto &term = filters[0]->object.at("terms").array[0];
			Expect(term.object.at("op").string == "in" && term.object.at("type").string == "INTEGER" &&
			           Text(term.object.at("values")) == R"(["1","5"])",
			       "the IN term: " + Text(term));
			Expect(SourceOf(in_facts, term) == "t.g", "the IN term's column is t.g through its lineage");
		}
		// A HAVING compares an aggregate's column: a term with no lineage, which the planner leaves out.
		auto having = FactsOf(con, "SELECT g, count(*) AS c FROM t GROUP BY g HAVING count(*) > 3");
		auto having_filters = Ops(having, "filter");
		Expect(having_filters.size() == 1 && having_filters[0]->object.at("terms").array.size() == 1,
		       "a HAVING comparison is a term: " + Text(having.object.at("operators")));
		if (having_filters.size() == 1 && having_filters[0]->object.at("terms").array.size() == 1) {
			auto &term = having_filters[0]->object.at("terms").array[0];
			Expect(term.object.at("op").string == ">" && term.object.at("value").string == "3" &&
			           SourceOf(having, term).empty(),
			       "the HAVING term: " + Text(term));
		}
		// An OR is no conjunct of a column against a constant: no term. Above a left join it stays a filter operator
		// (over an inner join DuckDB 2.0.1 makes it a condition of the join).
		auto either = FactsOf(con, "SELECT count(*) AS c FROM t LEFT JOIN u ON t.k = u.k WHERE t.g = 1 OR u.w = 2");
		auto either_filters = Ops(either, "filter");
		Expect(!either_filters.empty(), "an OR across two tables stays a filter operator above a left join");
		for (auto *filter : either_filters) {
			Expect(Text(filter->object.at("terms")) == "[]", "an OR is no term: " + Text(*filter));
		}
	}

	// ---- row-filtered gets: marked, and left out of the hash
	{
		std::vector<qod::RowPolicy> rows {{"rp", "memory", "main", "u", "w > 2"}};
		auto plain = FactsOf(con, "SELECT count(*) AS c FROM t JOIN u ON t.k = u.k");
		auto filtered = FactsOf(con, "SELECT count(*) AS c FROM t JOIN u ON t.k = u.k", {}, rows);
		auto flags = [](const qod::JsonValue &facts) {
			std::string out;
			for (auto *get : Ops(facts, "get")) {
				out += get->object.at("table").string + "=" + Text(get->object.at("rowFiltered")) + ";";
			}
			return out;
		};
		Expect(flags(plain) == "t=false;u=false;" || flags(plain) == "u=false;t=false;",
		       "no row policy: no get row-filtered: " + flags(plain));
		Expect(flags(filtered) == "t=false;u=true;" || flags(filtered) == "u=true;t=false;",
		       "u's row policy marks u only: " + flags(filtered));
		Expect(plain.object.at("hash").string == filtered.object.at("hash").string,
		       "rowFiltered is left out of the hash");
	}

	// ---- virtual columns are not table columns
	auto counted = FactsOf(con, "SELECT count(*) AS c FROM t");
	auto counted_gets = Ops(counted, "get");
	Expect(counted_gets.size() == 1, "count(*) reads one get");
	if (counted_gets.size() == 1) {
		auto &output = counted_gets[0]->object.at("output").array;
		Expect(!output.empty(), "the get outputs something");
		for (auto &id : output) {
			auto &column = Column(counted, id.integer);
			Expect(column.object.count("virtual") == 1 && column.object.at("virtual").boolean &&
			           column.object.count("source") == 0,
			       "a virtual column is marked and has no source: " + Text(column));
		}
	}
	auto rowid_facts = FactsOf(con, "SELECT count(*) AS c FROM t WHERE rowid < 10");
	auto rowid_gets = Ops(rowid_facts, "get");
	Expect(rowid_gets.size() == 1 && Text(rowid_gets[0]->object.at("filters")) == "[]",
	       "a filter on a virtual column is left out: " +
	           (rowid_gets.size() == 1 ? Text(rowid_gets[0]->object.at("filters")) : std::string("no get")));

	// ---- filters are hints
	auto flipped = FactsOf(con, "SELECT k FROM t WHERE 50 > k");
	auto flipped_gets = Ops(flipped, "get");
	Expect(flipped_gets.size() == 1 &&
	           Text(flipped_gets[0]->object.at("filters")) == R"([{"column":"k","op":"<","type":"INTEGER","value":"50"}])",
	       "50 > k is reported as k < 50: " +
	           (flipped_gets.size() == 1 ? Text(flipped_gets[0]->object.at("filters")) : std::string("no get")));
	auto dynamic = FactsOf(con, "SELECT k, v FROM t ORDER BY v DESC LIMIT 5");
	auto dynamic_gets = Ops(dynamic, "get");
	Expect(dynamic_gets.size() == 1 && Text(dynamic_gets[0]->object.at("filters")) == "[]",
	       "a top-n's dynamic filter is not reported: " +
	           (dynamic_gets.size() == 1 ? Text(dynamic_gets[0]->object.at("filters")) : std::string("no get")));
	for (auto &sql : {std::string("SELECT k FROM ev WHERE s.a = 5"),
	                  std::string("SELECT k FROM ev WHERE s.a BETWEEN 2 AND 8"),
	                  std::string("SELECT k FROM ev WHERE s.a IN (1, 2, 3)")}) {
		auto struct_facts = FactsOf(con, sql);
		auto struct_gets = Ops(struct_facts, "get");
		Expect(struct_gets.size() == 1 && Text(struct_gets[0]->object.at("filters")) == "[]",
		       sql + ": a struct field's filter is left out: " +
		           (struct_gets.size() == 1 ? Text(struct_gets[0]->object.at("filters")) : std::string("no get")));
	}
	// A struct field read through the scan is part of its column: marked partial, with no source, never a key.
	con.Query("CREATE TABLE es AS SELECT range::INTEGER AS k, {'a': (range % 10)::INTEGER, 'b': range::INTEGER} AS s "
	          "FROM range(100)");
	for (auto &sql : {std::string("SELECT count(*) AS c FROM es JOIN u ON es.s.a = u.k"),
	                  std::string("SELECT es.s.a AS a, count(*) AS c FROM es GROUP BY es.s.a")}) {
		auto part_facts = FactsOf(con, sql);
		const qod::JsonValue *es_get = nullptr;
		for (auto *get : Ops(part_facts, "get")) {
			if (get->object.at("table").string == "es") {
				es_get = get;
			}
		}
		Expect(es_get != nullptr, sql + ": a get of es");
		if (!es_get) {
			continue;
		}
		bool partial = false;
		for (auto &id : es_get->object.at("output").array) {
			auto &column = Column(part_facts, id.integer);
			auto name = column.object.find("name");
			if (name != column.object.end() && name->second.string == "s") {
				auto marked = column.object.find("partial");
				partial = marked != column.object.end() && marked->second.boolean &&
				          column.object.find("source") == column.object.end() &&
				          column.object.at("type").string == "INTEGER";
			}
		}
		Expect(partial, sql + ": s.a is s marked partial, typed as the field, with no source: " + Text(part_facts));
		Expect(Text(es_get->object.at("keys")).find("\"s\"") == std::string::npos,
		       sql + ": s is no key: " + Text(es_get->object.at("keys")));
	}
	auto intersect_facts = FactsOf(con, "SELECT k FROM t INTERSECT SELECT k FROM u");
	auto intersected = Ops(intersect_facts, "set_operation");
	Expect(intersected.size() == 1 && intersected[0]->object.at("setOp").string == "intersect", "INTERSECT");
	auto offset_facts = FactsOf(con, "SELECT k FROM t ORDER BY k LIMIT 5 OFFSET 3");
	auto offset_top = Ops(offset_facts, "top_n");
	Expect(offset_top.size() == 1 && offset_top[0]->object.at("limit").integer == 5 &&
	           offset_top[0]->object.at("offset").integer == 3,
	       "a top-n of 5 offset 3");
	auto any = FactsOf(con, "SELECT t.k FROM t JOIN u ON t.k < u.k OR t.g = u.w");
	Expect(Ops(any, "any_join").size() == 1,
	       "an any join: " + (RefusalOf(any).empty() ? std::string("planned otherwise") : RefusalOf(any)));
	auto timed = FactsOf(con, "SELECT current_date AS d, k FROM t");
	Expect(timed.object.at("timeValues").array.size() >= 1, "a time value is reported");
	if (!timed.object.at("timeValues").array.empty()) {
		auto timed_hash = timed.object.at("hash").string;
		auto timed_changed = timed;
		timed_changed.object.at("timeValues").array[0].object["value"] = qod::JsonString("1999-01-01");
		timed_changed.object.erase("hash");
		Expect(qod::Hex(qod::Sha256(qod::CanonicalJson(qod::WithoutUnhashed(timed_changed)))) == timed_hash,
		       "time values are left out of the hash");
	}

	// ---- the clock: on every answer that is not a refusal, out of the hash; the writer re-plans under it
	auto icu = con.Query("LOAD icu");
	Expect(!icu->HasError(), "LOAD icu: " + icu->GetError());
	con.Query("SET TimeZone = 'America/New_York'");
	con.Query("SET Calendar = 'gregorian'");
	con.Query("CREATE TABLE hc AS SELECT range::INTEGER AS k, DATE '2026-11-01' + range::INTEGER AS d, "
	          "TIMESTAMP '2026-11-01' + to_hours(range) AS ts, "
	          "TIMESTAMPTZ '2026-11-01 00:00:00+00' + to_hours(range) AS tz FROM range(100)");
	{
		qod::JsonValue clocked;
		int64_t start = 0;
		try {
			con.context->RunFunctionInTransaction([&] {
				start = duckdb::MetaTransaction::Get(*con.context).start_timestamp.value;
				auto plan = qod::PlanForFacts(*con.context, "SELECT k FROM hc WHERE ts::DATE > current_date - 7");
				clocked = qod::DescribePlanFacts(*con.context, plan, {}, {});
			});
		} catch (std::exception &error) {
			Expect(false, std::string("the clocked statement threw: ") + error.what());
		}
		auto clock = clocked.object.find("clock");
		Expect(clock != clocked.object.end() && clock->second.object.at("start").integer == start &&
		           clock->second.object.at("timeZone").string == "America/New_York" &&
		           clock->second.object.at("calendar").string == "gregorian",
		       "the clock is the facts call's: " +
		           (clock == clocked.object.end() ? std::string("absent") : Text(clock->second)));
		if (clock != clocked.object.end()) {
			auto moved = clocked;
			moved.object.at("clock").object["start"] = qod::JsonInt(start + 1);
			moved.object.at("clock").object["timeZone"] = qod::JsonString("UTC");
			moved.object.erase("hash");
			Expect(qod::Hex(qod::Sha256(qod::CanonicalJson(qod::WithoutUnhashed(moved)))) ==
			           clocked.object.at("hash").string,
			       "the clock is left out of the hash");
		}
	}
	// The hash claim: planned again in a later transaction under the first answer's clock, the same hash and the
	// same filter constants; under another start, or (for now()) under the later transaction's own clock, others.
	for (auto sql : {"SELECT k FROM hc WHERE ts::DATE > current_date - 7",
	                 "SELECT k FROM hc WHERE d > current_date - 7",
	                 "SELECT k FROM hc WHERE tz > now() - INTERVAL 1 HOUR"}) {
		auto first = FactsOf(con, sql);
		if (RefusalOf(first) != "") {
			Expect(false, std::string(sql) + ": refused " + RefusalOf(first));
			continue;
		}
		std::this_thread::sleep_for(std::chrono::milliseconds(2));
		auto clock = first.object.at("clock");
		auto pinned = PinnedFactsOf(con, sql, clock);
		auto unpinned = FactsOf(con, sql);
		Expect(pinned.object.at("clock").object.at("start").integer == clock.object.at("start").integer,
		       std::string(sql) + ": the pinned answer reads the pinned start");
		Expect(unpinned.object.at("clock").object.at("start").integer != clock.object.at("start").integer,
		       std::string(sql) + ": the later transaction starts later");
		Expect(pinned.object.at("hash").string == first.object.at("hash").string,
		       std::string(sql) + ": under the pin, the same hash");
		auto first_gets = Ops(first, "get");
		auto pinned_gets = Ops(pinned, "get");
		Expect(first_gets.size() == 1 && pinned_gets.size() == 1 &&
		           Text(first_gets[0]->object.at("filters")) == Text(pinned_gets[0]->object.at("filters")),
		       std::string(sql) + ": under the pin, the same filters");
		Expect(Text(first.object.at("timeValues")) == Text(pinned.object.at("timeValues")),
		       std::string(sql) + ": under the pin, the same time values");
		auto moved_clock = clock;
		moved_clock.object["start"] = qod::JsonInt(clock.object.at("start").integer - 400LL * 24 * 3600 * 1000000);
		auto moved = PinnedFactsOf(con, sql, moved_clock);
		if (std::string(sql).find("ts::DATE") == std::string::npos) {
			// A get's pushed filter holds the folded value: the clock moves the hash.
			Expect(moved.object.at("hash").string != first.object.at("hash").string,
			       std::string(sql) + ": under another start, another hash");
		} else {
			// A filter operator carries no predicate: the hash cannot see the folded value (facts_plan_test
			// compares the plans).
			Expect(moved.object.at("hash").string == first.object.at("hash").string,
			       std::string(sql) + ": a filter operator's predicate is not in the facts");
		}
		if (std::string(sql).find("now()") != std::string::npos) {
			Expect(unpinned.object.at("hash").string != first.object.at("hash").string,
			       std::string(sql) + ": without the pin, the later transaction's clock, another hash");
		}
	}
	con.Query("RESET TimeZone");
	con.Query("RESET Calendar");

	// ---- the hash
	auto first = FactsOf(con, "SELECT g, sum(v) AS s FROM t WHERE k < 50 GROUP BY g");
	auto again = FactsOf(con, "SELECT g, sum(v) AS s FROM t WHERE k < 50 GROUP BY g");
	auto other = FactsOf(con, "SELECT g, sum(v) AS s FROM t WHERE k < 51 GROUP BY g");
	Expect(first.object.at("hash").string == again.object.at("hash").string, "the same statement, the same hash");
	Expect(first.object.at("hash").string != other.object.at("hash").string, "another constant, another hash");
	auto changed = first;
	changed.object.at("operators").array[0].object["estimate"] = qod::JsonInt(123456789);
	changed.object.erase("hash");
	Expect(qod::Hex(qod::Sha256(qod::CanonicalJson(qod::WithoutUnhashed(changed)))) == first.object.at("hash").string,
	       "estimates are left out of the hash");
	auto answer = qod::ParseJson([&] {
		std::string text;
		con.context->RunFunctionInTransaction(
		    [&] { text = qod::AnswerPlanFacts(*con.context, "SELECT 42 AS answer", {}, {}); });
		return text;
	}());
	Expect(answer.object.at("v").integer == qod::kPlanFactsVersion, "the answer text parses back");

	// ---- shares (v5): plan A described exactly as with no share, the shares after its root, hashed
	{
		const std::string sql = "SELECT (SELECT count(*) FROM t WHERE k < 10) AS a, "
		                        "(SELECT sum(v) FROM t WHERE k >= 30) AS b, (SELECT count(*) FROM t WHERE g = 3) AS c";
		qod::JsonValue shared, alone;
		try {
			con.context->RunFunctionInTransaction([&] {
				auto plan = qod::PlanForFacts(*con.context, sql);
				qod::FactsIds ids;
				shared = qod::DescribePlanFacts(*con.context, plan, {}, {}, &ids);
				Expect(plan.shares.size() == 1, "three similar aggregates: one share planned");
				Expect(ids.shares == std::vector<size_t> {0}, "ids: the share described");
				if (plan.shares.size() == 1 && RefusalOf(shared).empty()) {
					auto &share = plan.shares[0];
					auto &described = shared.object.at("shares").array.at(0);
					auto cover = described.object.at("cover").integer;
					Expect(ids.operators.at(static_cast<size_t>(cover)) == share.cover, "ids: the cover's id");
					Expect(ids.cte_definitions.count(share.cte_index.index) &&
					           ids.cte_definitions.at(share.cte_index.index) == share.cover,
					       "ids: the cover is its CTE's definition");
					auto &consumers = described.object.at("consumers").array;
					Expect(consumers.size() == share.consumers.size() && consumers.size() == 3, "three consumers");
					for (size_t i = 0; i < consumers.size() && i < share.consumers.size(); i++) {
						auto op = consumers[i].object.at("op").integer;
						auto replacement = consumers[i].object.at("replacement").integer;
						Expect(ids.operators.at(static_cast<size_t>(op)) == share.consumers[i].op,
						       "ids: a consumer's id");
						Expect(ids.operators.at(static_cast<size_t>(replacement)) == share.consumers[i].replacement,
						       "ids: a compensation's id");
						auto &consumer_op = shared.object.at("operators").array.at(static_cast<size_t>(op));
						auto &output = consumer_op.object.at("output");
						auto bindings = share.consumers[i].replacement->GetColumnBindings();
						Expect(bindings.size() == output.array.size(), "a compensation as wide as its consumer");
						for (size_t k = 0; k < bindings.size() && k < output.array.size(); k++) {
							auto found = ids.columns.find(
							    {bindings[k].table_index.index, bindings[k].column_index.GetIndex()});
							Expect(found != ids.columns.end() && found->second == output.array[k].integer,
							       "ids: a compensation's top binding names its consumer's column");
						}
					}
				}
				auto again = qod::PlanForFacts(*con.context, sql);
				again.shares.clear();
				alone = qod::DescribePlanFacts(*con.context, again, {}, {});
			});
		} catch (std::exception &error) {
			Expect(false, "shares: " + std::string(error.what()));
		}
		Expect(RefusalOf(shared).empty() && RefusalOf(alone).empty(), "shares: described");
		if (RefusalOf(shared).empty() && RefusalOf(alone).empty()) {
			auto root = shared.object.at("root").integer;
			auto &ops = shared.object.at("operators").array;
			auto &alone_ops = alone.object.at("operators").array;
			auto &columns = shared.object.at("columns").array;
			auto &alone_columns = alone.object.at("columns").array;
			Expect(Text(alone.object.at("shares")) == "[]", "no share planned: shares is empty");
			Expect(alone.object.at("root").integer == root && alone_ops.size() == static_cast<size_t>(root) + 1,
			       "plan A alone ends at its root");
			Expect(Text(alone.object.at("result")) == Text(shared.object.at("result")) &&
			           Text(alone.object.at("schema")) == Text(shared.object.at("schema")),
			       "the same result and schema");
			for (size_t i = 0; i < alone_ops.size() && i < ops.size(); i++) {
				Expect(Text(ops[i]) == Text(alone_ops[i]),
				       "plan A's operator " + std::to_string(i) + " is as with no share");
			}
			Expect(ops.size() > alone_ops.size(), "the share operators come after the root");
			for (size_t i = 0; i < alone_columns.size() && i < columns.size(); i++) {
				Expect(Text(columns[i]) == Text(alone_columns[i]),
				       "plan A's column " + std::to_string(i) + " is as with no share");
			}
			Expect(shared.object.at("hash").string != alone.object.at("hash").string, "the shares are hashed");
			auto &share = shared.object.at("shares").array.at(0);
			Expect(share.object.at("id").integer == 0, "the share's id is its position");
			Expect(share.object.at("cteId").integer == static_cast<int64_t>(Ops(alone, "materialized_cte").size()),
			       "the share's cte id continues plan A's");
			for (auto &consumer : share.object.at("consumers").array) {
				auto replacement = consumer.object.at("replacement").integer;
				for (auto &from : consumer.object.at("from").array) {
					Expect(from.integer == -1 || from.integer >= static_cast<int64_t>(alone_columns.size()),
					       "a compensation copies its own columns, never plan A's");
				}
				// The compensation reads the cover through a reference of the share's cte id.
				auto id = replacement;
				while (ops.at(static_cast<size_t>(id)).object.at("type").string != "cte_ref" &&
				       !ops.at(static_cast<size_t>(id)).object.at("children").array.empty()) {
					id = ops.at(static_cast<size_t>(id)).object.at("children").array.at(0).integer;
				}
				auto &reference = ops.at(static_cast<size_t>(id));
				Expect(reference.object.at("type").string == "cte_ref" &&
				           reference.object.at("cteId").integer == share.object.at("cteId").integer,
				       "a compensation reads its cover's reference");
			}
			auto twice = FactsOf(con, sql);
			Expect(twice.object.count("hash") && twice.object.at("hash").string == shared.object.at("hash").string,
			       "the same statement, the same hash, shares included");
		}
	}

	// ---- DuckLake: the kind, and time travel
	auto loaded = con.Query("LOAD ducklake");
	auto required = std::getenv("QOD_NODE_REQUIRE_DUCKLAKE");
	if (required && std::string(required) == "1") {
		Expect(!loaded->HasError(), "DuckLake loads (QOD_NODE_REQUIRE_DUCKLAKE=1)");
	}
	if (!loaded->HasError()) {
		auto dir = std::filesystem::temp_directory_path() / "qod-plan-facts-lake";
		std::filesystem::remove_all(dir);
		std::filesystem::create_directories(dir);
		auto path = dir.generic_string();
		auto attach = con.Query("ATTACH 'ducklake:" + path + "/catalog.duckdb' AS lake (DATA_PATH '" + path + "/data/')");
		Expect(!attach->HasError(), "DuckLake attach");
		con.Query("CREATE TABLE lake.main.t AS SELECT * FROM memory.main.t");
		auto lake = FactsOf(con, "SELECT g, sum(v) AS s FROM lake.main.t WHERE k < 50 GROUP BY g");
		auto lake_gets = Ops(lake, "get");
		Expect(lake_gets.size() == 1 && lake_gets[0]->object.at("kind").string == "ducklake", "a DuckLake table's kind");
		Expect(lake_gets.size() == 1 && lake_gets[0]->object.at("catalog").string == "lake", "its catalog");
		Expect(lake_gets.size() == 1 && Text(lake_gets[0]->object.at("filters")) ==
		                                   R"([{"column":"k","op":"<","type":"INTEGER","value":"50"}])",
		       "a filter pushed into a DuckLake scan");
		auto lake_count = FactsOf(con, "SELECT count(*) AS c FROM lake.main.t");
		auto lake_count_gets = Ops(lake_count, "get");
		Expect(lake_count_gets.size() == 1, "a DuckLake count reads one get");
		if (lake_count_gets.size() == 1) {
			for (auto &id : lake_count_gets[0]->object.at("output").array) {
				auto &column = Column(lake_count, id.integer);
				Expect(column.object.count("virtual") == 1 && column.object.count("name") == 0 &&
				           column.object.count("source") == 0,
				       "a DuckLake placeholder column: virtual, no name, no source: " + Text(column));
			}
		}
		ExpectRefusal(con, "SELECT * FROM lake.main.t AT (VERSION => 1)", "caller_time_travel");
		con.Query("DETACH lake");
		std::filesystem::remove_all(dir);
	} else {
		std::cout << "DuckLake cases skipped: LOAD ducklake failed: " << loaded->GetError() << "\n";
	}

	std::cout << "plan_facts_test: " << failures << " failures\n";
	return failures ? 1 : 0;
}
