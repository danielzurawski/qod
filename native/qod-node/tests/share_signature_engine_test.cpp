// Engine tests for block signatures (share_signature.hpp): statements planned for their facts, then the signatures of
// subtrees compared. Built with -DQOD_NODE_TESTS=ON.
#include "facts_plan.hpp"
#include "share_signature.hpp"

#include "duckdb.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/operator/logical_aggregate.hpp"
#include "duckdb/planner/operator/logical_get.hpp"

#include <functional>
#include <iostream>
#include <vector>

namespace {
int failures = 0;
void Expect(bool ok, const std::string &what) {
	if (!ok) {
		std::cerr << "FAIL " << what << std::endl;
		++failures;
	}
}

//! The operators of `type` under `root`, in post-order.
std::vector<duckdb::LogicalOperator *> Operators(duckdb::LogicalOperator &root, duckdb::LogicalOperatorType type) {
	std::vector<duckdb::LogicalOperator *> out;
	std::function<void(duckdb::LogicalOperator &)> walk = [&](duckdb::LogicalOperator &op) {
		for (auto &child : op.children) {
			walk(*child);
		}
		if (op.type == type) {
			out.push_back(&op);
		}
	};
	walk(root);
	return out;
}

//! The aggregates of `sql`'s facts plan, in post-order.
std::vector<duckdb::LogicalOperator *> Aggregates(duckdb::LogicalOperator &root) {
	return Operators(root, duckdb::LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY);
}

struct Signatures {
	std::vector<std::string> skeleton;
	std::vector<std::string> full;
	//! Per aggregate, the canonical text of each table filter of its gets, as CanonicalExpression prints it over
	//! the aggregate's block.
	std::vector<std::vector<std::string>> conjuncts;
};

Signatures Of(duckdb::Connection &con, const std::string &sql) {
	con.BeginTransaction();
	auto facts = qod::PlanForFacts(*con.context, sql);
	Signatures out;
	if (facts.refusal.empty()) {
		for (auto *aggregate : Aggregates(*facts.plan)) {
			out.skeleton.push_back(qod::BlockSignature(*aggregate, qod::SignatureForm::SKELETON));
			out.full.push_back(qod::BlockSignature(*aggregate, qod::SignatureForm::FULL));
			std::vector<std::string> conjuncts;
			for (auto *op : Operators(*aggregate, duckdb::LogicalOperatorType::LOGICAL_GET)) {
				auto &get = op->Cast<duckdb::LogicalGet>();
				for (auto &entry : get.table_filters) {
					auto &id = get.GetColumnIds()[entry.GetIndex().GetIndex()];
					duckdb::BoundColumnRefExpression column(get.GetColumnType(id),
					                                        duckdb::ColumnBinding(get.table_index, entry.GetIndex()));
					conjuncts.push_back(qod::CanonicalExpression(*entry.Filter().ToExpression(column), *aggregate));
				}
			}
			out.conjuncts.push_back(conjuncts);
		}
	}
	con.Rollback();
	return out;
}

//! The skeleton and full signatures of `sql`'s ungrouped aggregates (the outer ones of the cases below), in post-order.
Signatures Ungrouped(duckdb::Connection &con, const std::string &sql) {
	con.BeginTransaction();
	auto facts = qod::PlanForFacts(*con.context, sql);
	Signatures out;
	if (facts.refusal.empty()) {
		for (auto *aggregate : Aggregates(*facts.plan)) {
			if (aggregate->Cast<duckdb::LogicalAggregate>().groups.empty()) {
				out.skeleton.push_back(qod::BlockSignature(*aggregate, qod::SignatureForm::SKELETON));
				out.full.push_back(qod::BlockSignature(*aggregate, qod::SignatureForm::FULL));
			}
		}
	}
	con.Rollback();
	return out;
}
} // namespace

int main() {
	duckdb::DuckDB db(nullptr);
	duckdb::Connection con(db);
	con.Query("CREATE TABLE t AS SELECT i::BIGINT AS k, 'g' || (i % 5)::VARCHAR AS g, (i * 1.25)::DECIMAL(15,2) AS v "
	          "FROM range(1000) r(i)");
	con.Query("CREATE TABLE u AS SELECT i::BIGINT AS k, (i % 7)::BIGINT AS w FROM range(100) r(i)");

	// Two scalar subqueries over t: the same skeleton, other predicates and calls.
	auto similar =
	    Of(con, "SELECT (SELECT count(*) FROM t WHERE k < 100) AS a, (SELECT sum(v) FROM t WHERE k >= 500) AS b");
	Expect(similar.skeleton.size() == 2, "two aggregates");
	Expect(similar.skeleton.size() == 2 && similar.skeleton[0] == similar.skeleton[1],
	       "similar blocks share a skeleton");
	Expect(similar.full.size() == 2 && similar.full[0] != similar.full[1], "their full signatures differ");

	// Calls over other columns: still one skeleton (the scans read other columns of t).
	auto columns =
	    Of(con, "SELECT (SELECT count(*) FROM t WHERE k < 10) AS a, (SELECT avg(v) FROM t WHERE k > 900) AS b");
	Expect(columns.skeleton.size() == 2 && columns.skeleton[0] == columns.skeleton[1],
	       "scans of one table reading other columns share a skeleton");
	Expect(columns.full.size() == 2 && columns.full[0] != columns.full[1], "and differ in full");

	// The same subquery twice: equal full signatures, whatever indexes the binder gave each.
	auto same =
	    Of(con, "SELECT (SELECT sum(v) FROM t WHERE k < 100) AS a, (SELECT sum(v) FROM t WHERE k < 100) AS b");
	Expect(same.full.size() == 2 && same.full[0] == same.full[1], "identical blocks share a full signature");

	// Another table, another join, another group: other skeletons.
	auto tables = Of(con, "SELECT (SELECT count(*) FROM t) AS a, (SELECT count(*) FROM u) AS b");
	Expect(tables.skeleton.size() == 2 && tables.skeleton[0] != tables.skeleton[1], "another table, another skeleton");
	auto groups = Of(con, "SELECT * FROM (SELECT g, count(*) AS c FROM t GROUP BY g) x JOIN "
	                      "(SELECT k % 5 AS g2, count(*) AS c FROM t GROUP BY k % 5) y ON x.c = y.c");
	Expect(groups.skeleton.size() == 2 && groups.skeleton[0] != groups.skeleton[1], "other groups, another skeleton");
	auto joined = Of(con, "SELECT (SELECT count(*) FROM t JOIN u ON t.k = u.k) AS a, "
	                      "(SELECT count(*) FROM t JOIN u ON t.k = u.w) AS b");
	Expect(joined.skeleton.size() == 2 && joined.skeleton[0] != joined.skeleton[1],
	       "another join condition, another skeleton");

	// Two literals of other types against one DECIMAL column (DuckDB binds both to the column's type): the call only
	// has to answer, whether they print alike is DuckDB's binding.
	auto typed =
	    Of(con, "SELECT (SELECT count(*) FROM t WHERE v > 1) AS a, (SELECT count(*) FROM t WHERE v > 1.0) AS b");
	Expect(typed.full.size() == 2, "two aggregates with typed constants");

	// The same blocks, their scans listing the columns in another order: table filters print by the table's column.
	auto ordered = Of(con, "SELECT (SELECT sum(w) FROM u WHERE k < 50 AND w > 1) AS a, "
	                       "(SELECT sum(w) FROM u WHERE w > 1 AND k < 50) AS b");
	Expect(ordered.full.size() == 2 && ordered.full[0] == ordered.full[1],
	       "identical blocks whose scans list their columns in another order share a full signature");

	// A field of a struct column pushed into the scan is not read: two such blocks are never equal.
	con.Query("CREATE TABLE st AS SELECT {'a': i::INTEGER, 'b': (i * 2)::INTEGER} AS s FROM range(100) r(i)");
	auto fields = Of(con, "SELECT (SELECT sum(s.a) FROM st) AS a, (SELECT sum(s.b) FROM st) AS b");
	Expect(fields.full.size() == 2 && fields.full[0] != fields.full[1],
	       "blocks reading other fields of one struct column differ in full");
	Expect(fields.skeleton.size() == 2 && fields.skeleton[0] != fields.skeleton[1],
	       "and in their skeletons");

	// A join condition that is no comparison (DuckDB 2.0 keeps one beside the comparisons) prints.
	auto arbitrary = Of(con, "SELECT (SELECT count(*) FROM t JOIN u ON t.k = u.k AND t.k + u.w > 3) AS a, "
	                         "(SELECT count(*) FROM t JOIN u ON t.k = u.k AND t.k + u.w > 3) AS b");
	Expect(arbitrary.full.size() == 2 && arbitrary.full[0] == arbitrary.full[1],
	       "identical joins with a condition that is no comparison share a full signature");
	auto other = Of(con, "SELECT (SELECT count(*) FROM t JOIN u ON t.k = u.k AND t.k + u.w > 3) AS a, "
	                     "(SELECT count(*) FROM t JOIN u ON t.k = u.k AND t.k + u.w > 4) AS b");
	Expect(other.skeleton.size() == 2 && other.skeleton[0] != other.skeleton[1],
	       "another such condition, another skeleton");

	// Names print quoted: x."y.z" and "x.y".z are other tables, though their raw parts joined by dots read alike.
	con.Query("CREATE SCHEMA x");
	con.Query("CREATE TABLE x.\"y.z\" (k BIGINT)");
	con.Query("CREATE SCHEMA \"x.y\"");
	con.Query("CREATE TABLE \"x.y\".z (k BIGINT)");
	auto dotted = Of(con, "SELECT (SELECT count(*) FROM x.\"y.z\") AS a, (SELECT count(*) FROM \"x.y\".z) AS b");
	Expect(dotted.skeleton.size() == 2 && dotted.skeleton[0] != dotted.skeleton[1],
	       "tables whose dotted names read alike have other skeletons");
	Expect(dotted.full.size() == 2 && dotted.full[0] != dotted.full[1], "and other full signatures");

	// An aggregate call's FILTER and DISTINCT are part of the call: left out of the skeleton, printed in full.
	auto filtered = Of(con, "SELECT (SELECT sum(v) FROM t WHERE k < 100) AS a, "
	                        "(SELECT sum(v) FILTER (WHERE v > 5) FROM t WHERE k < 100) AS b");
	Expect(filtered.skeleton.size() == 2 && filtered.skeleton[0] == filtered.skeleton[1],
	       "a call's FILTER is left out of the skeleton");
	Expect(filtered.full.size() == 2 && filtered.full[0] != filtered.full[1], "and changes the full signature");
	auto distinct = Of(con, "SELECT (SELECT sum(v) FROM t WHERE k < 100) AS a, "
	                        "(SELECT sum(DISTINCT v) FROM t WHERE k < 100) AS b");
	Expect(distinct.skeleton.size() == 2 && distinct.skeleton[0] == distinct.skeleton[1],
	       "a call's DISTINCT is left out of the skeleton");
	Expect(distinct.full.size() == 2 && distinct.full[0] != distinct.full[1], "and changes the full signature");

	// A volatile expression is never read: two blocks holding one are never equal. PlanForFacts refuses such a
	// statement, so it is planned whole here.
	con.Query("CREATE TABLE d AS SELECT i::DOUBLE AS x FROM range(10) r(i)");
	{
		con.BeginTransaction();
		auto plan = con.ExtractPlan("SELECT (SELECT count(*) FROM d WHERE random() < 0.5) AS a, "
		                            "(SELECT count(*) FROM d WHERE random() < 0.5) AS b");
		std::vector<std::string> skeleton;
		std::vector<std::string> full;
		for (auto *aggregate : Aggregates(*plan)) {
			skeleton.push_back(qod::BlockSignature(*aggregate, qod::SignatureForm::SKELETON));
			full.push_back(qod::BlockSignature(*aggregate, qod::SignatureForm::FULL));
		}
		Expect(full.size() == 2 && full[0] != full[1], "blocks with a volatile call differ in full");
		Expect(skeleton.size() == 2 && skeleton[0] != skeleton[1], "and in their skeletons");
		con.Rollback();
	}

	// A conjunct prints a get's column as the table's own, over its block: k < 5 and w < 5 are other conjuncts
	// although each scan reads its one column at position 0, and k < 5 is one conjunct where the scans read k at
	// other positions.
	auto other_columns = Of(con, "SELECT (SELECT count(*) FROM u WHERE k < 5) AS a, "
	                             "(SELECT count(*) FROM u WHERE w < 5) AS b");
	Expect(other_columns.conjuncts.size() == 2 && other_columns.conjuncts[0].size() == 1 &&
	           other_columns.conjuncts[1].size() == 1 && other_columns.conjuncts[0] != other_columns.conjuncts[1],
	       "conjuncts over other columns at one position differ");
	auto other_positions = Of(con, "SELECT (SELECT count(*) FROM u WHERE k < 5) AS a, "
	                               "(SELECT sum(w) FROM u WHERE w > 0 AND k < 5) AS b");
	auto shared_conjunct = false;
	if (other_positions.conjuncts.size() == 2) {
		auto &blocks = other_positions.conjuncts;
		auto &one = blocks[0].size() == 1 ? blocks[0] : blocks[1];
		auto &two = blocks[0].size() == 2 ? blocks[0] : blocks[1];
		shared_conjunct = one.size() == 1 && two.size() == 2 && (one[0] == two[0] || one[0] == two[1]);
	}
	Expect(shared_conjunct, "one conjunct over one column prints alike in two blocks");

	// DuckDB 2.0's cast is the __cast function, with bind data: it prints by what decides it (the types it casts
	// between, TRY or not, the cast set that bound it), so the same cast twice prints alike and another prints apart.
	auto cast_same = Of(con, "SELECT (SELECT sum(CAST(g AS INTEGER)) FROM t WHERE k < 100) AS a, "
	                         "(SELECT sum(CAST(g AS INTEGER)) FROM t WHERE k < 100) AS b");
	Expect(cast_same.full.size() == 2 && cast_same.full[0] == cast_same.full[1],
	       "the same cast twice: equal full signatures");
	auto cast_wider = Of(con, "SELECT (SELECT sum(CAST(g AS INTEGER)) FROM t WHERE k < 100) AS a, "
	                          "(SELECT sum(CAST(g AS BIGINT)) FROM t WHERE k < 100) AS b");
	Expect(cast_wider.full.size() == 2 && cast_wider.full[0] != cast_wider.full[1],
	       "a cast to INTEGER and one to BIGINT: other full signatures");
	auto decimal_same = Of(con, "SELECT (SELECT sum(CAST(v AS DECIMAL(10,2))) FROM t WHERE k < 100) AS a, "
	                            "(SELECT sum(CAST(v AS DECIMAL(10,2))) FROM t WHERE k < 100) AS b");
	Expect(decimal_same.full.size() == 2 && decimal_same.full[0] == decimal_same.full[1],
	       "the same DECIMAL cast twice: equal full signatures");
	auto decimal_wider = Of(con, "SELECT (SELECT sum(CAST(v AS DECIMAL(10,2))) FROM t WHERE k < 100) AS a, "
	                             "(SELECT sum(CAST(v AS DECIMAL(12,2))) FROM t WHERE k < 100) AS b");
	Expect(decimal_wider.full.size() == 2 && decimal_wider.full[0] != decimal_wider.full[1],
	       "a cast to DECIMAL(10,2) and one to DECIMAL(12,2): other full signatures");
	auto try_same = Of(con, "SELECT (SELECT sum(TRY_CAST(g AS INTEGER)) FROM t WHERE k < 100) AS a, "
	                        "(SELECT sum(TRY_CAST(g AS INTEGER)) FROM t WHERE k < 100) AS b");
	Expect(try_same.full.size() == 2 && try_same.full[0] == try_same.full[1],
	       "the same TRY_CAST twice: equal full signatures");
	auto try_other = Of(con, "SELECT (SELECT sum(CAST(g AS INTEGER)) FROM t WHERE k < 100) AS a, "
	                         "(SELECT sum(TRY_CAST(g AS INTEGER)) FROM t WHERE k < 100) AS b");
	Expect(try_other.full.size() == 2 && try_other.full[0] != try_other.full[1],
	       "CAST and TRY_CAST: other full signatures");
	auto cast_predicate = Of(con, "SELECT (SELECT count(*) FROM t WHERE CAST(g AS INTEGER) > 0) AS a, "
	                              "(SELECT count(*) FROM t WHERE CAST(g AS INTEGER) > 5) AS b");
	Expect(cast_predicate.skeleton.size() == 2 && cast_predicate.skeleton[0] == cast_predicate.skeleton[1],
	       "a cast in predicates that differ: one skeleton");
	Expect(cast_predicate.full.size() == 2 && cast_predicate.full[0] != cast_predicate.full[1],
	       "and other full signatures");
	auto cast_predicate_same = Of(con, "SELECT (SELECT count(*) FROM t WHERE CAST(g AS INTEGER) > 0) AS a, "
	                                   "(SELECT count(*) FROM t WHERE CAST(g AS INTEGER) > 0) AS b");
	Expect(cast_predicate_same.full.size() == 2 && cast_predicate_same.full[0] == cast_predicate_same.full[1],
	       "the same predicate with a cast twice: equal full signatures");
	// The skeleton prints a group's expressions: one grouping by a cast is read too.
	auto cast_group = Of(con, "SELECT * FROM (SELECT CAST(k AS INTEGER) AS c, count(*) AS n FROM t WHERE k < 10 "
	                          "GROUP BY CAST(k AS INTEGER)) x JOIN (SELECT CAST(k AS INTEGER) AS c, sum(v) AS n "
	                          "FROM t WHERE k > 20 GROUP BY CAST(k AS INTEGER)) y ON x.c = y.c");
	Expect(cast_group.skeleton.size() == 2 && cast_group.skeleton[0] == cast_group.skeleton[1],
	       "aggregates grouping by the same cast, other predicates and calls: one skeleton");

	// A subtree below a block's SPJ region (an operator IsSpj answers false for, and all under it) is an opaque leaf:
	// the skeleton prints it in full, so blocks whose opaque leaves differ have other skeletons.
	auto opaque_other = Ungrouped(con, "SELECT (SELECT count(*) FROM (SELECT g, sum(k) s FROM t WHERE k < 10 GROUP BY g) "
	                                   "WHERE s > 0) a, (SELECT count(*) FROM (SELECT g, sum(k) s FROM t WHERE k > 500 "
	                                   "GROUP BY g) WHERE s > 0) b");
	Expect(opaque_other.skeleton.size() == 2 && opaque_other.skeleton[0] != opaque_other.skeleton[1],
	       "opaque leaves with other predicates: other skeletons");
	auto opaque_same = Ungrouped(con, "SELECT (SELECT count(*) FROM (SELECT g, sum(k) s FROM t WHERE k < 10 GROUP BY g) "
	                                  "WHERE s > 0) a, (SELECT count(*) FROM (SELECT g, sum(k) s FROM t WHERE k < 10 "
	                                  "GROUP BY g) WHERE s > 5) b");
	Expect(opaque_same.skeleton.size() == 2 && opaque_same.skeleton[0] == opaque_same.skeleton[1],
	       "identical opaque leaves under other region predicates: one skeleton");
	Expect(opaque_same.full.size() == 2 && opaque_same.full[0] != opaque_same.full[1], "and other full signatures");
	auto opaque_join = Ungrouped(con, "SELECT (SELECT count(*) FROM u JOIN (SELECT k, sum(v) s FROM t WHERE k < 10 "
	                                  "GROUP BY k) x ON u.k = x.k) a, (SELECT count(*) FROM u JOIN (SELECT k, sum(v) s "
	                                  "FROM t WHERE k > 50 GROUP BY k) x ON u.k = x.k) b");
	Expect(opaque_join.skeleton.size() == 2 && opaque_join.skeleton[0] != opaque_join.skeleton[1],
	       "a join to opaque leaves with other predicates: other skeletons");

	if (failures) {
		std::cerr << failures << " failure(s)" << std::endl;
		return 1;
	}
	return 0;
}
