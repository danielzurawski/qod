// Tests for the re-plan of a facts call (facts_plan.hpp): the optimizer allowlist is pinned against every
// member of DuckDB's OptimizerType, and the plan it gives keeps what any data allows (no statistics folding,
// no late materialization, no IN list turned into a join) while doing the rewrites the planner relies on
// (pushdown, join order, decorrelation, TopN). Built with -DQOD_NODE_TESTS=ON, run by CTest.

#include "facts_plan.hpp"
#include "facts_expressions.hpp"
#include "duckdb.hpp"
#include "duckdb/common/enum_util.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/config.hpp"
#include "duckdb/main/setting_info.hpp"
#include "duckdb/planner/expression/bound_aggregate_expression.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckdb/planner/expression_iterator.hpp"
#include "duckdb/planner/logical_operator_visitor.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/transaction/meta_transaction.hpp"

#include <chrono>
#include <functional>
#include <iostream>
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

//! PlanForFacts(sql) inside a transaction of `con`, then `check` on it; a throw is a failure.
void WithFacts(duckdb::Connection &con, const std::string &sql, const std::function<void(qod::FactsPlan &)> &check) {
	try {
		con.context->RunFunctionInTransaction([&] {
			auto facts = qod::PlanForFacts(*con.context, sql);
			check(facts);
		});
	} catch (std::exception &error) {
		std::cerr << "FAIL: " << sql << " threw: " << error.what() << std::endl;
		failures++;
	}
}

void ExpectRefusal(duckdb::Connection &con, const std::string &sql, const std::string &refusal) {
	WithFacts(con, sql, [&](qod::FactsPlan &facts) {
		Expect(facts.refusal == refusal, sql + ": refusal \"" + facts.refusal + "\", expected \"" + refusal + "\"");
		Expect(!facts.plan, sql + ": a refused statement has no plan");
	});
}

//! The names of every aggregate call in `op`'s aggregates, sorted.
std::multiset<std::string> AggregateNames(duckdb::LogicalOperator &op) {
	std::multiset<std::string> out;
	if (op.type == duckdb::LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY) {
		for (auto &expression : op.expressions) {
			out.insert(expression->Cast<duckdb::BoundAggregateExpression>().Function().GetName().GetIdentifierName());
		}
	}
	for (auto &child : op.children) {
		auto names = AggregateNames(*child);
		out.insert(names.begin(), names.end());
	}
	return out;
}

//! `sql`'s aggregate calls in its facts plan equal `expected`.
void ExpectAggregates(duckdb::Connection &con, const std::string &sql, const std::multiset<std::string> &expected,
                      const std::string &what) {
	WithFacts(con, sql, [&](qod::FactsPlan &facts) {
		Expect(facts.refusal.empty() && facts.plan, what + ": planned");
		if (facts.plan) {
			auto names = AggregateNames(*facts.plan);
			std::string seen;
			for (auto &name : names) {
				seen += " " + name;
			}
			Expect(names == expected, what + ": the aggregates are" + seen);
		}
	});
}

int Count(duckdb::LogicalOperator &op, duckdb::LogicalOperatorType type) {
	int count = op.type == type ? 1 : 0;
	for (auto &child : op.children) {
		count += Count(*child, type);
	}
	return count;
}

duckdb::LogicalGet *FirstGet(duckdb::LogicalOperator &op) {
	if (op.type == duckdb::LogicalOperatorType::LOGICAL_GET) {
		return &op.Cast<duckdb::LogicalGet>();
	}
	for (auto &child : op.children) {
		if (auto get = FirstGet(*child)) {
			return get;
		}
	}
	return nullptr;
}

void NamesIn(const duckdb::Expression &expr, std::set<std::string> &out) {
	if (expr.GetExpressionClass() == duckdb::ExpressionClass::BOUND_FUNCTION) {
		out.insert(expr.Cast<duckdb::BoundFunctionExpression>().Function().GetName().GetIdentifierName());
	}
	duckdb::ExpressionIterator::EnumerateChildren(expr, [&](const duckdb::Expression &child) { NamesIn(child, out); });
}

//! Every scalar function name the plan's expressions call.
std::set<std::string> FunctionNames(duckdb::LogicalOperator &op) {
	std::set<std::string> out;
	duckdb::LogicalOperatorVisitor::EnumerateExpressions(
	    op, [&](duckdb::unique_ptr<duckdb::Expression> *expr) { NamesIn(**expr, out); });
	for (auto &child : op.children) {
		for (auto &name : FunctionNames(*child)) {
			out.insert(name);
		}
	}
	return out;
}

//! Every operator's type and parameters (its expressions, a get's pushed filters), estimates left out, in
//! pre-order: what two plans of one statement differ by when they fold different constants.
std::string PlanText(duckdb::LogicalOperator &op) {
	std::string out = duckdb::EnumUtil::ToString(op.type) + "(";
	for (auto &param : op.ParamsToString()) {
		if (param.first != "Estimated Cardinality") {
			out += param.first + "=" + param.second + ";";
		}
	}
	for (auto &child : op.children) {
		out += PlanText(*child);
	}
	return out + ")";
}

//! An OnSet hook that does nothing: what a setting the clock pin refuses carries.
struct NoOpHook : public duckdb::ExtensionOptionInfo {
	void OnSet(duckdb::ClientContext &, duckdb::SetScope, duckdb::Value &, bool) const override {
	}
};

//! A pin refuses a Calendar or TimeZone carrying an OnSet hook, which SET would run and the pin cannot: on a
//! database opened without its built-in extensions, so that ICU has not declared them, both are declared here
//! with one.
void CheckHookedSettingRefused() {
	duckdb::DBConfig open_config;
	open_config.options.load_extensions = false;
	duckdb::DuckDB db(nullptr, &open_config);
	duckdb::Connection con(db);
	auto &config = duckdb::DBConfig::GetConfig(*db.instance);
	for (auto name : {"TimeZone", "Calendar"}) {
		duckdb::ExtensionOption declared;
		if (config.TryGetExtensionOption(duckdb::Identifier(name), declared)) {
			Expect(false, std::string("a database without its built-in extensions declares no ") + name);
			return;
		}
		duckdb::ExtensionOption option("hooked " + std::string(name), duckdb::LogicalType::VARCHAR, nullptr,
		                               duckdb::Value(""), duckdb::SetScope::AUTOMATIC, false, false);
		option.info = duckdb::make_shared_ptr<NoOpHook>();
		config.AddExtensionOption(duckdb::Identifier(name), std::move(option));
	}
	for (auto clock : {qod::FactsClock {0, "Asia/Tokyo", ""}, qod::FactsClock {0, "", "persian"}}) {
		auto name = clock.time_zone.empty() ? "Calendar" : "TimeZone";
		try {
			con.context->RunFunctionInTransaction([&] {
				auto before = duckdb::MetaTransaction::Get(*con.context).start_timestamp;
				try {
					qod::ClockPin pin(*con.context, clock);
					Expect(false, std::string(name) + " with an OnSet hook: the pin is refused");
				} catch (duckdb::InvalidInputException &error) {
					Expect(std::string(error.what()).find(name) != std::string::npos,
					       std::string(name) + ": the refusal names the setting: " + error.what());
				}
				Expect(duckdb::MetaTransaction::Get(*con.context).start_timestamp == before,
				       std::string(name) + ": a refused pin leaves the start as it was");
			});
		} catch (std::exception &error) {
			Expect(false, std::string(name) + " with an OnSet hook: threw " + error.what());
		}
	}
}

//! Every member of OptimizerType is classified, and the allowlist is exactly the one the design fixed.
void CheckOptimizerClassification() {
	std::set<std::string> included;
	for (int i = 0; i < 256; i++) {
		auto type = static_cast<duckdb::OptimizerType>(i);
		std::string name;
		try {
			name = duckdb::EnumUtil::ToString(type);
		} catch (std::exception &) {
			continue;
		}
		auto handling = qod::FactsOptimizerHandling(type);
		Expect(handling != qod::FactsOptimizer::UNKNOWN, "OptimizerType " + name + " is classified for plan facts");
		if (handling == qod::FactsOptimizer::INCLUDED) {
			included.insert(name);
		}
	}
	std::set<std::string> expected {"EXPRESSION_REWRITER",       "CTE_INLINING",   "AGGREGATE_FUNCTION_REWRITER",
	                                "FILTER_PULLUP",             "FILTER_PUSHDOWN", "CTE_FILTER_PUSHER",
	                                "DELIMINATOR",               "EMPTY_RESULT_PULLUP", "OUTER_JOIN_SIMPLIFICATION",
	                                "JOIN_ORDER",                "UNUSED_COLUMNS", "DUPLICATE_GROUPS",
	                                "BUILD_SIDE_PROBE_SIDE",     "LIMIT_PUSHDOWN", "TOP_N"};
	Expect(included == expected, "the plan facts optimizer allowlist");
}

} // namespace

int main() {
	CheckOptimizerClassification();
	CheckHookedSettingRefused();

	duckdb::DuckDB db(nullptr);
	duckdb::Connection con(db);
	auto create_t =
	    con.Query("CREATE TABLE t AS SELECT range::INTEGER AS k, (range % 7)::INTEGER AS g, range * 0.5 AS v FROM range(100)");
	Expect(!create_t->HasError(), "setup: CREATE TABLE t: " + create_t->GetError());
	auto create_u = con.Query("CREATE TABLE u AS SELECT range::INTEGER AS k, (range % 7)::INTEGER AS w FROM range(50)");
	Expect(!create_u->HasError(), "setup: CREATE TABLE u: " + create_u->GetError());

	// ---- what any data allows: no statistics propagation, no late materialization, no IN join
	WithFacts(con, "SELECT k FROM t WHERE k > 1000", [&](qod::FactsPlan &facts) {
		Expect(facts.refusal.empty() && facts.plan, "a filter the statistics rule out is planned");
		if (facts.plan) {
			Expect(Count(*facts.plan, duckdb::LogicalOperatorType::LOGICAL_EMPTY_RESULT) == 0,
			       "statistics do not fold a filter to an empty result");
			Expect(Count(*facts.plan, duckdb::LogicalOperatorType::LOGICAL_GET) == 1, "one scan");
		}
	});
	WithFacts(con, "SELECT k, v FROM t ORDER BY v DESC LIMIT 5", [&](qod::FactsPlan &facts) {
		Expect(facts.plan && Count(*facts.plan, duckdb::LogicalOperatorType::LOGICAL_TOP_N) == 1, "ORDER BY LIMIT is a TopN");
		Expect(facts.plan && Count(*facts.plan, duckdb::LogicalOperatorType::LOGICAL_GET) == 1,
		       "no late materialization: the TopN reads one scan");
	});
	WithFacts(con, "SELECT (k % 10)::VARCHAR IN ('1', '2', '3', '4', '5', '6', '7') AS hit FROM t",
	          [&](qod::FactsPlan &facts) {
		          Expect(facts.plan && Count(*facts.plan, duckdb::LogicalOperatorType::LOGICAL_CHUNK_GET) == 0,
		                 "a long IN list is no chunk scan");
		          Expect(facts.plan && Count(*facts.plan, duckdb::LogicalOperatorType::LOGICAL_COMPARISON_JOIN) == 0,
		                 "a long IN list is no join");
	          });
	WithFacts(con, "SELECT DISTINCT g::VARCHAR AS s FROM t ORDER BY 1", [&](qod::FactsPlan &facts) {
		bool compressed = false;
		if (facts.plan) {
			for (auto &name : FunctionNames(*facts.plan)) {
				compressed = compressed || name.rfind("__internal_compress", 0) == 0;
			}
		}
		Expect(facts.plan && !compressed, "no compressed materialization");
	});

	// ---- the rewrites the planner relies on
	WithFacts(con, "SELECT k FROM t WHERE k < 10", [&](qod::FactsPlan &facts) {
		auto get = facts.plan ? FirstGet(*facts.plan) : nullptr;
		Expect(get && get->table_filters.HasFilters(), "a filter on a column is pushed into its scan");
	});
	WithFacts(con, "SELECT count(*) AS c FROM t, u WHERE t.k = u.k", [&](qod::FactsPlan &facts) {
		Expect(facts.plan && Count(*facts.plan, duckdb::LogicalOperatorType::LOGICAL_COMPARISON_JOIN) == 1,
		       "a comma join with an equality is a comparison join");
		Expect(facts.plan && Count(*facts.plan, duckdb::LogicalOperatorType::LOGICAL_CROSS_PRODUCT) == 0,
		       "no cross product left");
	});
	WithFacts(con, "SELECT k FROM t WHERE v > (SELECT avg(w) FROM u WHERE u.k = t.k)", [&](qod::FactsPlan &facts) {
		Expect(facts.plan && Count(*facts.plan, duckdb::LogicalOperatorType::LOGICAL_DEPENDENT_JOIN) == 0,
		       "a correlated subquery is decorrelated");
	});

	// ---- what has no facts
	ExpectRefusal(con, "SELECT 1; SELECT 2", "not_a_lone_select");
	ExpectRefusal(con, "INSERT INTO u VALUES (1, 1)", "not_a_lone_select");
	ExpectRefusal(con, "EXPLAIN SELECT 1", "not_a_lone_select");
	ExpectRefusal(con, "SELECT k FROM t WHERE k = $1", "parameters");
	ExpectRefusal(con, "SELECT k FROM t WHERE k = ?", "parameters");
	ExpectRefusal(con, "SELECT random() AS r", "volatile_function");
	ExpectRefusal(con, "SELECT k FROM t WHERE random() < 0.5", "volatile_function");
	ExpectRefusal(con, "SELECT current_query() AS q", "statement_text_function");
	ExpectRefusal(con, "SELECT * FROM duckdb_prepared_statements()", "statement_text_function");
	auto icu = con.Query("LOAD icu");
	Expect(!icu->HasError(), "LOAD icu: " + icu->GetError());
	ExpectRefusal(con, "SELECT TIMESTAMPTZ '2020-01-01 00:00:00+00' + to_hours(k) AS ts FROM t",
	              "session_dependent_function");
	ExpectRefusal(con, "SELECT now() AS n, random() AS r", "volatile_function");

	// ---- lambda bodies are walked
	ExpectRefusal(con, "SELECT list_transform([TIMESTAMP '2020-01-01'], lambda x: x < now()) AS l FROM t",
	              "session_dependent_function");
	ExpectRefusal(con, "SELECT list_transform([TIMESTAMP '2020-01-01' + to_hours(k)], lambda x: x::TIMESTAMPTZ) AS l FROM t",
	              "session_dependent_function");
	ExpectRefusal(con, "SELECT list_transform([k], lambda x: x::VARCHAR || current_query()) AS l FROM t",
	              "statement_text_function");
	WithFacts(con, "SELECT list_transform([k], lambda x: x + 1) AS l FROM t", [&](qod::FactsPlan &facts) {
		Expect(facts.refusal.empty() && facts.plan, "a lambda with no call is planned");
	});
	WithFacts(con,
	          "SELECT CAST(TIMESTAMP '2020-01-01 10:00' AS TIMESTAMPTZ) AS a, CAST(TIMESTAMP '2020-01-01 10:00' AS TIMETZ) AS b",
	          [&](qod::FactsPlan &facts) {
		          Expect(facts.refusal.empty(), "two casts: no refusal \"" + facts.refusal + "\"");
		          // DuckDB 2.0.1 folds the TIMETZ cast without a session call: only the TIMESTAMPTZ one is a time value.
		          Expect(facts.time_values.size() == 1 && facts.time_values[0].type == "TIMESTAMP WITH TIME ZONE",
			       "a cast to TIMESTAMPTZ is one time value, typed");
	          });

	// ---- time values: evaluated once, then folded into the plan
	WithFacts(con, "SELECT current_date AS a, current_date AS b", [&](qod::FactsPlan &facts) {
		Expect(facts.refusal.empty(), "current_date has facts");
		Expect(facts.time_values.size() == 1, "one time value for two calls with the same arguments");
		if (facts.time_values.size() == 1) {
			auto &value = facts.time_values[0];
			Expect(value.function == "current_date", "its function");
			Expect(value.args.empty(), "no arguments");
			Expect(value.type == "DATE", "its type");
			Expect(value.value.size() == 10, "a date value: " + value.value);
		}
		Expect(facts.plan && !FunctionNames(*facts.plan).count("current_date"),
		       "the facts plan holds the folded value, not the call");
	});
	// ---- clock reads fold from the facts' clock; the session reads it does not fix are refused (owner decision
	// 2026-12-03, revised)
	auto create_e = con.Query("CREATE TABLE e AS SELECT TIMESTAMP '2020-01-01' + to_hours(range) AS ts, "
	                          "TIMESTAMPTZ '2020-01-01 00:00:00+00' + to_hours(range) AS tz, "
	                          "DATE '2020-01-01' + range::INTEGER AS d, range::INTEGER AS k FROM range(10)");
	Expect(!create_e->HasError(), "setup: CREATE TABLE e: " + create_e->GetError());
	auto local_view =
	    con.Query("CREATE VIEW local_view AS SELECT ts FROM e WHERE ts > localtimestamp - INTERVAL 1 HOUR");
	Expect(!local_view->HasError(), "setup: local_view: " + local_view->GetError());
	con.Query("CREATE VIEW now_view AS SELECT tz FROM e WHERE tz > now() - INTERVAL 1 HOUR");
	con.Query("SET VARIABLE v = 5");
	con.Query("SET TimeZone = 'America/New_York'");
	con.Query("SET Calendar = 'gregorian'");
	// Planned, each with the clock its transaction and session hold.
	for (auto sql : {"SELECT k FROM e WHERE ts::DATE > current_date - 7",
	                 "SELECT k FROM e WHERE year(d) = year(current_date)",
	                 "SELECT ts FROM e WHERE ts > localtimestamp - INTERVAL 1 HOUR",
	                 "SELECT localtimestamp - INTERVAL 1 HOUR AS x, ts FROM e",
	                 "SELECT ts FROM e WHERE ts > now()::TIMESTAMP - INTERVAL 1 HOUR",
	                 "SELECT tz FROM e WHERE tz > now() - INTERVAL 1 HOUR", "SELECT * FROM local_view",
	                 "SELECT * FROM now_view", "SELECT k FROM e WHERE ts::DATE >= current_date",
	                 "SELECT now()::TIMESTAMP AS n", "SELECT age(ts, ts) AS a FROM e",
	                 "SELECT k FROM e WHERE ts > TIMESTAMPTZ '2020-01-01 10:00:00+00'::TIMESTAMP - INTERVAL 1 HOUR",
	                 "SELECT k FROM e WHERE k < day(TIMESTAMPTZ '2020-01-01 10:00:00+00') + 1",
	                 "SELECT k FROM e WHERE ts > TIMESTAMP '2020-01-01' + (localtimestamp - localtimestamp)"}) {
		WithFacts(con, sql, [&](qod::FactsPlan &facts) {
			Expect(facts.refusal.empty() && facts.plan,
			       std::string(sql) + ": planned, refusal \"" + facts.refusal + "\"");
			auto start = duckdb::MetaTransaction::Get(*con.context).start_timestamp.value;
			Expect(facts.clock.start == start && facts.clock.time_zone == "America/New_York" &&
			           facts.clock.calendar == "gregorian",
			       std::string(sql) + ": the clock is the session's: " + std::to_string(facts.clock.start) + " " +
			           facts.clock.time_zone + " " + facts.clock.calendar);
		});
	}
	WithFacts(con, "SELECT tz FROM e WHERE tz > now() - INTERVAL 1 HOUR", [&](qod::FactsPlan &facts) {
		Expect(facts.time_values.size() == 1, "one time value for now() - INTERVAL 1 HOUR");
		if (facts.time_values.size() == 1) {
			auto &value = facts.time_values[0];
			Expect(value.function == "-" && value.type == "TIMESTAMP WITH TIME ZONE",
			       "the subtraction is the time value: " + value.function + " " + value.type);
			Expect(value.args.size() == 2 && value.args[1] == "01:00:00", "its arguments: now()'s value, the interval");
		}
	});
	WithFacts(con, "SELECT now()::TIMESTAMP AS n", [&](qod::FactsPlan &facts) {
		Expect(facts.time_values.size() == 1 && facts.time_values[0].function == "__cast" &&
		           facts.time_values[0].type == "TIMESTAMP" && facts.time_values[0].args.size() == 1,
		       "the cast of now() is the time value, now()'s value its argument");
	});

	// Refused wherever the statement reaches them, alone and inside a view: the clock does not fix these.
	std::vector<std::string> refused_reads {"current_setting('threads')", "getvariable('v')", "current_schemas(true)",
	                                        "in_search_path('memory', 'main')", "age(ts)", "current_schema()",
	                                        "current_schema", "current_database()", "current_catalog",
	                                        "txid_current()", "pg_catalog.current_database()",
	                                        "pg_catalog.current_schema()", "pg_catalog.current_schemas(true)"};
	for (size_t i = 0; i < refused_reads.size(); i++) {
		auto read = refused_reads[i];
		ExpectRefusal(con, "SELECT " + read + " AS x, k FROM e", "session_dependent_function");
		ExpectRefusal(con, "SELECT k FROM e WHERE (" + read + ")::VARCHAR IS NOT NULL", "session_dependent_function");
		auto view = "read_view_" + std::to_string(i);
		auto created = con.Query("CREATE VIEW " + view + " AS SELECT " + read + " AS x, k FROM e");
		Expect(!created->HasError(), "setup: a view over " + read + ": " + created->GetError());
		ExpectRefusal(con, "SELECT k FROM " + view, "session_dependent_function");
	}
	// A macro that is not DuckDB's own: its body is not read, so whatever it reads is refused.
	con.Query("CREATE MACRO my_setting() AS current_setting('threads')");
	con.Query("CREATE MACRO my_variable() AS getvariable('v')");
	ExpectRefusal(con, "SELECT my_setting() AS x", "session_dependent_function");
	ExpectRefusal(con, "SELECT k FROM e WHERE k < my_variable()", "session_dependent_function");

	// The hash claim, on the plan: planned again in a later transaction under the first answer's clock, the
	// statement folds to the same constants; under another start, to others.
	for (auto sql :
	     {"SELECT k FROM e WHERE ts::DATE > current_date - 7", "SELECT tz FROM e WHERE tz > now() - INTERVAL 1 HOUR"}) {
		qod::FactsClock clock;
		std::string first;
		WithFacts(con, sql, [&](qod::FactsPlan &facts) {
			clock = facts.clock;
			first = facts.plan ? PlanText(*facts.plan) : "";
		});
		std::this_thread::sleep_for(std::chrono::milliseconds(2));
		std::string pinned;
		std::string unpinned;
		std::string moved;
		auto moved_clock = clock;
		moved_clock.start -= 400LL * 24 * 3600 * 1000000;
		try {
			con.context->RunFunctionInTransaction([&] {
				Expect(duckdb::MetaTransaction::Get(*con.context).start_timestamp.value != clock.start,
				       std::string(sql) + ": the later transaction starts later");
				unpinned = PlanText(*qod::PlanForFacts(*con.context, sql).plan);
				{
					qod::ClockPin pin(*con.context, clock);
					pinned = PlanText(*qod::PlanForFacts(*con.context, sql).plan);
				}
				qod::ClockPin pin(*con.context, moved_clock);
				moved = PlanText(*qod::PlanForFacts(*con.context, sql).plan);
			});
		} catch (std::exception &error) {
			Expect(false, std::string(sql) + ": planning again threw: " + error.what());
		}
		Expect(!first.empty() && pinned == first,
		       std::string(sql) + ": under the pin, the same plan:\n" + first + "\n" + pinned);
		Expect(moved != first, std::string(sql) + ": under another start, another plan");
		if (std::string(sql).find("now()") != std::string::npos) {
			Expect(unpinned != first, std::string(sql) + ": without the pin, the later transaction's own clock");
		}
	}

	// TimeZone is pinned: a TIMESTAMPTZ's date folds per the pinned zone.
	con.Query("SET TimeZone = 'UTC'");
	for (auto zone : {"UTC", "Asia/Tokyo"}) {
		try {
			con.context->RunFunctionInTransaction([&] {
				auto clock = qod::ClockOf(*con.context);
				clock.time_zone = zone;
				qod::ClockPin pin(*con.context, clock);
				auto facts =
				    qod::PlanForFacts(*con.context, "SELECT CAST(TIMESTAMPTZ '2020-01-01 23:30:00+00' AS DATE) AS d");
				Expect(facts.clock.time_zone == zone, std::string(zone) + ": the facts read the pinned zone");
				auto expected = std::string(zone) == "UTC" ? "2020-01-01" : "2020-01-02";
				Expect(facts.time_values.size() == 1 && facts.time_values[0].value == expected,
				       std::string(zone) + ": the date folds per the pinned zone");
			});
		} catch (std::exception &error) {
			Expect(false, std::string(zone) + ": the pinned cast threw: " + error.what());
		}
	}

	// The pin puts start, TimeZone and Calendar back, also when the bind throws or the pin refuses a value.
	auto check_restore = [&](const std::string &label) {
		try {
			con.context->RunFunctionInTransaction([&] {
				auto before = qod::ClockOf(*con.context);
				try {
					qod::FactsClock other {before.start - 86400000000LL, "Asia/Tokyo", "persian"};
					qod::ClockPin pin(*con.context, other);
					auto pinned = qod::ClockOf(*con.context);
					Expect(pinned.start == before.start - 86400000000LL && pinned.time_zone == "Asia/Tokyo" &&
					           pinned.calendar == "persian",
					       label + ": the pin holds the clock");
					qod::PlanForFacts(*con.context, "SELECT no_such_column FROM e");
					Expect(false, label + ": the bind throws");
				} catch (std::exception &error) {
					Expect(std::string(error.what()).find("no_such_column") != std::string::npos,
					       label + ": the bind's own error: " + error.what());
				}
				for (auto bad : {qod::FactsClock {before.start + 1, "No/Such_Zone", "persian"},
				                 qod::FactsClock {before.start + 1, "Asia/Tokyo", "no_such_calendar"}}) {
					try {
						qod::ClockPin pin(*con.context, bad);
						Expect(false, label + ": an unknown " + bad.time_zone + " " + bad.calendar + " throws");
					} catch (std::exception &) {
					}
				}
				auto after = qod::ClockOf(*con.context);
				Expect(after.start == before.start && after.time_zone == before.time_zone &&
				           after.calendar == before.calendar,
				       label + ": the clock is back: " + after.time_zone + " " + after.calendar);
			});
		} catch (std::exception &error) {
			Expect(false, label + ": threw: " + error.what());
		}
	};
	con.Query("SET Calendar = 'japanese'");
	check_restore("session settings");
	auto settings = con.Query("SELECT current_setting('TimeZone') || ' ' || current_setting('Calendar') AS s");
	auto chunk = settings->HasError() ? nullptr : settings->Fetch();
	auto restored = chunk && chunk->size() > 0 ? chunk->GetValue(0, 0).ToString() : "no row";
	Expect(restored == "UTC japanese", "TimeZone and Calendar are back: " + restored);
	con.Query("RESET TimeZone");
	con.Query("RESET Calendar");
	check_restore("default settings");
	auto reset = con.Query("SELECT current_setting('Calendar') AS s");
	auto reset_chunk = reset->HasError() ? nullptr : reset->Fetch();
	auto reset_value = reset_chunk && reset_chunk->size() > 0 ? reset_chunk->GetValue(0, 0).ToString() : "no row";
	Expect(reset_value == "gregorian", "an unset Calendar is unset again: " + reset_value);
	// Unset, not set to its default: the session follows a GLOBAL change, which a session value would hide.
	auto global = con.Query("SET GLOBAL Calendar = 'japanese'");
	Expect(!global->HasError(), "SET GLOBAL Calendar: " + global->GetError());
	auto follows = con.Query("SELECT current_setting('Calendar') AS s");
	auto follows_chunk = follows->HasError() ? nullptr : follows->Fetch();
	auto follows_value =
	    follows_chunk && follows_chunk->size() > 0 ? follows_chunk->GetValue(0, 0).ToString() : "no row";
	Expect(follows_value == "japanese", "the session's Calendar follows the GLOBAL one: " + follows_value);
	con.Query("RESET GLOBAL Calendar");

	// A pin whose transaction ends while it lives does not touch it again, nor a later transaction.
	for (auto begin_again : {false, true}) {
		auto label = std::string(begin_again ? "committed, then a new transaction" : "committed");
		con.Query("SET TimeZone = 'UTC'");
		con.Query("BEGIN");
		auto begun = duckdb::MetaTransaction::Get(*con.context).start_timestamp.value;
		int64_t later = 0;
		{
			qod::ClockPin pin(*con.context, qod::FactsClock {begun - 1000000, "Asia/Tokyo", "persian"});
			Expect(duckdb::MetaTransaction::Get(*con.context).start_timestamp.value == begun - 1000000,
			       label + ": the pin holds the start");
			auto committed = con.Query("COMMIT");
			Expect(!committed->HasError(), label + ": COMMIT under the pin: " + committed->GetError());
			if (begin_again) {
				con.Query("BEGIN");
				later = duckdb::MetaTransaction::Get(*con.context).start_timestamp.value;
			}
		}
		if (begin_again) {
			Expect(duckdb::MetaTransaction::Get(*con.context).start_timestamp.value == later,
			       label + ": the later transaction keeps its own start");
			con.Query("COMMIT");
		}
		auto after = con.Query("SELECT current_setting('TimeZone') || ' ' || current_setting('Calendar') AS s");
		auto after_chunk = after->HasError() ? nullptr : after->Fetch();
		auto after_value = after_chunk && after_chunk->size() > 0 ? after_chunk->GetValue(0, 0).ToString() : "no row";
		Expect(after_value == "UTC gregorian", label + ": the session's settings are back: " + after_value);
	}
	con.Query("RESET TimeZone");

	// A pin whose clock the session already reads sets nothing, and still undoes a SET run under it.
	{
		con.Query("SET TimeZone = 'UTC'");
		con.Query("BEGIN");
		auto session = qod::ClockOf(*con.context);
		{
			qod::ClockPin pin(*con.context, session);
			duckdb::ExtensionOption calendar;
			auto declared = duckdb::DBConfig::GetConfig(*con.context)
			                    .user_settings.TryGetExtensionOption(duckdb::Identifier("Calendar"), calendar);
			Expect(declared && calendar.setting_index.IsValid() &&
			           !duckdb::ClientConfig::GetConfig(*con.context)
			                .user_settings.IsSet(calendar.setting_index.GetIndex()),
			       "a skipped pin sets nothing");
			auto set_zone = con.Query("SET TimeZone = 'Asia/Tokyo'");
			Expect(!set_zone->HasError(), "SET TimeZone under a skipped pin: " + set_zone->GetError());
			auto set_calendar = con.Query("SET Calendar = 'persian'");
			Expect(!set_calendar->HasError(), "SET Calendar under a skipped pin: " + set_calendar->GetError());
		}
		con.Query("COMMIT");
		auto after = con.Query("SELECT current_setting('TimeZone') || ' ' || current_setting('Calendar') AS s");
		auto after_chunk = after->HasError() ? nullptr : after->Fetch();
		auto after_value = after_chunk && after_chunk->size() > 0 ? after_chunk->GetValue(0, 0).ToString() : "no row";
		Expect(after_value == "UTC gregorian", "a SET under a skipped pin is undone: " + after_value);
		auto global = con.Query("SET GLOBAL Calendar = 'japanese'");
		Expect(!global->HasError(), "SET GLOBAL Calendar: " + global->GetError());
		auto follows = con.Query("SELECT current_setting('Calendar') AS s");
		auto follows_chunk = follows->HasError() ? nullptr : follows->Fetch();
		auto follows_value =
		    follows_chunk && follows_chunk->size() > 0 ? follows_chunk->GetValue(0, 0).ToString() : "no row";
		Expect(follows_value == "japanese", "a skipped pin leaves Calendar unset: " + follows_value);
		con.Query("RESET GLOBAL Calendar");
		con.Query("RESET TimeZone");
	}

	// ---- DuckDB's aggregate rewrite runs as on the node, so the stages compute an average the way one node does:
	// AVG(x) becomes SUM(x) / COUNT(x) with no group, beside a SUM(x) or COUNT(x) of its own argument, or beside a
	// count or average whose argument (and its own) has no NULL; a lone grouped average stays native. k has no NULL.
	ExpectAggregates(con, "SELECT g, avg(k) AS a FROM t GROUP BY g", {"avg"}, "a lone grouped average");
	ExpectAggregates(con, "SELECT avg(k) AS a FROM t", {"count", "sum"}, "an average with no group");
	ExpectAggregates(con, "SELECT g, avg(k) AS a, sum(k) AS s FROM t GROUP BY g", {"count", "sum", "sum"},
	                 "an average beside a sum of its argument");
	ExpectAggregates(con, "SELECT g, avg(k) AS a, count(*) AS c FROM t GROUP BY g", {"count", "count_star", "sum"},
	                 "an average beside count(*) over a column with no NULL");
	auto create_n = con.Query("CREATE TABLE n AS SELECT * FROM t UNION ALL SELECT NULL, 99, NULL");
	Expect(!create_n->HasError(), "setup: CREATE TABLE n: " + create_n->GetError());
	ExpectAggregates(con, "SELECT g, avg(k) AS a, count(*) AS c FROM n GROUP BY g", {"avg", "count_star"},
	                 "an average beside count(*) over a column that holds a NULL");
	// A node whose trusted init SQL turned the rewrite off, by name or with every optimizer, keeps every average
	// native, and so do its facts.
	for (auto &off : std::vector<std::vector<std::string>> {
	         {"SET GLOBAL disabled_optimizers = 'aggregate_function_rewriter'", "RESET GLOBAL disabled_optimizers"},
	         {"SET GLOBAL enable_optimizer = false", "RESET GLOBAL enable_optimizer"}}) {
		auto set = con.Query(off[0]);
		Expect(!set->HasError(), "setup: " + off[0] + ": " + set->GetError());
		ExpectAggregates(con, "SELECT avg(k) AS a FROM t", {"avg"}, "an average with no group, after " + off[0]);
		ExpectAggregates(con, "SELECT g, avg(k) AS a, sum(k) AS s FROM t GROUP BY g", {"avg", "sum"},
		                 "an average beside a sum of its argument, after " + off[0]);
		auto reset = con.Query(off[1]);
		Expect(!reset->HasError(), "setup: " + off[1] + ": " + reset->GetError());
	}

	WithFacts(con, "SELECT 42 AS answer", [&](qod::FactsPlan &facts) {
		Expect(facts.names.size() == 1 && facts.names[0].GetIdentifierName() == "answer", "the result's name");
		Expect(facts.types.size() == 1 && facts.types[0].ToString() == "INTEGER", "the result's type");
		Expect(facts.time_values.empty(), "no time value");
	});

	// The raise-free helpers are callable outside facts_plan.cpp (shared_scans.cpp uses them).
	{
		duckdb::DuckDB db(nullptr);
		duckdb::Connection con(db);
		con.Query("CREATE TABLE r(a INTEGER, b VARCHAR)");
		// Rows, a NULL among them, so that statistics fold neither filter away: over an empty table both plan as an
		// empty result, which holds no expression.
		con.Query("INSERT INTO r VALUES (1, '1'), (2, '2'), (NULL, NULL)");
		con.BeginTransaction();
		auto plan = con.context->ExtractPlan("SELECT a FROM r WHERE a > 1 AND CAST(b AS INTEGER) > 0");
		bool raises = false;
		duckdb::unordered_map<duckdb::TableIndex, duckdb::LogicalOperator *> none;
		duckdb::unordered_set<duckdb::TableIndex> read;
		raises = qod::SubtreeHolds(*plan, none, read, [](const duckdb::Expression &e) { return qod::MayRaise(e); });
		Expect(raises, "a CAST of text may raise (SubtreeHolds over MayRaise)");
		auto clean = con.context->ExtractPlan("SELECT a FROM r WHERE a > 1 OR a IS NULL");
		read.clear();
		Expect(qod::SubtreeHolds(*clean, none, read,
		                         [](const duckdb::Expression &e) {
			                         return e.GetExpressionType() == duckdb::ExpressionType::OPERATOR_IS_NULL;
		                         }),
		       "the IS NULL is planned (a scan's pushed filter included)");
		read.clear();
		Expect(!qod::SubtreeHolds(*clean, none, read, [](const duckdb::Expression &e) { return qod::MayRaise(e); }),
		       "a comparison and an IS NULL over columns raise nothing");
		// A cast raises only when DuckDB bound it able to fail; a CASE node raises nothing of its own, its parts
		// judged on their own.
		auto may_raise = [&](const std::string &sql) {
			auto plan = con.context->ExtractPlan(sql);
			read.clear();
			return qod::SubtreeHolds(*plan, none, read, [](const duckdb::Expression &e) { return qod::MayRaise(e); });
		};
		Expect(!may_raise("SELECT a FROM r WHERE CAST(a AS DECIMAL(18,2)) > 1.5 OR a IS NULL"),
		       "a comparison over a widening cast raises nothing");
		Expect(!may_raise("SELECT CAST(a AS DECIMAL(18,2)) AS d, TRY_CAST(b AS INTEGER) AS i FROM r"),
		       "a widening cast and a TRY_CAST of built-in types raise nothing");
		Expect(may_raise("SELECT a FROM r WHERE CAST(a AS TINYINT) > 1 OR a IS NULL"),
		       "a comparison over a narrowing cast may raise");
		Expect(!may_raise("SELECT CASE WHEN a > 1 THEN b ELSE 'none' END AS c FROM r"),
		       "a CASE whose parts raise nothing raises nothing");
		Expect(may_raise("SELECT CASE WHEN a > 1 THEN CAST(b AS INTEGER) ELSE 0 END AS c FROM r"),
		       "a CASE whose THEN may raise may raise");
		con.Rollback();
	}

	std::cout << "facts_plan_test: " << failures << " failures\n";
	return failures ? 1 : 0;
}
