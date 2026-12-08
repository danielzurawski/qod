// The stage SQL composition test (the distributed SELECT engine, plan 3): for each of the 22 TPC-H queries over
// dbgen's scale factor 0.01, the facts call answers the query's facts, qod_plan_write renders the stage graph plan 2's
// planner chose for them (tests/golden/stage-sql/qNN.graph: the facts' hash, then the graph), and every task runs
// after the tasks it reads, on one DuckDB, through the in-process exchange and under its directive; the final stage
// must answer what the query answers (a DOUBLE or FLOAT cell within a relative 1e-9, every other cell exactly). A
// fixture planned from other facts than the node answers now is refused plan_drift: regenerate them as the plan says.
// Needs the tpch extension: skipped (exit 77) when it does not load, a failure under QOD_NODE_REQUIRE_TPCH=1. With
// --write-facts <dir>, writes each query's facts to <dir>/qNN.facts instead of composing.
// Built with -DQOD_NODE_TESTS=ON.

#include "stage_runs.hpp"

#include "json.hpp"

#include <cstdlib>
#include <fstream>
#include <string>
#include <vector>

using namespace stage_test;

namespace {

std::string Name(int n) {
	return std::string(n < 10 ? "q0" : "q") + std::to_string(n);
}

} // namespace

int main(int argc, char **argv) {
	std::string fixtures = argc > 1 ? argv[1] : "";
	std::string write_facts;
	if (argc > 2 && std::string(argv[1]) == "--write-facts") {
		write_facts = argv[2];
	}
	Node node;
	duckdb::Connection setup(node.db);
	auto loaded = Run(setup, "LOAD tpch");
	if (!loaded.error.empty()) {
		auto required = std::getenv("QOD_NODE_REQUIRE_TPCH");
		if (required && std::string(required) == "1") {
			std::cerr << "FAIL: the tpch extension does not load (QOD_NODE_REQUIRE_TPCH=1): " << loaded.error << std::endl;
			return 1;
		}
		std::cout << "stage_sql_tpch: the tpch extension does not load, skipped" << std::endl;
		return 77;
	}
	ExpectOk(setup, "CALL dbgen(sf = 0.01)", "dbgen");
	auto queries = ExpectOk(setup, "SELECT query_nr, query FROM tpch_queries() ORDER BY query_nr", "the queries");
	duckdb::Connection user(node.db);
	TagAsQuackSession(user);
	duckdb::Connection system(node.db);
	TagAsQuackSession(system);
	int composed = 0;
	int written_facts = 0;
	for (auto &row : queries.rows) {
		auto number = std::stoi(row[0]);
		auto &sql = row[1];
		auto name = Name(number);
		Install(user, HandleFor("u-1", false, false, "facts"), name + ": facts handle");
		auto answer = ExpectOk(user, sql, name + ": the facts call");
		Expect(answer.rows.size() == 1, name + ": the facts call answers one row");
		if (answer.rows.size() != 1) {
			continue;
		}
		auto facts = qod::ParseJson(answer.rows[0][0]);
		if (!write_facts.empty()) {
			std::ofstream(write_facts + "/" + name + ".facts") << answer.rows[0][0] << "\n";
			written_facts++;
			continue;
		}
		std::ifstream in(fixtures + "/" + name + ".graph");
		std::string hash_line;
		std::string graph_line;
		if (!std::getline(in, hash_line) || !std::getline(in, graph_line) || hash_line.rfind("hash ", 0) != 0 ||
		    graph_line.rfind("graph ", 0) != 0) {
			Expect(false, name + ": a fixture at " + fixtures + "/" + name + ".graph");
			continue;
		}
		auto graph_text = graph_line.substr(6);
		auto &clock = facts.Get("clock", qod::JsonValue::Kind::OBJECT);
		qod::StageClock stage_clock;
		stage_clock.start = clock.Get("start", qod::JsonValue::Kind::INTEGER).integer;
		stage_clock.time_zone = clock.Get("timeZone", qod::JsonValue::Kind::STRING).string;
		stage_clock.calendar = clock.Get("calendar", qod::JsonValue::Kind::STRING).string;
		auto run = NextRun();
		auto spec = "{\"clock\":" + qod::CanonicalJson(clock) + ",\"columnPolicies\":[],\"graph\":" + graph_text +
		            ",\"hash\":\"" + hash_line.substr(5) + "\",\"run\":\"" + run +
		            "\",\"snapshot\":null,\"sql\":" + qod::CanonicalJson(qod::JsonString(sql)) + ",\"v\":1}";
		Install(system, HandleFor("system", false, true), name + ": the writer's handle");
		auto written = ExpectOk(system, "SELECT stage, task, sql FROM system.main.qod_plan_write(" + Quoted(spec) + ")",
		                        name + ": the writer call");
		if (!written.error.empty()) {
			continue;
		}
		std::vector<qod::StageTask> tasks;
		for (auto &task : written.rows) {
			tasks.push_back({std::stoll(task[0]), std::stoll(task[1]), task[2]});
		}
		auto graph = qod::ReadStageGraph(qod::ParseJson(graph_text));
		auto staged = RunStages(user, graph, tasks, run, stage_clock, name);
		auto expected = ExpectOk(setup, sql, name + ": the query alone");
		// `ordered` is a text search for "order by", which holds for the 22 TPC-H queries; ties under a query's sort
		// keys are compared positionally.
		auto ordered = sql.find("order by") != std::string::npos || sql.find("ORDER BY") != std::string::npos;
		Expect(!expected.rows.empty(), name + ": the query answers rows");
		auto described = ExpectOk(setup, "DESCRIBE " + sql, name + ": the query's columns");
		std::vector<std::string> types;
		for (auto &column : described.rows) {
			types.push_back(column[1]);
		}
		if (SameRows(staged.rows, expected.rows, ordered, types)) {
			composed++;
		} else {
			Expect(false, name + ": the stages answer what the query answers (" + std::to_string(staged.rows.size()) +
			                  " rows, the query " + std::to_string(expected.rows.size()) + ")");
		}
		std::cout << name << ": " << graph.stages.size() << " stages, " << tasks.size() << " tasks" << std::endl;
	}
	if (!write_facts.empty()) {
		std::cout << "stage_sql_tpch: wrote " << written_facts << " facts to " << write_facts << std::endl;
		return failures ? 1 : 0;
	}
	Expect(composed == 22, "22 queries composed, got " + std::to_string(composed));
	if (failures != 0) {
		std::cerr << failures << " failure(s)" << std::endl;
		return 1;
	}
	std::cout << "stage_sql_tpch: all passed (" << composed << " queries composed)" << std::endl;
	return 0;
}
