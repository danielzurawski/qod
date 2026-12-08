// The differential test of the distributed SELECT engine (plan 6): generated queries over dbgen's scale factor 0.01,
// each composed from the stage graph the manager's planner chose for its facts and compared with the query's own
// answer. The manager's EngineDifferentialSpec drives it in two passes over one queries file (`<name>\t<ordered>\t<sql>`
// per line, the SQL on one line, `ordered` 1 when the query orders every column it answers):
//
//   stage_sql_diff_test --facts <queries.tsv> <dir>    writes each query's facts to <dir>/<name>.facts, or the facts
//                                                     call's error to <dir>/<name>.nofacts
//   stage_sql_diff_test --compose <queries.tsv> <dir>  for each <dir>/<name>.graph (the facts' hash, then the graph),
//                                                     renders the stages with qod_plan_write, runs every task after
//                                                     the tasks it reads on one DuckDB, through the in-process
//                                                     exchange and under its directive, and compares the final
//                                                     stage's rows with the query's: in order when `ordered`, else
//                                                     as multisets; a DOUBLE or FLOAT cell within a relative 1e-9,
//                                                     every other cell exactly
//
// Each composed query prints `<name>: same, S stages, T tasks` or `DIFFERS <name>: ...`; the last line is
// `stage_sql_diff: composed C, differ D`. Exit 1 on a difference or any other failure, 77 when the tpch extension does
// not load (a failure under QOD_NODE_REQUIRE_TPCH=1). Built with -DQOD_NODE_TESTS=ON.

#include "stage_runs.hpp"

#include "json.hpp"

#include <cstdlib>
#include <fstream>
#include <sstream>
#include <string>
#include <vector>

using namespace stage_test;

namespace {

struct Query {
	std::string name;
	bool ordered = false;
	std::string sql;
};

std::vector<Query> ReadQueries(const std::string &path) {
	std::vector<Query> out;
	std::ifstream in(path);
	std::string line;
	while (std::getline(in, line)) {
		if (line.empty()) {
			continue;
		}
		auto first = line.find('\t');
		auto second = first == std::string::npos ? std::string::npos : line.find('\t', first + 1);
		if (second == std::string::npos) {
			Expect(false, "a queries line of three tab-separated fields: " + line.substr(0, 80));
			continue;
		}
		out.push_back({line.substr(0, first), line.substr(first + 1, second - first - 1) == "1", line.substr(second + 1)});
	}
	return out;
}

bool Exists(const std::string &path) {
	std::ifstream in(path);
	return in.good();
}

std::string FirstLine(const std::string &text) {
	return text.substr(0, text.find('\n'));
}

//! Up to `limit` rows of `rows`, one per line, cells joined by '|'.
std::string Sample(const std::vector<std::vector<std::string>> &rows, size_t limit) {
	std::ostringstream out;
	for (size_t r = 0; r < rows.size() && r < limit; r++) {
		out << "\n    ";
		for (size_t c = 0; c < rows[r].size(); c++) {
			out << (c ? "|" : "") << rows[r][c];
		}
	}
	return out.str();
}

} // namespace

int main(int argc, char **argv) {
	if (argc != 4 || (std::string(argv[1]) != "--facts" && std::string(argv[1]) != "--compose")) {
		std::cerr << "usage: stage_sql_diff_test --facts|--compose <queries.tsv> <dir>" << std::endl;
		return 2;
	}
	auto facts_mode = std::string(argv[1]) == "--facts";
	std::string dir = argv[3];
	auto queries = ReadQueries(argv[2]);
	Node node;
	duckdb::Connection setup(node.db);
	auto loaded = Run(setup, "LOAD tpch");
	if (!loaded.error.empty()) {
		auto required = std::getenv("QOD_NODE_REQUIRE_TPCH");
		if (required && std::string(required) == "1") {
			std::cerr << "FAIL: the tpch extension does not load (QOD_NODE_REQUIRE_TPCH=1): " << loaded.error << std::endl;
			return 1;
		}
		std::cout << "stage_sql_diff: the tpch extension does not load, skipped" << std::endl;
		return 77;
	}
	ExpectOk(setup, "CALL dbgen(sf = 0.01)", "dbgen");
	duckdb::Connection user(node.db);
	TagAsQuackSession(user);
	duckdb::Connection system(node.db);
	TagAsQuackSession(system);
	int written = 0;
	int refused = 0;
	int composed = 0;
	int differ = 0;
	for (auto &q : queries) {
		auto &name = q.name;
		if (facts_mode) {
			Install(user, HandleFor("u-1", false, false, "facts"), name + ": facts handle");
			auto answer = Run(user, q.sql);
			if (!answer.error.empty() || answer.rows.size() != 1) {
				std::ofstream(dir + "/" + name + ".nofacts")
				    << (answer.error.empty() ? "not one row" : FirstLine(answer.error)) << "\n";
				refused++;
				continue;
			}
			std::ofstream(dir + "/" + name + ".facts") << answer.rows[0][0] << "\n";
			written++;
			continue;
		}
		auto graph_path = dir + "/" + name + ".graph";
		if (!Exists(graph_path)) {
			continue;
		}
		std::ifstream in(graph_path);
		std::string hash_line;
		std::string graph_line;
		if (!std::getline(in, hash_line) || !std::getline(in, graph_line) || hash_line.rfind("hash ", 0) != 0 ||
		    graph_line.rfind("graph ", 0) != 0) {
			Expect(false, name + ": a graph file of a hash line and a graph line");
			continue;
		}
		Install(user, HandleFor("u-1", false, false, "facts"), name + ": facts handle");
		auto answer = ExpectOk(user, q.sql, name + ": the facts call");
		if (answer.rows.size() != 1) {
			continue;
		}
		auto facts = qod::ParseJson(answer.rows[0][0]);
		auto &clock = facts.Get("clock", qod::JsonValue::Kind::OBJECT);
		qod::StageClock stage_clock;
		stage_clock.start = clock.Get("start", qod::JsonValue::Kind::INTEGER).integer;
		stage_clock.time_zone = clock.Get("timeZone", qod::JsonValue::Kind::STRING).string;
		stage_clock.calendar = clock.Get("calendar", qod::JsonValue::Kind::STRING).string;
		auto run = NextRun();
		auto graph_text = graph_line.substr(6);
		auto spec = "{\"clock\":" + qod::CanonicalJson(clock) + ",\"columnPolicies\":[],\"graph\":" + graph_text +
		            ",\"hash\":\"" + hash_line.substr(5) + "\",\"run\":\"" + run +
		            "\",\"snapshot\":null,\"sql\":" + qod::CanonicalJson(qod::JsonString(q.sql)) + ",\"v\":1}";
		Install(system, HandleFor("system", false, true), name + ": the writer's handle");
		auto rendered = ExpectOk(system, "SELECT stage, task, sql FROM system.main.qod_plan_write(" + Quoted(spec) + ")",
		                         name + ": the writer call");
		if (!rendered.error.empty()) {
			continue;
		}
		std::vector<qod::StageTask> tasks;
		for (auto &task : rendered.rows) {
			tasks.push_back({std::stoll(task[0]), std::stoll(task[1]), task[2]});
		}
		auto graph = qod::ReadStageGraph(qod::ParseJson(graph_text));
		auto before = failures;
		auto staged = RunStages(user, graph, tasks, run, stage_clock, name);
		auto expected = ExpectOk(setup, q.sql, name + ": the query alone");
		if (failures != before) {
			continue;
		}
		auto described = ExpectOk(setup, "DESCRIBE " + q.sql, name + ": the query's columns");
		std::vector<std::string> types;
		for (auto &column : described.rows) {
			types.push_back(column[1]);
		}
		composed++;
		if (SameRows(staged.rows, expected.rows, q.ordered, types)) {
			std::cout << name << ": same, " << graph.stages.size() << " stages, " << tasks.size() << " tasks"
			          << std::endl;
		} else {
			differ++;
			std::cout << "DIFFERS " << name << ": the stages answer " << staged.rows.size() << " rows, the query "
			          << expected.rows.size() << "\n  sql: " << q.sql << "\n  staged:" << Sample(staged.rows, 5)
			          << "\n  query:" << Sample(expected.rows, 5) << std::endl;
		}
	}
	if (facts_mode) {
		std::cout << "stage_sql_diff: wrote " << written << " facts, " << refused << " refused" << std::endl;
	} else {
		std::cout << "stage_sql_diff: composed " << composed << ", differ " << differ << std::endl;
	}
	if (failures != 0) {
		std::cerr << failures << " failure(s)" << std::endl;
	}
	return failures != 0 || differ != 0 ? 1 : 0;
}
