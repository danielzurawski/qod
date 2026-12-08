// The differential test of the distributed SELECT engine (plan 6): queries over a data set generated at scale factor
// 0.01 (dbgen's TPC-H by default, dsdgen's TPC-DS with `--data tpcds`), each composed from the stage graph the
// manager's planner chose for its facts and compared with the query's own answer. The manager's EngineDifferentialSpec
// drives it in two passes over one queries file (`<name>\t<order>\t<sql>` per line, the SQL on one line; `order` is
// `1` when the query's answer is one ordered list (it orders every column it answers, or no two of its rows tie on
// its ORDER BY), `0` when it does not order its rows, `keys:<i>,<j>,...` when its ORDER BY, on those result columns,
// leaves rows that tie on every key and differ elsewhere, among the rows it answers or across its LIMIT):
//
//   stage_sql_diff_test --facts <queries.tsv> <dir>    writes each query's facts to <dir>/<name>.facts, or the facts
//                                                     call's error to <dir>/<name>.nofacts
//   stage_sql_diff_test --compose <queries.tsv> <dir>  for each <dir>/<name>.graph (the facts' hash, then the graph),
//                                                     renders the stages with qod_plan_write, runs every task after
//                                                     the tasks it reads on one DuckDB, through the in-process
//                                                     exchange and under its directive, and compares the final
//                                                     stage's rows with the query's: in order for `1`, as multisets
//                                                     for `0`, on what the query determines for `keys:` (as many
//                                                     rows, the same keys row by row, the same rows within each run
//                                                     of tied keys but the last, which the LIMIT may cut); a DOUBLE
//                                                     or FLOAT cell within a relative 1e-9, every other cell exactly.
//                                                     A statement that fails answers its error: the query's goes to
//                                                     <dir>/<name>.err, the stages' (the first task that fails) to
//                                                     <dir>/<name>.stages.err, and both must fail with the same
//                                                     message, DuckDB's excerpt of the failed statement left out
//
// Both take `--data tpch|tpcds` last (tpch when absent). Each composed query prints `<name>: same, S stages, T tasks`
// (`same error`, or `same on its determined part` for `keys:`) or `DIFFERS <name>: ...`; the last line is
// `stage_sql_diff: composed C, differ D`. Exit 1 on a difference or any other failure, 77 when the data set's
// extension does not load (a failure under QOD_NODE_REQUIRE_TPCH=1, or QOD_NODE_REQUIRE_TPCDS=1 for tpcds). Built
// with -DQOD_NODE_TESTS=ON.

#include "stage_runs.hpp"

#include "json.hpp"

#include <cctype>
#include <cstdlib>
#include <fstream>
#include <sstream>
#include <string>
#include <vector>

using namespace stage_test;

namespace {

using Rows = std::vector<std::vector<std::string>>;

struct Query {
	std::string name;
	bool ordered = false;
	//! The result columns of an ORDER BY that leaves ties (`keys:`), empty otherwise.
	std::vector<size_t> tie_keys;
	std::string sql;
};

//! The column positions `<i>,<j>,...` after `keys:`, or none when the text is not such a list.
std::vector<size_t> ReadKeys(const std::string &text) {
	std::vector<size_t> keys;
	std::stringstream in(text);
	std::string key;
	while (std::getline(in, key, ',')) {
		if (key.empty() || key.find_first_not_of("0123456789") != std::string::npos) {
			return {};
		}
		keys.push_back(std::stoul(key));
	}
	return keys;
}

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
		Query q;
		q.name = line.substr(0, first);
		q.sql = line.substr(second + 1);
		auto order = line.substr(first + 1, second - first - 1);
		if (order.rfind("keys:", 0) == 0) {
			q.ordered = true;
			q.tie_keys = ReadKeys(order.substr(5));
			if (q.tie_keys.empty()) {
				Expect(false, q.name + ": an order of 0, 1 or keys:<columns>, not " + order);
				continue;
			}
		} else if (order == "0" || order == "1") {
			q.ordered = order == "1";
		} else {
			Expect(false, q.name + ": an order of 0, 1 or keys:<columns>, not " + order);
			continue;
		}
		out.push_back(std::move(q));
	}
	return out;
}

//! The data set a run generates: the extension, the call that generates scale factor 0.01, and the variable under
//! which an extension that does not load is a failure rather than a skip.
struct DataSet {
	std::string extension;
	std::string generator;
	std::string required;
};

DataSet DataSetOf(const std::string &name) {
	if (name == "tpcds") {
		return {"tpcds", "dsdgen", "QOD_NODE_REQUIRE_TPCDS"};
	}
	return {"tpch", "dbgen", "QOD_NODE_REQUIRE_TPCH"};
}

bool Exists(const std::string &path) {
	std::ifstream in(path);
	return in.good();
}

std::string FirstLine(const std::string &text) {
	return text.substr(0, text.find('\n'));
}

//! Up to `limit` rows of `rows` from row `from`, one per line, cells joined by '|'.
std::string Sample(const Rows &rows, size_t limit, size_t from = 0) {
	std::ostringstream out;
	for (size_t r = from; r < rows.size() && r < from + limit; r++) {
		out << "\n    ";
		for (size_t c = 0; c < rows[r].size(); c++) {
			out << (c ? "|" : "") << rows[r][c];
		}
	}
	return out.str();
}

//! The first row at which `a` and `b` differ as SameRows compares them (sorted first unless `ordered`), or the
//! shorter one's size; `a` and `b` are left in that order.
size_t FirstDifference(Rows &a, Rows &b, bool ordered, const std::vector<std::string> &types) {
	if (!ordered) {
		std::sort(a.begin(), a.end());
		std::sort(b.begin(), b.end());
	}
	for (size_t r = 0; r < a.size() && r < b.size(); r++) {
		if (!SameRows({a[r]}, {b[r]}, true, types)) {
			return r;
		}
	}
	return std::min(a.size(), b.size());
}

//! Two answers of a query whose ORDER BY, on the result columns `keys`, leaves ties, alike on what the query
//! determines: as many rows, the same keys row by row, and the same rows, as multisets, within each run of rows that
//! tie on every key, but the last run, which the LIMIT may cut anywhere among the tied rows. The runs are the query
//! alone's (`b`); cells compare as SameRows compares them.
bool SameDetermined(const Rows &a, const Rows &b, const std::vector<size_t> &keys,
                    const std::vector<std::string> &types) {
	if (a.size() != b.size()) {
		return false;
	}
	for (auto *rows : {&a, &b}) {
		for (auto &row : *rows) {
			if (row.size() != types.size()) {
				return false;
			}
		}
	}
	auto key_of = [&](const std::vector<std::string> &row) {
		std::vector<std::string> key;
		for (auto k : keys) {
			key.push_back(row[k]);
		}
		return key;
	};
	std::vector<std::string> key_types;
	for (auto k : keys) {
		key_types.push_back(types[k]);
	}
	for (size_t r = 0; r < a.size(); r++) {
		if (!SameRows({key_of(a[r])}, {key_of(b[r])}, true, key_types)) {
			return false;
		}
	}
	size_t start = 0;
	for (size_t r = 1; r <= b.size(); r++) {
		if (r < b.size() && key_of(b[r]) == key_of(b[start])) {
			continue;
		}
		if (r == b.size()) {
			break;
		}
		Rows run_a(a.begin() + static_cast<std::ptrdiff_t>(start), a.begin() + static_cast<std::ptrdiff_t>(r));
		Rows run_b(b.begin() + static_cast<std::ptrdiff_t>(start), b.begin() + static_cast<std::ptrdiff_t>(r));
		if (!SameRows(std::move(run_a), std::move(run_b), false, types)) {
			return false;
		}
		start = r;
	}
	return true;
}

//! `message` without DuckDB's excerpt of the statement that failed (QueryErrorContext::Format: the blanks before
//! `LINE <n>:`, at the start of the message or after a blank, that line, and the line of carets under it when there
//! is one), which quotes a stage task on one side and the query on the other. Nothing else is left out.
std::string WithoutExcerpt(const std::string &message) {
	std::string out;
	size_t at = 0;
	while (at < message.size()) {
		auto line = message.find("LINE ", at);
		if (line == std::string::npos) {
			out += message.substr(at);
			break;
		}
		auto digits = line + 5;
		auto colon = digits;
		while (colon < message.size() && std::isdigit(static_cast<unsigned char>(message[colon]))) {
			colon++;
		}
		auto opens = line == 0 || std::isspace(static_cast<unsigned char>(message[line - 1]));
		if (!opens || colon == digits || colon >= message.size() || message[colon] != ':') {
			out += message.substr(at, digits - at);
			at = digits;
			continue;
		}
		out += message.substr(at, line - at);
		while (!out.empty() && std::isspace(static_cast<unsigned char>(out.back()))) {
			out.pop_back();
		}
		auto end = message.find('\n', line);
		if (end == std::string::npos) {
			break;
		}
		at = end;
		auto next = end + 1;
		auto blanks = message.find_first_not_of(" \t", next);
		if (blanks != std::string::npos && message[blanks] == '^') {
			auto caret_end = message.find('\n', blanks);
			at = caret_end == std::string::npos ? message.size() : caret_end;
		}
	}
	return out;
}

//! What a side answered, for a DIFFERS line: its rows or its error's first line, the verb in the plural for the
//! stages.
std::string Outcome(const Answer &answer, bool plural) {
	if (!answer.error.empty()) {
		return (plural ? "fail: " : "fails: ") + FirstLine(answer.error);
	}
	return (plural ? "answer " : "answers ") + std::to_string(answer.rows.size()) + " rows";
}

} // namespace

int main(int argc, char **argv) {
	auto data_named = argc == 6 && std::string(argv[4]) == "--data" &&
	                  (std::string(argv[5]) == "tpch" || std::string(argv[5]) == "tpcds");
	if ((argc != 4 && !data_named) || (std::string(argv[1]) != "--facts" && std::string(argv[1]) != "--compose")) {
		std::cerr << "usage: stage_sql_diff_test --facts|--compose <queries.tsv> <dir> [--data tpch|tpcds]"
		          << std::endl;
		return 2;
	}
	auto facts_mode = std::string(argv[1]) == "--facts";
	std::string dir = argv[3];
	auto data = DataSetOf(data_named ? argv[5] : "tpch");
	auto queries = ReadQueries(argv[2]);
	Node node;
	duckdb::Connection setup(node.db);
	auto loaded = Run(setup, "LOAD " + data.extension);
	if (!loaded.error.empty()) {
		auto required = std::getenv(data.required.c_str());
		if (required && std::string(required) == "1") {
			std::cerr << "FAIL: the " << data.extension << " extension does not load (" << data.required
			          << "=1): " << loaded.error << std::endl;
			return 1;
		}
		std::cout << "stage_sql_diff: the " << data.extension << " extension does not load, skipped" << std::endl;
		return 77;
	}
	ExpectOk(setup, "CALL " + data.generator + "(sf = 0.01)", data.generator);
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
		auto staged = RunStages(user, graph, tasks, run, stage_clock, name, true);
		auto expected = Run(setup, q.sql);
		if (failures != before) {
			continue;
		}
		auto shape = std::to_string(graph.stages.size()) + " stages, " + std::to_string(tasks.size()) + " tasks";
		if (!staged.error.empty() || !expected.error.empty()) {
			// A statement that fails answers its error, on both sides alike.
			if (!expected.error.empty()) {
				std::ofstream(dir + "/" + name + ".err") << expected.error << "\n";
			}
			if (!staged.error.empty()) {
				std::ofstream(dir + "/" + name + ".stages.err") << staged.error << "\n";
			}
			composed++;
			if (!staged.error.empty() && !expected.error.empty() &&
			    WithoutExcerpt(staged.error) == WithoutExcerpt(expected.error)) {
				std::cout << name << ": same error, " << shape << std::endl;
			} else {
				differ++;
				std::cout << "DIFFERS " << name << ": the stages " << Outcome(staged, true) << ", the query "
				          << Outcome(expected, false) << "\n  sql: " << q.sql << std::endl;
			}
			continue;
		}
		auto described = ExpectOk(setup, "DESCRIBE " + q.sql, name + ": the query's columns");
		std::vector<std::string> types;
		for (auto &column : described.rows) {
			types.push_back(column[1]);
		}
		for (auto key : q.tie_keys) {
			Expect(key < types.size(), name + ": key column " + std::to_string(key) + " of a result of " +
			                               std::to_string(types.size()) + " columns");
		}
		if (failures != before) {
			continue;
		}
		composed++;
		auto tied = !q.tie_keys.empty();
		if (tied ? SameDetermined(staged.rows, expected.rows, q.tie_keys, types)
		         : SameRows(staged.rows, expected.rows, q.ordered, types)) {
			std::string keys;
			for (auto key : q.tie_keys) {
				keys += (keys.empty() ? "" : ",") + std::to_string(key);
			}
			std::cout << name << (tied ? ": same on its determined part (ties on columns " + keys + "), " : ": same, ")
			          << shape << std::endl;
		} else {
			differ++;
			auto at = FirstDifference(staged.rows, expected.rows, q.ordered, types);
			std::cout << "DIFFERS " << name << ": the stages answer " << staged.rows.size() << " rows, the query "
			          << expected.rows.size() << "\n  sql: " << q.sql << "\n  staged:" << Sample(staged.rows, 5)
			          << "\n  query:" << Sample(expected.rows, 5) << "\n  first difference at row " << at
			          << (q.ordered ? "" : " (both sorted)") << ":\n  staged:" << Sample(staged.rows, 3, at)
			          << "\n  query:" << Sample(expected.rows, 3, at) << std::endl;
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
