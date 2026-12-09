// The differential test of the distributed SELECT engine (plan 6): queries over a generated data set (dbgen's TPC-H by
// default, dsdgen's TPC-DS with `--data tpcds`, at scale factor 0.01 unless `--scale` names another), each composed
// from the stage graph the manager's planner chose for its facts and compared with the query's own answer. The
// manager's EngineDifferentialSpec drives it in two passes over one queries file (`<name>\t<order>\t<sql>` per line,
// the SQL on one line; `order` is `1` when the query's answer is one ordered list (it orders every column it answers,
// or no two of its rows tie on its ORDER BY), `0` when it does not order its rows, `keys:<i>,<j>,...` when its ORDER
// BY, on those result columns, leaves rows that tie on every key and differ elsewhere, among the rows it answers or
// across its LIMIT, followed by `;limit:<n>` when its answer comes out of a LIMIT of n rows):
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
//                                                     of tied keys, but the last when the query answers its LIMIT's
//                                                     n rows, which the LIMIT may cut); a DOUBLE or FLOAT cell within
//                                                     a relative 1e-9, every other cell exactly. A statement that
//                                                     fails answers its error: the query's goes to <dir>/<name>.err,
//                                                     the stages' (the first task that fails) to
//                                                     <dir>/<name>.stages.err, and both must fail with the same
//                                                     message, DuckDB's excerpt of the failed statement left out
//                                                     (stage_diff.hpp)
//   stage_sql_diff_test --rows <reads.tsv> <dir>       runs each read (`<name>\t<sql>` per line, the SQL on one
//                                                     line) on the generated data on a plain connection and writes its
//                                                     rows to <dir>/<name>.rows (one line per row, cells tab-separated,
//                                                     NULL as \N), or its error's first line to <dir>/<name>.rowserr:
//                                                     the manager's key range reads (KeyRangeSql) run through it; the
//                                                     last line is `stage_sql_diff: read R, refused F` (a refused
//                                                     read is the caller's to judge, not a failure)
//
// Each takes `--data tpch|tpcds` (tpch when absent) and `--scale <factor>` (0.01 when absent) after the operands, or
// `--setup <file.sql>` instead of both: the file's statements build the data set (any tables, no extension needed), for
// data sets other than the TPC ones. Each composed query prints `<name>: same, S stages, T tasks` (`same error`, or
// `same on its determined part` for
// `keys:`) or `DIFFERS <name>: ...`; the last line is `stage_sql_diff: composed C, differ D`. Exit 1 on a difference
// or any other failure, 77 when the data set's extension does not load (a failure under QOD_NODE_REQUIRE_TPCH=1, or
// QOD_NODE_REQUIRE_TPCDS=1 for tpcds). Built with -DQOD_NODE_TESTS=ON.

#include "stage_diff.hpp"
#include "stage_runs.hpp"

#include "json.hpp"

#include <cctype>
#include <cstdlib>
#include <fstream>
#include <regex>
#include <sstream>
#include <string>
#include <utility>
#include <vector>

using namespace stage_test;

namespace {

struct Query {
	std::string name;
	bool ordered = false;
	//! The result columns of an ORDER BY that leaves ties (`keys:`), empty otherwise.
	std::vector<size_t> tie_keys;
	//! The LIMIT such a query's answer comes out of (`;limit:<n>`), 0 when none.
	size_t limit = 0;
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
			auto keys = order.substr(5);
			auto limit = keys.find(";limit:");
			if (limit != std::string::npos) {
				auto n = ReadKeys(keys.substr(limit + 7));
				q.limit = n.size() == 1 ? n[0] : 0;
				keys = q.limit == 0 ? "" : keys.substr(0, limit);
			}
			q.tie_keys = ReadKeys(keys);
			if (q.tie_keys.empty()) {
				Expect(false, q.name + ": an order of 0, 1 or keys:<columns>[;limit:<n>], not " + order);
				continue;
			}
		} else if (order == "0" || order == "1") {
			q.ordered = order == "1";
		} else {
			Expect(false, q.name + ": an order of 0, 1 or keys:<columns>[;limit:<n>], not " + order);
			continue;
		}
		out.push_back(std::move(q));
	}
	return out;
}

//! The reads of `--rows`: `<name>\t<sql>` per line, the SQL on one line.
std::vector<std::pair<std::string, std::string>> ReadReads(const std::string &path) {
	std::vector<std::pair<std::string, std::string>> out;
	std::ifstream in(path);
	std::string line;
	while (std::getline(in, line)) {
		if (line.empty()) {
			continue;
		}
		auto tab = line.find('\t');
		if (tab == std::string::npos || tab == 0) {
			Expect(false, "a reads line of a name and a statement: " + line.substr(0, 80));
			continue;
		}
		out.emplace_back(line.substr(0, tab), line.substr(tab + 1));
	}
	return out;
}

//! The data set a run generates: the extension, the call that generates it at a scale factor, and the variable under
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

//! Whether `text` is a scale factor: a positive decimal number, digits with at most one '.' between them.
bool IsScale(const std::string &text) {
	return std::regex_match(text, std::regex("[0-9]+(\\.[0-9]+)?")) && std::strtod(text.c_str(), nullptr) > 0;
}

bool Exists(const std::string &path) {
	std::ifstream in(path);
	return in.good();
}

//! The whole text of the file at `path`, empty when it cannot be read.
std::string ReadAll(const std::string &path) {
	std::ifstream in(path);
	std::stringstream text;
	text << in.rdbuf();
	return text.str();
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
	std::string mode = argc > 1 ? argv[1] : "";
	auto usage = argc < 4 || (argc - 4) % 2 != 0 || (mode != "--facts" && mode != "--compose" && mode != "--rows");
	std::string data_name = "tpch";
	std::string scale = "0.01";
	std::string setup_path;
	auto generated = false;
	for (int i = 4; !usage && i + 1 < argc; i += 2) {
		std::string option = argv[i];
		std::string value = argv[i + 1];
		if (option == "--data" && (value == "tpch" || value == "tpcds")) {
			data_name = value;
			generated = true;
		} else if (option == "--scale" && IsScale(value)) {
			scale = value;
			generated = true;
		} else if (option == "--setup" && !value.empty()) {
			setup_path = value;
		} else {
			usage = true;
		}
	}
	// A setup file builds the whole data set: it names no generator and no scale.
	usage = usage || (!setup_path.empty() && generated);
	if (usage) {
		std::cerr << "usage: stage_sql_diff_test --facts|--compose|--rows <queries.tsv> <dir> [--data tpch|tpcds]"
		             " [--scale <factor>] | [--setup <file.sql>]"
		          << std::endl;
		return 2;
	}
	auto facts_mode = mode == "--facts";
	auto rows_mode = mode == "--rows";
	std::string dir = argv[3];
	auto data = DataSetOf(data_name);
	auto queries = rows_mode ? std::vector<Query>() : ReadQueries(argv[2]);
	Node node;
	duckdb::Connection setup(node.db);
	if (!setup_path.empty()) {
		auto script = ReadAll(setup_path);
		if (script.empty()) {
			std::cerr << "FAIL: the setup file " << setup_path << " is missing or empty" << std::endl;
			return 1;
		}
		auto built = Run(setup, script);
		if (!built.error.empty()) {
			std::cerr << "FAIL: the setup file " << setup_path << ": " << built.error << std::endl;
			return 1;
		}
	}
	auto loaded = setup_path.empty() ? Run(setup, "LOAD " + data.extension) : Answer {};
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
	if (setup_path.empty()) {
		ExpectOk(setup, "CALL " + data.generator + "(sf = " + scale + ")", data.generator);
	}
	if (rows_mode) {
		int read = 0;
		int refused = 0;
		for (auto &entry : ReadReads(argv[2])) {
			auto answer = Run(setup, entry.second, std::string("\\N"));
			if (!answer.error.empty()) {
				std::ofstream(dir + "/" + entry.first + ".rowserr") << FirstLine(answer.error) << "\n";
				refused++;
				continue;
			}
			std::ofstream rows(dir + "/" + entry.first + ".rows");
			for (auto &row : answer.rows) {
				for (size_t c = 0; c < row.size(); c++) {
					Expect(row[c].find_first_of("\t\n") == std::string::npos,
					       entry.first + ": a cell holding a tab or a line break");
					rows << (c ? "\t" : "") << row[c];
				}
				rows << "\n";
			}
			read++;
		}
		std::cout << "stage_sql_diff: read " << read << ", refused " << refused << std::endl;
		if (failures != 0) {
			std::cerr << failures << " failure(s)" << std::endl;
		}
		return failures != 0 ? 1 : 0;
	}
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
			if (SameError(staged.error, expected.error)) {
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
		if (tied ? SameDetermined(staged.rows, expected.rows, q.tie_keys, types, q.limit)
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
