// Running a run's stage tasks in one DuckDB (stage_sql_engine_test, plan_write_engine_test, stage_sql_tpch_test):
// every task after the tasks it reads, through the in-process exchange and under its directive, and comparing the
// final stage's rows with the statement's own.
#pragma once

#include "facts_plan.hpp"
#include "stage_harness.hpp"
#include "stage_sql.hpp"

#include <algorithm>
#include <cmath>
#include <cstdio>
#include <cstdlib>
#include <map>
#include <set>
#include <string>
#include <utility>
#include <vector>

namespace stage_test {

//! Runs `tasks` (RenderStages' answer, stage by stage in graph order) on `con` as `as` (its principal, row policies
//! and column policies; by default the tenant user u-1 with none), each under the directive its stage needs: the
//! facts' `clock`, a producer sends to every exchange its stage feeds, a reader reads its partition of every exchange
//! its stage reads (the task's number for a hash exchange, else 0), counted from what the producers answered. Answers
//! the final stage's rows. With `errors_answer`, a task that fails ends the run and its error is the answer (the
//! stages' answer to a statement that fails), not a failure of the test.
inline Answer RunStages(duckdb::Connection &con, const qod::StageGraph &graph, const std::vector<qod::StageTask> &tasks,
                        const std::string &run, const qod::StageClock &clock, const std::string &what,
                        bool errors_answer = false, const qod_test::MintSpec &as = {}) {
	std::map<std::pair<int64_t, int64_t>, int64_t> sent;
	Answer last;
	for (auto &task : tasks) {
		auto &stage = graph.stages[static_cast<size_t>(task.stage)];
		std::vector<std::pair<int64_t, int64_t>> sends;
		for (auto exchange : stage.outputs) {
			sends.push_back({exchange, graph.exchanges[static_cast<size_t>(exchange)].partitions});
		}
		std::set<std::pair<int64_t, int64_t>> seen;
		std::vector<std::vector<int64_t>> reads;
		for (auto &input : stage.inputs) {
			auto &exchange = graph.exchanges[static_cast<size_t>(input.exchange)];
			auto partition = qod::Partitioned(exchange.kind) ? task.task : 0;
			if (seen.insert({input.exchange, partition}).second) {
				reads.push_back({input.exchange, partition, sent[{input.exchange, partition}]});
			}
		}
		auto name = what + ": stage " + std::to_string(task.stage) + " task " + std::to_string(task.task);
		auto spec = as;
		if (spec.principal_id.empty()) {
			spec.principal_id = "u-1";
		}
		spec.exp = now_ms + 60000;
		spec.task = "stage";
		spec.stage = qod_test::StageDirectiveJson(run, sends, reads, clock);
		Install(con, qod_test::MintWith(spec), name);
		auto answer = errors_answer ? Run(con, task.sql) : ExpectOk(con, task.sql, name);
		if (errors_answer && !answer.error.empty()) {
			return answer;
		}
		if (task.stage == graph.final_stage) {
			last = std::move(answer);
			continue;
		}
		for (auto &row : answer.rows) {
			sent[{std::stoll(row[0]), std::stoll(row[1])}] += std::stoll(row[2]);
		}
	}
	return last;
}

//! A fresh run id per call: 32 lowercase hex digits.
inline std::string NextRun() {
	static int64_t counter = 0;
	char text[33];
	std::snprintf(text, sizeof(text), "%032llx", static_cast<unsigned long long>(++counter));
	return text;
}

//! The stage clock a facts call answered.
inline qod::StageClock ClockOf(const qod::FactsClock &facts) {
	qod::StageClock clock;
	clock.start = facts.start;
	clock.time_zone = facts.time_zone;
	clock.calendar = facts.calendar;
	return clock;
}

//! Two cells alike: equal text, or two numbers within a relative 1e-9 (a DOUBLE summed in another order).
inline bool SameCell(const std::string &a, const std::string &b) {
	if (a == b) {
		return true;
	}
	if (a.empty() || b.empty()) {
		return false;
	}
	char *end_a = nullptr;
	char *end_b = nullptr;
	auto x = std::strtod(a.c_str(), &end_a);
	auto y = std::strtod(b.c_str(), &end_b);
	if (*end_a != '\0' || *end_b != '\0') {
		return false;
	}
	return std::fabs(x - y) <= 1e-9 * std::max(std::fabs(x), std::fabs(y));
}

//! Two cells of a column of `type` (as DuckDB writes it) alike: equal text or, for a DOUBLE or a FLOAT only, two
//! numbers within a relative 1e-9 (summed in another order). A DECIMAL, an integer and every other type compare
//! exactly.
inline bool SameCell(const std::string &a, const std::string &b, const std::string &type) {
	return a == b || ((type == "DOUBLE" || type == "FLOAT") && SameCell(a, b));
}

//! The same rows, in the same order when `ordered`, else as multisets, each cell compared by `same(column, a, b)`.
template <class Same>
inline bool SameRowsBy(std::vector<std::vector<std::string>> a, std::vector<std::vector<std::string>> b, bool ordered,
                       Same same) {
	if (!ordered) {
		std::sort(a.begin(), a.end());
		std::sort(b.begin(), b.end());
	}
	if (a.size() != b.size()) {
		return false;
	}
	for (size_t r = 0; r < a.size(); r++) {
		if (a[r].size() != b[r].size()) {
			return false;
		}
		for (size_t c = 0; c < a[r].size(); c++) {
			if (!same(c, a[r][c], b[r][c])) {
				return false;
			}
		}
	}
	return true;
}

//! The same rows, in the same order when `ordered`, else as multisets; any two numbers within a relative 1e-9.
inline bool SameRows(std::vector<std::vector<std::string>> a, std::vector<std::vector<std::string>> b, bool ordered) {
	return SameRowsBy(std::move(a), std::move(b), ordered,
	                  [](size_t, const std::string &x, const std::string &y) { return SameCell(x, y); });
}

//! The same rows, in the same order when `ordered`, else as multisets; `types` are the columns' types as DuckDB
//! writes them (the facts' schema types), one per column: only DOUBLE and FLOAT cells within a relative 1e-9.
inline bool SameRows(std::vector<std::vector<std::string>> a, std::vector<std::vector<std::string>> b, bool ordered,
                     const std::vector<std::string> &types) {
	for (auto *rows : {&a, &b}) {
		for (auto &row : *rows) {
			if (row.size() != types.size()) {
				return false;
			}
		}
	}
	return SameRowsBy(std::move(a), std::move(b), ordered,
	                  [&](size_t c, const std::string &x, const std::string &y) { return SameCell(x, y, types[c]); });
}

} // namespace stage_test
