// What the distributed engine's stage tests share (stage_functions_engine_test, and through stage_runs.hpp
// stage_sql_engine_test, plan_write_engine_test and stage_sql_tpch_test; no_engine_test too, on a build without
// the engine): a DuckDB with qod-node's hooks whose decider allows everything, connections tagged as quack
// sessions, and the handles a stage task runs under.
#pragma once

#include "authz.hpp"
#include "decide_client.hpp"
#include "node_hooks.hpp"
#include "test_handles.hpp"

#include "duckdb.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/client_context_state.hpp"

#include <iostream>
#include <memory>
#include <optional>
#include <string>
#include <vector>

namespace stage_test {

inline int failures = 0;

inline void Expect(bool condition, const std::string &what) {
	if (!condition) {
		std::cerr << "FAIL: " << what << std::endl;
		failures++;
	}
}

struct Answer {
	std::string error;
	std::vector<std::vector<std::string>> rows;
};

//! `sql`'s rows on `con`, each cell as text, or its error. A NULL cell reads `null_cell` when it is set, else as
//! DuckDB writes a NULL value (`NULL`).
inline Answer Run(duckdb::Connection &con, const std::string &sql,
                  const std::optional<std::string> &null_cell = std::nullopt) {
	Answer answer;
	auto result = con.Query(sql);
	if (result->HasError()) {
		answer.error = result->GetError();
		return answer;
	}
	while (auto chunk = result->Fetch()) {
		if (chunk->size() == 0) {
			break;
		}
		for (duckdb::idx_t r = 0; r < chunk->size(); r++) {
			std::vector<std::string> row;
			for (duckdb::idx_t c = 0; c < chunk->ColumnCount(); c++) {
				auto value = chunk->GetValue(c, r);
				row.push_back(null_cell && value.IsNull() ? *null_cell : value.ToString());
			}
			answer.rows.push_back(std::move(row));
		}
	}
	return answer;
}

inline Answer ExpectOk(duckdb::Connection &con, const std::string &sql, const std::string &what) {
	auto answer = Run(con, sql);
	if (!answer.error.empty()) {
		std::cerr << "FAIL: " << what << ": " << answer.error << std::endl;
		failures++;
	}
	return answer;
}

inline void ExpectRefused(duckdb::Connection &con, const std::string &sql, const std::string &needle,
                          const std::string &what) {
	auto answer = Run(con, sql);
	if (answer.error.find(needle) == std::string::npos) {
		std::cerr << "FAIL: " << what << ": expected \"" << needle << "\", got \""
		          << (answer.error.empty() ? "no error" : answer.error) << "\"" << std::endl;
		failures++;
	}
}

struct FakeQuackSession : public duckdb::ClientContextState {};

inline void TagAsQuackSession(duckdb::Connection &con) {
	con.context->registered_state->Insert(qod::kQuackSessionKey, duckdb::make_shared_ptr<FakeQuackSession>());
}

inline int64_t now_ms = 1761200000000;

inline qod::DecideResult AllowAll(const qod::DecideCall &) {
	qod::DecideResult result;
	result.status = qod::DecideResult::Status::Allow;
	result.has_verdict = true;
	result.verdict.expires_at = now_ms + 60000;
	return result;
}

inline std::string Quoted(const std::string &text) {
	std::string out = "'";
	for (auto c : text) {
		out += c;
		if (c == '\'') {
			out += '\'';
		}
	}
	return out + "'";
}

//! A handle for `principal_id` (a tenant user unless `superuser` or `system`), with task `task` and the
//! stage directive `stage` (raw JSON, empty for none).
inline std::string HandleFor(const std::string &principal_id, bool superuser = false, bool system = false,
                             const std::string &task = "", const std::string &stage = "") {
	qod_test::MintSpec spec;
	spec.principal_id = principal_id;
	spec.exp = now_ms + 60000;
	spec.superuser = superuser;
	spec.system = system;
	spec.task = task;
	spec.stage = stage;
	return qod_test::MintWith(spec);
}

//! Installs a fresh handle on `con`; a failed prelude is a failure.
inline void Install(duckdb::Connection &con, const std::string &handle, const std::string &what) {
	ExpectOk(con, qod_test::Prelude(handle), what + ": prelude");
}

//! A DuckDB with qod-node's hooks, deciding every statement allowed: node `node_id` under `key`, on `clock`.
struct Node {
	duckdb::DuckDB db;
	std::shared_ptr<qod::NodeAuthz> authz;
	//! Its exchange side (plan 4).
	std::shared_ptr<qod::ExchangeNode> exchange;

	explicit Node(const std::string &node_id = qod_test::kNode, const std::string &key = qod_test::kKey,
	              std::function<int64_t()> clock = [] { return now_ms; })
	    : db(nullptr) {
		authz = std::make_shared<qod::NodeAuthz>(node_id, key, std::move(clock));
		exchange = qod::RegisterNodeAuthz(*db.instance, authz, AllowAll);
	}
};

} // namespace stage_test
