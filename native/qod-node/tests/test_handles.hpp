// Session handles for the unit tests, laid out and signed as the manager mints them
// (NodeHandles.scala): the one place the tests' payload shape lives.

#pragma once

#include "authz.hpp"
#include "crypto.hpp"
#include "json_writer.hpp"

#include <cstdint>
#include <cstdio>
#include <map>
#include <string>
#include <vector>

namespace qod_test {

//! The tests' node key and node id.
const std::string kKey(32, '\x42');
const std::string kNode = "quack-acme-db-bi-1";

//! What a test handle says. A superuser has no tenant.
struct MintSpec {
	std::string principal_id;
	int64_t exp = 0;
	std::string node = kNode;
	int64_t policy_version = 1;
	bool superuser = false;
	//! The manager's own statements.
	bool system = false;
	//! Where the node asks for verdicts on this connection's statements.
	std::string replica = "http://127.0.0.1:20900";
	std::string ctx = std::string(64, 'c');
	//! The digest of the principal's S3 credentials (decision 23); empty: none.
	std::string creds;
	//! The session default path the manager expects (CONTRACT Addendum 4 item 22); empty: none.
	std::string path;
	//! The handle's task (node protocol 12): "" an ordinary statement, "facts" the facts call, "stage" a stage
	//! task.
	std::string task;
	//! A stage task's directive as raw JSON (StageDirectiveJson); empty: no `stage` member.
	std::string stage;
	//! The pool's read-only catalogs (decision 24), sorted as the manager writes them; empty: none.
	std::vector<std::string> read_only;
	std::vector<qod::RowPolicy> row_policies;
	std::vector<qod::ColumnPolicy> column_policies;
	std::string policy_bundle;
	//! The key the handle is signed with: the node's (plan 4's multi-node tests give each node its own).
	std::string key = kKey;
};

//! `aliases` as a handle's readOnly array (the tests' aliases need no escaping).
inline std::string ReadOnlyJson(const std::vector<std::string> &aliases) {
	std::string out = "[";
	for (size_t i = 0; i < aliases.size(); i++) {
		out += (i == 0 ? "\"" : ",\"") + aliases[i] + "\"";
	}
	return out + "]";
}

//! The clock stage directives carry unless a test gives one: 2025-10-23T06:13:20Z, UTC, gregorian.
inline qod::StageClock DefaultStageClock() {
	qod::StageClock clock;
	clock.start = 1761200000000000;
	clock.time_zone = "UTC";
	clock.calendar = "gregorian";
	return clock;
}

//! `reads` as {exchange, partition, rows}, each partition sent to by `node` alone (by default the tests' node, which
//! a test's own sends count under), as a directive's reads.
inline std::vector<qod::StageReceive> ReadsFrom(const std::vector<std::vector<int64_t>> &reads,
                                                const std::string &node = kNode) {
	std::vector<qod::StageReceive> out;
	for (auto &read : reads) {
		out.push_back({read[0], read[1], {{node, read[2]}}});
	}
	return out;
}

//! A read's JSON: {exchange, partition, senders: [{node, rows}...]}.
inline qod::JsonValue StageReadJson(const qod::StageReceive &read) {
	std::vector<qod::JsonValue> senders;
	for (auto &sender : read.senders) {
		senders.push_back(qod::JsonObject({{"node", qod::JsonString(sender.node)}, {"rows", qod::JsonInt(sender.rows)}}));
	}
	return qod::JsonObject({{"exchange", qod::JsonInt(read.exchange)},
	                        {"partition", qod::JsonInt(read.partition)},
	                        {"senders", qod::JsonArray(senders)}});
}

//! A stage directive's JSON: `sends` as {exchange, partitions} pairs, `reads` with their senders, its sends
//! compressed with `compression`.
inline std::string StageDirectiveReading(const std::string &run, const std::vector<std::pair<int64_t, int64_t>> &sends,
                                         const std::vector<qod::StageReceive> &reads,
                                         const qod::StageClock &clock = DefaultStageClock(),
                                         const std::string &compression = "lz4") {
	std::vector<qod::JsonValue> send_json;
	for (auto &send : sends) {
		send_json.push_back(qod::JsonObject(
		    {{"exchange", qod::JsonInt(send.first)}, {"partitions", qod::JsonInt(send.second)}}));
	}
	std::vector<qod::JsonValue> read_json;
	for (auto &read : reads) {
		read_json.push_back(StageReadJson(read));
	}
	return qod::CanonicalJson(qod::JsonObject({{"clock", qod::JsonObject({{"calendar", qod::JsonString(clock.calendar)},
	                                                                       {"start", qod::JsonInt(clock.start)},
	                                                                       {"timeZone", qod::JsonString(clock.time_zone)}})},
	                                           {"compression", qod::JsonString(compression)},
	                                           {"run", qod::JsonString(run)},
	                                           {"sends", qod::JsonArray(send_json)},
	                                           {"reads", qod::JsonArray(read_json)}}));
}

//! A stage directive's JSON: `sends` as {exchange, partitions} pairs, `reads` as {exchange, partition, rows}, each
//! sent by the tests' node alone (ReadsFrom).
inline std::string StageDirectiveJson(const std::string &run, const std::vector<std::pair<int64_t, int64_t>> &sends,
                                      const std::vector<std::vector<int64_t>> &reads,
                                      const qod::StageClock &clock = DefaultStageClock(),
                                      const std::string &compression = "lz4") {
	return StageDirectiveReading(run, sends, ReadsFrom(reads), clock, compression);
}

//! A stage directive's JSON whose sends carry receivers (plan 4): each send's `to` as the directive writes it
//! (none when a send has no target).
inline std::string StageDirectiveWithTargets(const std::string &run, const std::vector<qod::StageSend> &sends,
                                             const std::vector<qod::StageReceive> &reads,
                                             const qod::StageClock &clock = DefaultStageClock(),
                                             const std::string &compression = "lz4") {
	std::vector<qod::JsonValue> send_json;
	for (auto &send : sends) {
		std::map<std::string, qod::JsonValue> members {{"exchange", qod::JsonInt(send.exchange)},
		                                                {"partitions", qod::JsonInt(send.partitions)}};
		if (!send.targets.empty()) {
			std::vector<qod::JsonValue> to;
			for (auto &target : send.targets) {
				std::vector<qod::JsonValue> partitions;
				for (auto p : target.partitions) {
					partitions.push_back(qod::JsonInt(p));
				}
				to.push_back(qod::JsonObject({{"address", qod::JsonString(target.address)},
				                              {"credential", qod::JsonString(target.credential)},
				                              {"node", qod::JsonString(target.node)},
				                              {"partitions", qod::JsonArray(partitions)}}));
			}
			members.emplace("to", qod::JsonArray(to));
		}
		send_json.push_back(qod::JsonObject(members));
	}
	std::vector<qod::JsonValue> read_json;
	for (auto &read : reads) {
		read_json.push_back(StageReadJson(read));
	}
	return qod::CanonicalJson(qod::JsonObject({{"clock", qod::JsonObject({{"calendar", qod::JsonString(clock.calendar)},
	                                                                       {"start", qod::JsonInt(clock.start)},
	                                                                       {"timeZone", qod::JsonString(clock.time_zone)}})},
	                                           {"compression", qod::JsonString(compression)},
	                                           {"run", qod::JsonString(run)},
	                                           {"sends", qod::JsonArray(send_json)},
	                                           {"reads", qod::JsonArray(read_json)}}));
}

//! A handle as `spec` says, with a fresh nonce.
inline std::string MintWith(const MintSpec &spec) {
	static int counter = 0;
	char nonce[33];
	std::snprintf(nonce, sizeof(nonce), "%032x", ++counter);
	std::vector<qod::JsonValue> policies;
	for (auto &p : spec.row_policies) {
		policies.push_back(qod::JsonObject({{"id", qod::JsonString(p.id)}, {"catalog", qod::JsonString(p.catalog)},
		    {"schema", qod::JsonString(p.schema)}, {"table", qod::JsonString(p.table)}, {"sql", qod::JsonString(p.sql)}}));
	}
	std::vector<qod::JsonValue> columns;
	for (auto &p : spec.column_policies) {
		columns.push_back(qod::JsonObject({{"id", qod::JsonString(p.id)}, {"catalog", qod::JsonString(p.catalog)},
		    {"schema", qod::JsonString(p.schema)}, {"table", qod::JsonString(p.table)},
		    {"column", qod::JsonString(p.column)}, {"action", qod::JsonString(p.action)}, {"sql", qod::JsonString(p.sql)}}));
	}
	auto payload = std::string("{\"v\":12,\"node\":\"") + spec.node + "\",\"replica\":\"" + spec.replica +
				   "\",\"principal\":{\"id\":\"" + spec.principal_id + "\",\"name\":\"" + spec.principal_id +
				   "\",\"tenant\":" + (spec.superuser ? "null" : "\"acme\"") +
				   ",\"superuser\":" + (spec.superuser ? "true" : "false") +
				   ",\"system\":" + (spec.system ? "true" : "false") + "}," +
				   "\"pool\":\"acme/acme_db/bi\",\"policyVersion\":" + std::to_string(spec.policy_version) +
				   ",\"ctx\":\"" + spec.ctx + "\",\"creds\":\"" + spec.creds + "\",\"path\":\"" + spec.path + "\",\"task\":\"" + spec.task + "\"" +
				   (spec.stage.empty() ? std::string() : ",\"stage\":" + spec.stage) +
				   ",\"readOnly\":" + ReadOnlyJson(spec.read_only) +
				   ",\"rowPolicies\":" + qod::CanonicalJson(qod::JsonArray(policies)) + ",\"columnPolicies\":" + qod::CanonicalJson(qod::JsonArray(columns)) + ",\"policyBundle\":\"" +
				   spec.policy_bundle + "\",\"nonce\":\"" + nonce + "\",\"exp\":" + std::to_string(spec.exp) + "}";
	return qod::ToBase64Url(payload) + "." + qod::Hex(qod::HmacSha256(spec.key, payload));
}

//! A handle for `principal_id` (tenant acme) on `node`, expiring at `exp`, with a fresh nonce.
inline std::string Mint(const std::string &principal_id, int64_t exp, const std::string &node = kNode,
                        int64_t policy_version = 1) {
	MintSpec spec;
	spec.principal_id = principal_id;
	spec.exp = exp;
	spec.node = node;
	spec.policy_version = policy_version;
	return MintWith(spec);
}

//! The manager's prelude carrying `handle`.
inline std::string Prelude(const std::string &handle) {
	return std::string(qod::kPreludePrefix) + handle + qod::kPreludeSuffix;
}

} // namespace qod_test
