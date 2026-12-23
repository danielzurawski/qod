// Unit tests for json and handle: the strict JSON reader, handle verification (format, MAC, shape,
// node, expiry) and the nonce ledger, then the golden handle and prelude NodeHandlesSpec (Scala) pins
// too (the golden file's path is the one argument). Built with -DQOD_NODE_TESTS=ON and run by CTest.

#include "authz.hpp"
#include "crypto.hpp"
#include "handle.hpp"
#include "json.hpp"
#include "test_handles.hpp"

#include <fstream>
#include <functional>
#include <iostream>
#include <stdexcept>
#include <string>
#include <vector>

namespace {

int failures = 0;

void Expect(bool condition, const std::string &what) {
	if (!condition) {
		std::cerr << "FAIL: " << what << std::endl;
		failures++;
	}
}

template <class F>
void ExpectRefused(F f, const std::string &needle, const std::string &what) {
	try {
		f();
		std::cerr << "FAIL: accepted: " << what << std::endl;
		failures++;
	} catch (std::invalid_argument &error) {
		if (std::string(error.what()).find(needle) == std::string::npos) {
			std::cerr << "FAIL: " << what << ": \"" << error.what() << "\" does not mention \"" << needle << "\""
			          << std::endl;
			failures++;
		}
	}
}

const std::string kKey(32, '\x42');
const std::string kNode = "quack-acme-db-bi-1";
const int64_t kNow = 1761200000000;
const std::string kNonce = "0123456789abcdef0123456789abcdef";

const std::string kCtx(64, 'c');

//! A handle payload; `members` goes right before `read_only` (raw JSON members, none: ""), which goes
//! right before "nonce". Node protocol 5: every handle carries ctx, creds, path and readOnly.
std::string Payload(const std::string &node = kNode, int64_t exp = kNow + 60000, const std::string &tenant = "\"acme\"",
                    const std::string &members = ",\"ctx\":\"" + kCtx + "\",\"creds\":\"\",\"path\":\"\"",
                    const std::string &read_only = ",\"readOnly\":[]", const std::string &task = ",\"task\":\"\"") {
	return std::string("{\"v\":13,\"node\":\"") + node +
		   "\",\"replica\":\"http://10.0.0.1:20900\",\"principal\":{\"id\":\"u-1\",\"name\":\"alice\",\"tenant\":" +
		   tenant + ",\"superuser\":false,\"system\":false},\"pool\":\"acme/acme_db/bi\",\"policyVersion\":42" +
		   members + task + read_only + ",\"policyBundle\":\"\",\"rowPolicies\":[],\"columnPolicies\":[],\"nonce\":\"" + kNonce +
		   "\",\"exp\":" + std::to_string(exp) + "}";
}

//! A handle with a valid ctx, an empty creds and path, and the given readOnly members (raw JSON).
std::string PayloadWithReadOnly(const std::string &read_only) {
	return Payload(kNode, kNow + 60000, "\"acme\"", ",\"ctx\":\"" + kCtx + "\",\"creds\":\"\",\"path\":\"\"",
	               read_only);
}

std::string Sign(const std::string &payload, const std::string &key = kKey) {
	return qod::ToBase64Url(payload) + "." + qod::Hex(qod::HmacSha256(key, payload));
}

//! A handle with the given ctx member (raw JSON), an empty creds and an empty path.
std::string PayloadWithCtx(const std::string &ctx_json) {
	return Payload(kNode, kNow + 60000, "\"acme\"", ",\"ctx\":" + ctx_json + ",\"creds\":\"\",\"path\":\"\"");
}

//! A handle with a valid ctx, the given creds member (raw JSON) and an empty path.
std::string PayloadWithCreds(const std::string &creds_json) {
	return Payload(kNode, kNow + 60000, "\"acme\"",
	               ",\"ctx\":\"" + kCtx + "\",\"creds\":" + creds_json + ",\"path\":\"\"");
}

//! A handle with a valid ctx, an empty creds and the given path members (raw JSON, none: "").
std::string PayloadWithPath(const std::string &path_members) {
	return Payload(kNode, kNow + 60000, "\"acme\"", ",\"ctx\":\"" + kCtx + "\",\"creds\":\"\"" + path_members);
}

// The golden handle NodeHandlesSpec (Scala) mints from fixed inputs, and its prelude: both sides agree
// on the handle's format and on the prelude's spelling.
void VerifyGolden(const std::string &path, int64_t version) {
	std::ifstream in(path);
	if (!in) {
		std::cerr << "FAIL: cannot read " << path << std::endl;
		failures++;
		return;
	}
	std::string line, key_hex, text, prelude, ctx, creds, use_path, read_only;
	while (std::getline(in, line)) {
		if (line.rfind("readOnly=", 0) == 0) {
			read_only = line.substr(9);
		} else if (line.rfind("key=", 0) == 0) {
			key_hex = line.substr(4);
		} else if (line.rfind("handle=", 0) == 0) {
			text = line.substr(7);
		} else if (line.rfind("ctx=", 0) == 0) {
			ctx = line.substr(4);
		} else if (line.rfind("creds=", 0) == 0) {
			creds = line.substr(6);
		} else if (line.rfind("path=", 0) == 0) {
			use_path = line.substr(5);
		} else if (line.rfind("prelude=", 0) == 0) {
			prelude = line.substr(8);
		}
	}
	// The manager's spelling of the prelude is the one the node reads a handle out of.
	Expect(!text.empty() && qod::PreludeHandle(prelude) == text, "golden prelude carries the golden handle");
	try {
		auto handle = qod::VerifyHandle(text, qod::FromHex(key_hex), "quack-acme-db-bi-1", 1761200000000);
		Expect(handle.principal.id == "u-1" && handle.principal.name == "alice" && handle.principal.tenant == "acme",
		       "golden principal");
		Expect(!handle.principal.superuser && !handle.principal.system, "golden flags");
		Expect(handle.replica == "http://10.0.0.1:20900" && handle.pool == "acme/acme_db/bi", "golden replica, pool");
		Expect(handle.policy_version == 42 && handle.nonce == "0123456789abcdef0123456789abcdef" &&
		           handle.exp == 1761200060000,
		       "golden version, nonce, exp");
		Expect(!ctx.empty() && handle.ctx == ctx, "golden ctx");
		Expect(!creds.empty() && handle.creds == creds, "golden creds");
		Expect(!use_path.empty() && handle.path == use_path, "golden path");
		Expect(handle.task.empty(), "golden task: an ordinary statement");
		Expect(handle.version == version, "golden handle version");
		std::string joined;
		for (auto &alias : handle.read_only) {
			joined += (joined.empty() ? "" : ",") + alias;
		}
		Expect(!read_only.empty() && joined == read_only, "golden readOnly");
	} catch (std::invalid_argument &error) {
		std::cerr << "FAIL: the golden handle does not verify: " << error.what() << std::endl;
		failures++;
	}
}

} // namespace

void PolicyBudget() {
	auto payload = Payload();
	std::string policies = "[";
	for (int i = 0; i < 300; ++i) {
		if (i)
			policies += ",";
		policies += "{\"id\":\"p" + std::to_string(i) +
		            "\",\"catalog\":\"*\",\"schema\":\"main\",\"table\":\"t\",\"column\":\"c\",\"action\":\"deny\","
		            "\"sql\":\"\"}";
	}
	policies += "]";
	auto at = payload.find("\"columnPolicies\":[]");
	payload.replace(at, std::string("\"columnPolicies\":[]").size(), "\"columnPolicies\":" + policies);
	Expect(qod::VerifyHandle(Sign(payload), kKey, kNode, kNow).column_policies.size() == 300,
	       "policy count is not a per-user 256-entry limit");
	payload.append(qod::kMaxHandlePayloadBytes - payload.size(), ' ');
	Expect(qod::VerifyHandle(Sign(payload), kKey, kNode, kNow).column_policies.size() == 300,
	       "exact payload byte budget accepts a complete handle");
	payload += ' ';
	ExpectRefused([&] { qod::VerifyHandle(Sign(payload), kKey, kNode, kNow); }, "byte budget", "oversize payload");
	ExpectRefused([&] { qod::VerifyHandle(std::string(qod::kMaxEncodedHandleBytes + 1, 'x'), kKey, kNode, kNow); },
	              "byte budget", "encoded handle bounded before decoding");
}

//! A policy naming no catalog, schema or table, or only ASCII whitespace there, refuses the handle,
//! as the manager never signs one.
void BlankPolicyScopes() {
	auto with = [](const std::string &member, const std::string &policies) {
		auto payload = Payload();
		auto empty = "\"" + member + "\":[]";
		payload.replace(payload.find(empty), empty.size(), "\"" + member + "\":" + policies);
		return Sign(payload);
	};
	auto row = [](const std::string &catalog, const std::string &schema, const std::string &table) {
		return "[{\"id\":\"r1\",\"catalog\":\"" + catalog + "\",\"schema\":\"" + schema + "\",\"table\":\"" +
		       table + "\",\"sql\":\"owner = 'alice'\"}]";
	};
	auto column = [](const std::string &catalog, const std::string &schema, const std::string &table,
	                 const std::string &name = "c") {
		return "[{\"id\":\"c1\",\"catalog\":\"" + catalog + "\",\"schema\":\"" + schema + "\",\"table\":\"" +
		       table + "\",\"column\":\"" + name + "\",\"action\":\"deny\",\"sql\":\"\"}]";
	};
	Expect(qod::VerifyHandle(with("rowPolicies", row("*", "main", "t")), kKey, kNode, kNow).row_policies.size() == 1,
	       "row policy with a scope");
	Expect(qod::VerifyHandle(with("columnPolicies", column("db", "*", " t")), kKey, kNode, kNow)
	               .column_policies.size() == 1,
	       "column policy whose table holds a space among other characters");
	for (std::string blank : {"", " ", "   ", "\\t", " \\n\\r ", "\\f\\u000b"}) {
		for (int part = 0; part < 3; ++part) {
			auto catalog = part == 0 ? blank : "db";
			auto schema = part == 1 ? blank : "main";
			auto table = part == 2 ? blank : "t";
			ExpectRefused([&] { qod::VerifyHandle(with("rowPolicies", row(catalog, schema, table)), kKey, kNode, kNow); },
			              "invalid row policy", "blank row policy scope");
			ExpectRefused(
			    [&] { qod::VerifyHandle(with("columnPolicies", column(catalog, schema, table)), kKey, kNode, kNow); },
			    "invalid column policy", "blank column policy scope");
		}
		ExpectRefused(
		    [&] { qod::VerifyHandle(with("columnPolicies", column("db", "main", "t", blank)), kKey, kNode, kNow); },
		    "invalid column policy", "blank column policy column");
	}
}

int main(int argc, char **argv) {
	PolicyBudget();
	BlankPolicyScopes();
	// ---- json
	auto doc = qod::ParseJson(" {\"a\": [1, -2, true, null, \"x\\n\\u00e9\\ud83e\\udd86\"], \"b\": {\"c\": false}} ");
	Expect(doc.Get("a", qod::JsonValue::Kind::ARRAY).array.size() == 5, "json array");
	Expect(doc.Get("a", qod::JsonValue::Kind::ARRAY).array[1].integer == -2, "json negative");
	Expect(doc.Get("a", qod::JsonValue::Kind::ARRAY).array[4].string == "x\n\xc3\xa9\xf0\x9f\xa6\x86", "json escapes");
	Expect(!doc.Get("b", qod::JsonValue::Kind::OBJECT).Get("c", qod::JsonValue::Kind::BOOLEAN).boolean, "json nested");
	ExpectRefused([] { qod::ParseJson("{\"a\":1,\"a\":2}"); }, "duplicate key", "json duplicate key");
	ExpectRefused([] { qod::ParseJson("{\"a\":1.5}"); }, "not an integer", "json fraction");
	ExpectRefused([] { qod::ParseJson("{\"a\":1e3}"); }, "not an integer", "json exponent");
	ExpectRefused([] { qod::ParseJson("{\"a\":01}"); }, "leading zero", "json leading zero");
	ExpectRefused([] { qod::ParseJson("{\"a\":1} x"); }, "trailing", "json trailing");
	ExpectRefused([] { qod::ParseJson("{\"a\":\"\\ud83e\"}"); }, "surrogate", "json lone surrogate");
	ExpectRefused([] { qod::ParseJson("\"a\nb\""); }, "control character", "json raw newline");
	ExpectRefused([] { qod::ParseJson(std::string(40, '[') + std::string(40, ']')); }, "too deep", "json depth");
	ExpectRefused([] { qod::ParseJson("{\"a\":99999999999999999999}"); }, "out of range", "json range");
	ExpectRefused([] { qod::ParseJson("{\"a\":1}").Get("a", qod::JsonValue::Kind::STRING); }, "not a string",
	              "json type");

	// ---- handles
	auto handle = qod::VerifyHandle(Sign(Payload()), kKey, kNode, kNow);
	Expect(handle.principal.id == "u-1" && handle.principal.name == "alice", "handle principal");
	Expect(handle.principal.tenant == "acme" && !handle.principal.superuser && !handle.principal.system,
	       "handle flags");
	Expect(handle.pool == "acme/acme_db/bi" && handle.policy_version == 42 && handle.nonce == kNonce, "handle fields");
	Expect(handle.replica == "http://10.0.0.1:20900" && handle.exp == kNow + 60000, "handle replica, exp");
	Expect(qod::VerifyHandle(Sign(Payload(kNode, kNow + 60000, "null")), kKey, kNode, kNow).principal.tenant.empty(),
	       "handle null tenant");

	auto good = Sign(Payload());
	auto tampered =
	    qod::ToBase64Url(Payload().replace(Payload().find("alice"), 5, "admin")) + good.substr(good.find('.'));
	ExpectRefused([&] { qod::VerifyHandle(tampered, kKey, kNode, kNow); }, "does not verify", "tampered payload");
	ExpectRefused([&] { qod::VerifyHandle(Sign(Payload(), std::string(32, 'x')), kKey, kNode, kNow); },
	              "does not verify", "other key");
	ExpectRefused([&] { qod::VerifyHandle(Sign(Payload("quack-acme-db-bi-2")), kKey, kNode, kNow); }, "another node",
	              "other node");
	ExpectRefused([&] { qod::VerifyHandle(Sign(Payload(kNode, kNow)), kKey, kNode, kNow); }, "expired", "expired");
	ExpectRefused(
	    [&] { qod::VerifyHandle(Sign(Payload(kNode, kNow + qod::kMaxHandleLifetimeMs + 1)), kKey, kNode, kNow); },
	    "too long", "too long");
	ExpectRefused([&] { qod::VerifyHandle("no-dot", kKey, kNode, kNow); }, "malformed handle", "no dot");
	ExpectRefused([&] { qod::VerifyHandle(good + ".x", kKey, kNode, kNow); }, "malformed handle", "two dots");
	ExpectRefused([&] { qod::VerifyHandle(good.substr(0, good.size() - 1) + "G", kKey, kNode, kNow); }, "MAC",
	              "bad hex");
	ExpectRefused([&] { qod::VerifyHandle("!!" + good.substr(good.find('.')), kKey, kNode, kNow); }, "payload",
	              "bad base64");
	auto no_principal =
		std::string("{\"v\":13,\"node\":\"") + kNode +
		"\",\"replica\":\"r\",\"pool\":\"p\",\"policyVersion\":1,\"ctx\":\"" + kCtx +
		"\",\"creds\":\"\",\"path\":\"\",\"task\":\"\",\"readOnly\":[],\"policyBundle\":\"\",\"rowPolicies\":[],\"columnPolicies\":[],\"nonce\":\"" +
		kNonce + "\",\"exp\":" + std::to_string(kNow + 1000) + "}";
	ExpectRefused([&] { qod::VerifyHandle(Sign(no_principal), kKey, kNode, kNow); }, "principal", "no principal");
	auto future = Payload();
	future.replace(future.find("\"v\":13"), 6, "\"v\":14");
	ExpectRefused([&] { qod::VerifyHandle(Sign(future), kKey, kNode, kNow); }, "version", "future version 14");
	for (auto version : {"5", "6", "7", "8"}) {
		auto old = Payload();
		old.replace(old.find("\"v\":13"), 6, std::string("\"v\":") + version);
		ExpectRefused([&] { qod::VerifyHandle(Sign(old), kKey, kNode, kNow); }, "version", "a handle of a node without the filename refusal");
	}
	auto v4 = Payload();
	v4.replace(v4.find("\"v\":13"), 6, "\"v\":4");
	ExpectRefused([&] { qod::VerifyHandle(Sign(v4), kKey, kNode, kNow); }, "version", "version 4 without native RLS");
	// Version 3 is node protocol 5's, whose nodes describe a DuckLake read at an earlier snapshot under
	// the name it had then (review M1): a node of this build refuses it, and such a node refuses a version 4
	// handle.
	auto v3 = Payload();
	v3.replace(v3.find("\"v\":13"), 6, "\"v\":3");
	ExpectRefused([&] { qod::VerifyHandle(Sign(v3), kKey, kNode, kNow); }, "version", "version 3");
	// Version 2 is the handle of node protocols 3 and 4, which do not read readOnly: a node of this build
	// refuses it, and a node of those protocols refuses a version 3 handle, the probe's included, so it
	// stays unroutable. Version 1 is node protocol 2's, whose nodes enforce nothing in the engine.
	auto v2 = Payload();
	v2.replace(v2.find("\"v\":13"), 6, "\"v\":2");
	ExpectRefused([&] { qod::VerifyHandle(Sign(v2), kKey, kNode, kNow); }, "version", "version 2");
	auto v1 = Payload();
	v1.replace(v1.find("\"v\":13"), 6, "\"v\":1");
	ExpectRefused([&] { qod::VerifyHandle(Sign(v1), kKey, kNode, kNow); }, "version", "version 1");
	// Version 9 is node protocol 11's, whose nodes ignore a task and would run a planning call as an
	// ordinary statement: a node of this build refuses it.
	auto v9 = Payload();
	v9.replace(v9.find("\"v\":13"), 6, "\"v\":9");
	ExpectRefused([&] { qod::VerifyHandle(Sign(v9), kKey, kNode, kNow); }, "version", "version 9, without a task");
	// Version 10 is node protocol 12's, whose nodes run plan E's planning call and attach __qod_split at start: a
	// node of this build refuses it.
	auto v10 = Payload();
	v10.replace(v10.find("\"v\":13"), 6, "\"v\":10");
	ExpectRefused([&] { qod::VerifyHandle(Sign(v10), kKey, kNode, kNow); }, "version", "version 10, with a planning call");
	// Version 11 is node protocol 13's, whose nodes refuse range exchanges, ignore a directive's compression and
	// answer no wire column: a node of this build refuses it.
	auto v11 = Payload();
	v11.replace(v11.find("\"v\":13"), 6, "\"v\":11");
	ExpectRefused([&] { qod::VerifyHandle(Sign(v11), kKey, kNode, kNow); }, "version", "version 11, without range exchanges");
	// Version 12 is the previous version, which this node still reads: its payload has the shape of version 13's, so
	// it verifies and carries the same fields.
	auto v12 = Payload();
	v12.replace(v12.find("\"v\":13"), 6, "\"v\":12");
	auto previous = qod::VerifyHandle(Sign(v12), kKey, kNode, kNow);
	auto current = qod::VerifyHandle(Sign(Payload()), kKey, kNode, kNow);
	Expect(previous.node == current.node && previous.replica == current.replica && previous.pool == current.pool &&
	           previous.principal == current.principal && previous.policy_version == current.policy_version &&
	           previous.ctx == current.ctx && previous.creds == current.creds && previous.path == current.path &&
	           previous.task == current.task && previous.read_only == current.read_only &&
	           previous.nonce == current.nonce && previous.exp == current.exp,
	       "a version 12 handle reads as the version 13 one");

	// ---- node protocol 12: every handle carries its task, "", "facts" or "stage"; protocol 13 reads no "plan"
	auto plain = qod::VerifyHandle(Sign(Payload()), kKey, kNode, kNow);
	Expect(plain.task.empty(), "an ordinary statement's task is empty");
	auto plan = Payload(kNode, kNow + 60000, "\"acme\"", ",\"ctx\":\"" + kCtx + "\",\"creds\":\"\",\"path\":\"\"",
	                    ",\"readOnly\":[]", ",\"task\":\"plan\"");
	ExpectRefused([&] { qod::VerifyHandle(Sign(plan), kKey, kNode, kNow); }, "bad task", "plan E's planning call");
	auto facts = Payload(kNode, kNow + 60000, "\"acme\"", ",\"ctx\":\"" + kCtx + "\",\"creds\":\"\",\"path\":\"\"",
	                     ",\"readOnly\":[]", ",\"task\":\"facts\"");
	Expect(qod::VerifyHandle(Sign(facts), kKey, kNode, kNow).task == "facts", "a facts call's task");
	auto other_task = Payload(kNode, kNow + 60000, "\"acme\"", ",\"ctx\":\"" + kCtx + "\",\"creds\":\"\",\"path\":\"\"",
	                          ",\"readOnly\":[]", ",\"task\":\"fragment\"");
	ExpectRefused([&] { qod::VerifyHandle(Sign(other_task), kKey, kNode, kNow); }, "bad task", "an unknown task");
	auto number_task = Payload(kNode, kNow + 60000, "\"acme\"", ",\"ctx\":\"" + kCtx + "\",\"creds\":\"\",\"path\":\"\"",
	                           ",\"readOnly\":[]", ",\"task\":1");
	ExpectRefused([&] { qod::VerifyHandle(Sign(number_task), kKey, kNode, kNow); }, "task", "a task that is no string");
	auto no_task = Payload(kNode, kNow + 60000, "\"acme\"", ",\"ctx\":\"" + kCtx + "\",\"creds\":\"\",\"path\":\"\"",
	                       ",\"readOnly\":[]", "");
	ExpectRefused([&] { qod::VerifyHandle(Sign(no_task), kKey, kNode, kNow); }, "task", "a handle without a task");

	// ---- a stage task (the distributed SELECT engine, plan 3): task "stage" carries its directive, no other task one
	const std::string kRun = "0123456789abcdef0123456789abcdef";
	auto stage_task = [&](const std::string &stage) {
		return Payload(kNode, kNow + 60000, "\"acme\"", ",\"ctx\":\"" + kCtx + "\",\"creds\":\"\",\"path\":\"\"",
		               ",\"readOnly\":[]", ",\"task\":\"stage\"" + stage);
	};
	// The clock and the codec every directive below carries.
	const std::string kClock = "\"clock\":{\"calendar\":\"gregorian\",\"start\":1761200000000000,\"timeZone\":\"Europe/Paris\"},"
	                           "\"compression\":\"lz4\",";
	auto directed = qod::VerifyHandle(
	    Sign(stage_task(",\"stage\":{" + kClock + "\"run\":\"" + kRun +
	                    "\",\"sends\":[{\"exchange\":2,\"partitions\":8}],\"reads\":[{\"exchange\":0,"
	                    "\"partition\":3,\"senders\":[{\"node\":\"n-1\",\"rows\":120},{\"node\":\"n-2\","
	                    "\"rows\":0}]},{\"exchange\":1,\"partition\":0,\"senders\":[]}]}")),
	    kKey, kNode, kNow);
	Expect(directed.task == "stage" && directed.stage.run == kRun, "a stage task's run");
	Expect(directed.stage.clock.start == 1761200000000000 && directed.stage.clock.time_zone == "Europe/Paris" &&
	           directed.stage.clock.calendar == "gregorian",
	       "a stage task's clock");
	Expect(directed.stage.sends.size() == 1 && directed.stage.sends[0].exchange == 2 &&
	           directed.stage.sends[0].partitions == 8,
	       "a stage task's sends");
	Expect(directed.stage.receives.size() == 2 && directed.stage.receives[0].exchange == 0 &&
	           directed.stage.receives[0].partition == 3 &&
	           directed.stage.receives[0].senders == std::vector<qod::StageSender> {{"n-1", 120}, {"n-2", 0}} &&
	           directed.stage.receives[1].senders.empty(),
	       "a stage task's reads, each sender with its own count");
	ExpectRefused([&] { qod::VerifyHandle(Sign(stage_task("")), kKey, kNode, kNow); }, "bad stage directive",
	              "a stage task without a directive");
	ExpectRefused([&] { qod::VerifyHandle(Sign(stage_task(",\"stage\":null")), kKey, kNode, kNow); },
	              "bad stage directive", "a stage task with a null directive");
	auto facts_with_stage = Payload(kNode, kNow + 60000, "\"acme\"",
	                                ",\"ctx\":\"" + kCtx + "\",\"creds\":\"\",\"path\":\"\"", ",\"readOnly\":[]",
	                                ",\"task\":\"facts\",\"stage\":{" + kClock + "\"run\":\"" + kRun +
	                                    "\",\"sends\":[{\"exchange\":0,\"partitions\":1}],\"reads\":[]}");
	ExpectRefused([&] { qod::VerifyHandle(Sign(facts_with_stage), kKey, kNode, kNow); }, "bad stage directive",
	              "a directive on another task");
	auto bad_stage = [&](const std::string &stage, const std::string &what) {
		ExpectRefused([&] { qod::VerifyHandle(Sign(stage_task(",\"stage\":" + stage)), kKey, kNode, kNow); },
		              "bad stage directive", what);
	};
	auto with = [&](const std::string &run, const std::string &sends, const std::string &reads) {
		return "{" + kClock + "\"run\":\"" + run + "\",\"sends\":" + sends + ",\"reads\":" + reads + "}";
	};
	auto timed = [&](const std::string &clock) {
		return "{\"clock\":" + clock + ",\"compression\":\"lz4\",\"run\":\"" + kRun +
		       "\",\"sends\":[{\"exchange\":0,\"partitions\":1}],\"reads\":[]}";
	};
	Expect(qod::VerifyHandle(Sign(stage_task(",\"stage\":" +
	                                         timed("{\"calendar\":\"\",\"start\":0,\"timeZone\":\"\"}"))),
	                         kKey, kNode, kNow)
	               .stage.clock.time_zone.empty(),
	       "a clock without zone or calendar (no ICU on the planning node)");
	bad_stage(timed("{\"calendar\":\"gregorian\",\"start\":0,\"timeZone\":\"Europe/Paris'\"}"),
	          "a zone holding a quote");
	bad_stage(timed("{\"calendar\":\"gregorian\",\"start\":0,\"timeZone\":\"" + std::string(65, 'a') + "\"}"),
	          "a zone past 64 characters");
	bad_stage(timed("{\"calendar\":\"greg orian\",\"start\":0,\"timeZone\":\"UTC\"}"), "a calendar holding a space");
	ExpectRefused([&] { qod::VerifyHandle(Sign(stage_task(",\"stage\":" + timed("{\"calendar\":\"gregorian\",\"start\":\"0\",\"timeZone\":\"UTC\"}"))),
	                                    kKey, kNode, kNow); },
	              "\"start\" is not an integer", "a start that is no number");
	ExpectRefused([&] { qod::VerifyHandle(Sign(stage_task(",\"stage\":{\"run\":\"" + kRun +
	                                                   "\",\"sends\":[{\"exchange\":0,\"partitions\":1}],\"reads\":[]}")),
	                                    kKey, kNode, kNow); },
	              "\"clock\" is missing", "a directive without its clock");
	bad_stage(with(kRun.substr(1), "[{\"exchange\":0,\"partitions\":1}]", "[]"), "a short run");
	bad_stage(with("0123456789ABCDEF0123456789ABCDEF", "[{\"exchange\":0,\"partitions\":1}]", "[]"),
	          "an uppercase run");
	bad_stage(with(kRun, "[]", "[]"), "nothing to send or read");
	bad_stage(with(kRun, "[{\"exchange\":0,\"partitions\":0}]", "[]"), "no partition");
	bad_stage(with(kRun, "[{\"exchange\":0,\"partitions\":257}]", "[]"), "more partitions than tasks");
	bad_stage(with(kRun, "[{\"exchange\":-1,\"partitions\":1}]", "[]"), "a negative exchange");
	bad_stage(with(kRun, "[{\"exchange\":4096,\"partitions\":1}]", "[]"), "an exchange id past the bound");
	bad_stage(with(kRun, "[{\"exchange\":0,\"partitions\":1},{\"exchange\":0,\"partitions\":2}]", "[]"),
	          "one exchange fed twice");
	auto read_from = [](const std::string &partition, const std::string &senders) {
		return "[{\"exchange\":0,\"partition\":" + partition + ",\"senders\":" + senders + "}]";
	};
	bad_stage(with(kRun, "[]", read_from("256", "[{\"node\":\"n-1\",\"rows\":1}]")), "a partition past the bound");
	bad_stage(with(kRun, "[]", read_from("0", "[{\"node\":\"n-1\",\"rows\":-1}]")), "negative rows");
	bad_stage(with(kRun, "[]",
	               "[{\"exchange\":0,\"partition\":1,\"senders\":[]},"
	               "{\"exchange\":0,\"partition\":1,\"senders\":[]}]"),
	          "one partition read twice");
	bad_stage(with(kRun, "[]", read_from("0", "[{\"node\":\"n-1\",\"rows\":1},{\"node\":\"n-1\",\"rows\":1}]")),
	          "a sender named twice");
	bad_stage(with(kRun, "[]", read_from("0", "[{\"node\":\"n 1\",\"rows\":1}]")), "a sender that is no node id");
	bad_stage(with(kRun, "[]", read_from("0", "[{\"node\":\"\",\"rows\":1}]")), "a sender with no name");
	auto refused_reads = [&](const std::string &reads, const std::string &why, const std::string &what) {
		ExpectRefused(
		    [&] { qod::VerifyHandle(Sign(stage_task(",\"stage\":" + with(kRun, "[]", reads))), kKey, kNode, kNow); },
		    why, what);
	};
	refused_reads(read_from("0", "[{\"node\":\"n-1\"}]"), "\"rows\" is missing", "a sender without its count");
	refused_reads("[{\"exchange\":0,\"partition\":0,\"rows\":1}]", "\"senders\" is missing",
	              "a read counting its senders together (plan 3's form)");
	ExpectRefused([&] { qod::VerifyHandle(Sign(stage_task(",\"stage\":{" + kClock + "\"run\":\"" + kRun +
	                                                   "\",\"sends\":[]}")),
	                                    kKey, kNode, kNow); },
	              "\"reads\" is missing", "a directive without reads");
	ExpectRefused([&] { qod::VerifyHandle(Sign(stage_task(",\"stage\":[]")), kKey, kNode, kNow); }, "stage",
	              "a directive that is no object");

	// ---- node protocol 14: the directive names how its sends compress, lz4, zstd or none, and nothing else
	for (auto &named : std::vector<std::pair<std::string, qod::ExchangeCodec>> {
	         {"lz4", qod::ExchangeCodec::LZ4}, {"zstd", qod::ExchangeCodec::ZSTD}, {"none", qod::ExchangeCodec::NONE}}) {
		auto handle = qod::VerifyHandle(Sign(stage_task(",\"stage\":" +
		                                                qod_test::StageDirectiveJson(kRun, {{0, 1}}, {},
		                                                                             qod_test::DefaultStageClock(),
		                                                                             named.first))),
		                                kKey, kNode, kNow);
		Expect(handle.stage.codec == named.second && qod::ExchangeCodecOf(named.first) == named.second,
		       "a directive compressing with " + named.first);
	}
	for (std::string other : {"gzip", "LZ4", ""}) {
		auto directive = qod_test::StageDirectiveJson(kRun, {{0, 1}}, {}, qod_test::DefaultStageClock(), other);
		ExpectRefused([&] { qod::VerifyHandle(Sign(stage_task(",\"stage\":" + directive)), kKey, kNode, kNow); },
		              "bad stage directive: compression", "a directive naming another codec: '" + other + "'");
	}
	const std::string kCodecMember = "\"compression\":\"lz4\",";
	auto uncompressed = qod_test::StageDirectiveJson(kRun, {{0, 1}}, {});
	auto member = uncompressed.find(kCodecMember);
	Expect(member != std::string::npos, "the canonical directive carries its codec");
	uncompressed.erase(member, kCodecMember.size());
	ExpectRefused([&] { qod::VerifyHandle(Sign(stage_task(",\"stage\":" + uncompressed)), kKey, kNode, kNow); },
	              "bad stage directive: compression", "a directive without its codec");
	auto numbered = qod_test::StageDirectiveJson(kRun, {{0, 1}}, {});
	numbered.replace(numbered.find("\"lz4\""), 5, "4");
	ExpectRefused([&] { qod::VerifyHandle(Sign(stage_task(",\"stage\":" + numbered)), kKey, kNode, kNow); },
	              "bad stage directive: compression", "a codec that is no string");
	ExpectRefused([] { qod::ExchangeCodecOf("gzip"); }, "unknown exchange codec", "ExchangeCodecOf of another codec");
	qod::StageDirective zstd;
	zstd.codec = qod::ExchangeCodec::ZSTD;
	Expect(qod::StageDirective {} != zstd, "two directives differing in their codec differ");

	// ---- a send's receivers (plan 4): every partition owned once, or by several on a one-partition exchange
	auto target = [](const std::string &node, const std::string &address, const std::string &partitions) {
		return "{\"address\":\"" + address + "\",\"credential\":\"c.0\",\"node\":\"" + node +
		       "\",\"partitions\":" + partitions + "}";
	};
	auto sending_to = [&](int partitions, const std::string &to) {
		return with(kRun, "[{\"exchange\":2,\"partitions\":" + std::to_string(partitions) + ",\"to\":[" + to + "]}]",
		            "[]");
	};
	auto targeted = qod::VerifyHandle(
	    Sign(stage_task(",\"stage\":" + sending_to(3, target("n-1", "10.0.0.1:21901", "[0,2]") + "," +
	                                                      target("n-2", "[fd00::2]:21901", "[1]")))),
	    kKey, kNode, kNow);
	Expect(targeted.stage.sends[0].targets.size() == 2 && targeted.stage.sends[0].targets[0].node == "n-1" &&
	           targeted.stage.sends[0].targets[0].address == "10.0.0.1:21901" &&
	           targeted.stage.sends[0].targets[0].partitions == std::vector<int64_t>({0, 2}) &&
	           targeted.stage.sends[0].targets[0].credential == "c.0" &&
	           targeted.stage.sends[0].targets[1].address == "[fd00::2]:21901",
	       "a send's receivers");
	auto broadcast = qod::VerifyHandle(
	    Sign(stage_task(",\"stage\":" + sending_to(1, target("n-1", "a.svc:1", "[0]") + "," +
	                                                      target("n-2", "b.svc:65535", "[0]")))),
	    kKey, kNode, kNow);
	Expect(broadcast.stage.sends[0].targets.size() == 2, "a one-partition exchange goes to several nodes");
	bad_stage(sending_to(2, ""), "an empty receiver list");
	bad_stage(sending_to(2, target("n-1", "h:1", "[0]")), "a partition no node owns");
	bad_stage(sending_to(2, target("n-1", "h:1", "[0,1]") + "," + target("n-2", "h:2", "[1]")),
	          "a partition two nodes own");
	bad_stage(sending_to(1, target("n-1", "h:1", "[0]") + "," + target("n-1", "h:2", "[0]")), "a node named twice");
	bad_stage(sending_to(2, target("n-1", "h:1", "[0,2]")), "a partition past the exchange's");
	bad_stage(sending_to(1, target("n 1", "h:1", "[0]")), "a node id holding a space");
	bad_stage(sending_to(1, target("n-1", "h", "[0]")), "an address without its port");
	bad_stage(sending_to(1, target("n-1", "h:0", "[0]")), "port 0");
	bad_stage(sending_to(1, target("n-1", "h:65536", "[0]")), "a port past 65535");
	bad_stage(sending_to(1, target("n-1", "h/x:1", "[0]")), "a host holding a slash");
	bad_stage(sending_to(1, target("n-1", "[fd00::2:1", "[0]")), "an unclosed IPv6 address");
	bad_stage(sending_to(1, "{\"address\":\"h:1\",\"credential\":\"\",\"node\":\"n-1\",\"partitions\":[0]}"),
	          "an empty credential");

	// ---- the directive's bounds, at each bound and one past it: 256 sends, 256 reads and a `to` of 256 nodes
	// (kMaxStageDirectiveEntries), exchange 4095 (kMaxStageExchangeId), 256 partitions and partition 255
	// (kMaxStagePartitions)
	auto listed = [](int count, const std::function<std::string(int)> &item) {
		std::string out = "[";
		for (int i = 0; i < count; i++) {
			out += (i ? "," : "") + item(i);
		}
		return out + "]";
	};
	auto sends_of = [&](int count) {
		return listed(count, [](int i) { return "{\"exchange\":" + std::to_string(i) + ",\"partitions\":1}"; });
	};
	auto reads_of = [&](int count) {
		return listed(count,
		              [](int i) { return "{\"exchange\":" + std::to_string(i) + ",\"partition\":0,\"senders\":[]}"; });
	};
	auto senders_of = [&](int count) {
		auto senders = listed(count, [](int i) {
			return "{\"node\":\"n-" + std::to_string(i) + "\",\"rows\":" + std::to_string(i) + "}";
		});
		return "[{\"exchange\":0,\"partition\":0,\"senders\":" + senders + "}]";
	};
	auto nodes_of = [&](int count, bool one_each) {
		auto list = listed(count, [&](int i) {
			return target("n-" + std::to_string(i), "h:1", "[" + std::to_string(one_each ? i : 0) + "]");
		});
		return list.substr(1, list.size() - 2);
	};
	auto read_stage = [&](const std::string &stage) {
		return qod::VerifyHandle(Sign(stage_task(",\"stage\":" + stage)), kKey, kNode, kNow).stage;
	};
	Expect(read_stage(with(kRun, sends_of(256), "[]")).sends.size() == 256, "256 sends");
	bad_stage(with(kRun, sends_of(257), "[]"), "257 sends");
	Expect(read_stage(with(kRun, "[]", reads_of(256))).receives.size() == 256, "256 reads");
	bad_stage(with(kRun, "[]", reads_of(257)), "257 reads");
	auto many = read_stage(with(kRun, "[]", senders_of(256)));
	Expect(many.receives.size() == 1 && many.receives[0].senders.size() == 256 &&
	           many.receives[0].senders[255].node == "n-255" && many.receives[0].senders[255].rows == 255,
	       "a read from 256 senders");
	bad_stage(with(kRun, "[]", senders_of(257)), "a read from 257 senders");
	Expect(read_stage(sending_to(1, nodes_of(256, false))).sends[0].targets.size() == 256,
	       "a one-partition exchange to 256 nodes");
	bad_stage(sending_to(1, nodes_of(257, false)), "a one-partition exchange to 257 nodes");
	Expect(read_stage(sending_to(256, nodes_of(256, true))).sends[0].targets.size() == 256,
	       "256 partitions to 256 nodes, one each");
	auto edge = read_stage(with(kRun, "[{\"exchange\":4095,\"partitions\":256}]",
	                            "[{\"exchange\":4095,\"partition\":255,\"senders\":[]}]"));
	Expect(edge.sends.size() == 1 && edge.sends[0].exchange == 4095 && edge.sends[0].partitions == 256 &&
	           edge.receives.size() == 1 && edge.receives[0].partition == 255,
	       "exchange 4095, 256 partitions and partition 255");

	// ---- the session context digest
	Expect(qod::VerifyHandle(Sign(PayloadWithCtx("\"" + kCtx + "\"")), kKey, kNode, kNow).ctx == kCtx,
	       "the handle's ctx");
	ExpectRefused([&] { qod::VerifyHandle(Sign(PayloadWithCtx("\"" + kCtx.substr(1) + "\"")), kKey, kNode, kNow); },
	              "bad ctx", "a short ctx");
	ExpectRefused(
	    [&] { qod::VerifyHandle(Sign(PayloadWithCtx("\"" + std::string(64, 'C') + "\"")), kKey, kNode, kNow); },
	    "bad ctx", "an uppercase ctx");
	ExpectRefused([&] { qod::VerifyHandle(Sign(PayloadWithCtx("42")), kKey, kNode, kNow); }, "malformed handle",
	              "a ctx that is no string");

	// ---- the user's S3 credential digest
	Expect(qod::VerifyHandle(Sign(PayloadWithCreds("\"\"")), kKey, kNode, kNow).creds.empty(),
	       "an empty creds: no credential");
	Expect(qod::VerifyHandle(Sign(PayloadWithCreds("\"" + std::string(64, 'd') + "\"")), kKey, kNode, kNow).creds ==
	           std::string(64, 'd'),
	       "the handle's creds");
	ExpectRefused(
	    [&] { qod::VerifyHandle(Sign(PayloadWithCreds("\"" + std::string(63, 'd') + "\"")), kKey, kNode, kNow); },
	    "bad creds", "a short creds");
	ExpectRefused(
	    [&] { qod::VerifyHandle(Sign(PayloadWithCreds("\"" + std::string(64, 'D') + "\"")), kKey, kNode, kNow); },
	    "bad creds", "an uppercase creds");
	ExpectRefused([&] { qod::VerifyHandle(Sign(PayloadWithCreds("7")), kKey, kNode, kNow); }, "malformed handle",
	              "a creds that is no string");

	// ---- nonce ledger
	qod::NonceLedger ledger;
	Expect(ledger.Consume(kNonce, kNow + 1000, kNow), "nonce first use");
	Expect(!ledger.Consume(kNonce, kNow + 1000, kNow + 500), "nonce replay refused");
	Expect(ledger.Consume(kNonce, kNow + 30000, kNow + 20000), "nonce reusable once its handle expired");

	qod::NonceLedger peeked;
	Expect(!peeked.Used(kNonce, kNow), "an unused nonce");
	Expect(!peeked.Used(kNonce, kNow), "Used records nothing");
	Expect(peeked.Consume(kNonce, kNow + 1000, kNow), "consumed after a peek");
	Expect(peeked.Used(kNonce, kNow + 500), "a consumed nonce is used until its handle expires");
	Expect(!peeked.Used(kNonce, kNow + 1000), "and no longer once it expired");

	// ---- principal equality: every field counts
	qod::Principal alice {"u-1", "alice", "acme", false, false};
	auto promoted = alice;
	promoted.superuser = true;
	Expect(alice == qod::Principal({"u-1", "alice", "acme", false, false}), "same principal");
	Expect(alice != promoted, "another flag is another principal");

	// Run without the golden files, the cross-language checks would be skipped and the run still pass. The version
	// 12 golden is the one the 0.17.2 release shipped, frozen: it is never re-signed, so it shows that this node reads
	// what that release's manager mints.
	if (argc < 3) {
		std::cerr << "FAIL: no golden files: run handle_test with the paths of tests/golden/handle-v13.txt and "
		             "tests/golden/handle-v12.txt"
		          << std::endl;
		failures++;
	} else {
		VerifyGolden(argv[1], 13);
		VerifyGolden(argv[2], 12);
	}

	// ---- node protocol 3: every handle carries the session's authorization context digest
	auto without_ctx = std::string("{\"v\":13,\"node\":\"") + kNode +
					   "\",\"replica\":\"http://10.0.0.1:20900\",\"principal\":{\"id\":\"u-1\",\"name\":\"alice\","
					   "\"tenant\":\"acme\",\"superuser\":false,\"system\":false},\"pool\":\"acme/acme_db/bi\","
					   "\"policyVersion\":42,\"creds\":\"\",\"path\":\"\",\"task\":\"\",\"readOnly\":[],\"policyBundle\":\"\","
					   "\"rowPolicies\":[],\"columnPolicies\":[],\"nonce\":\"" +
					   kNonce + "\",\"exp\":" + std::to_string(kNow + 60000) + "}";
	ExpectRefused([&] { qod::VerifyHandle(Sign(without_ctx), kKey, kNode, kNow); }, "ctx", "a handle without ctx");
	auto null_ctx = without_ctx;
	null_ctx.insert(null_ctx.find(",\"nonce\""), ",\"ctx\":null");
	ExpectRefused([&] { qod::VerifyHandle(Sign(null_ctx), kKey, kNode, kNow); }, "ctx", "a null ctx");
	auto short_ctx = without_ctx;
	short_ctx.insert(short_ctx.find(",\"nonce\""), ",\"ctx\":\"abc\"");
	ExpectRefused([&] { qod::VerifyHandle(Sign(short_ctx), kKey, kNode, kNow); }, "ctx",
	              "a ctx that is not 64 lowercase hex digits");
	auto upper_ctx = without_ctx;
	upper_ctx.insert(upper_ctx.find(",\"nonce\""), ",\"ctx\":\"" + std::string(64, 'A') + "\"");
	ExpectRefused([&] { qod::VerifyHandle(Sign(upper_ctx), kKey, kNode, kNow); }, "ctx", "an uppercase ctx");
	auto good_ctx = without_ctx;
	good_ctx.insert(good_ctx.find(",\"nonce\""), ",\"ctx\":\"" + std::string(64, 'c') + "\"");
	Expect(qod::VerifyHandle(Sign(good_ctx), kKey, kNode, kNow).ctx == std::string(64, 'c'), "a valid ctx is read");
	// ---- node protocol 3: and the digest of the principal's S3 credentials (decision 23)
	ExpectRefused(
	    [&] {
		    qod::VerifyHandle(Sign(Payload(kNode, kNow + 60000, "\"acme\"", ",\"ctx\":\"" + kCtx + "\",\"path\":\"\"")),
		                      kKey, kNode, kNow);
	    },
	    "creds", "a handle without creds");
	ExpectRefused([&] { qod::VerifyHandle(Sign(PayloadWithCreds("null")), kKey, kNode, kNow); }, "creds",
	              "a null creds");
	Expect(qod::VerifyHandle(Sign(Payload()), kKey, kNode, kNow).creds.empty(), "an empty creds is no credential");
	// ---- node protocol 3: and the session default path the manager expects (CONTRACT Addendum 4 item 22)
	ExpectRefused([&] { qod::VerifyHandle(Sign(PayloadWithPath("")), kKey, kNode, kNow); }, "path",
	              "a handle without path");
	ExpectRefused([&] { qod::VerifyHandle(Sign(PayloadWithPath(",\"path\":null")), kKey, kNode, kNow); }, "path",
	              "a null path");
	ExpectRefused([&] { qod::VerifyHandle(Sign(PayloadWithPath(",\"path\":7")), kKey, kNode, kNow); }, "path",
	              "a path that is no string");
	Expect(qod::VerifyHandle(Sign(PayloadWithPath(",\"path\":\"acme_db.main\"")), kKey, kNode, kNow).path ==
	           "acme_db.main",
	       "the handle's path");
	Expect(qod::VerifyHandle(Sign(Payload()), kKey, kNode, kNow).path.empty(), "an empty path: no USE prelude");

	// ---- node protocol 5: and the pool's read-only catalogs (decision 24)
	Expect(qod::VerifyHandle(Sign(Payload()), kKey, kNode, kNow).read_only.empty(), "an empty readOnly: none");
	Expect(qod::VerifyHandle(Sign(PayloadWithReadOnly(",\"readOnly\":[\"crm\",\"erp_pg\",\"x9\"]")), kKey, kNode, kNow)
	               .read_only == std::vector<std::string> {"crm", "erp_pg", "x9"},
	       "the handle's readOnly");
	auto longest = std::string(128, 'a');
	Expect(qod::VerifyHandle(Sign(PayloadWithReadOnly(",\"readOnly\":[\"" + longest + "\"]")), kKey, kNode, kNow)
	               .read_only == std::vector<std::string> {longest},
	       "a 128-character alias");
	ExpectRefused([&] { qod::VerifyHandle(Sign(PayloadWithReadOnly("")), kKey, kNode, kNow); }, "readOnly",
	              "a handle without readOnly");
	ExpectRefused([&] { qod::VerifyHandle(Sign(PayloadWithReadOnly(",\"readOnly\":null")), kKey, kNode, kNow); },
	              "readOnly", "a null readOnly");
	ExpectRefused([&] { qod::VerifyHandle(Sign(PayloadWithReadOnly(",\"readOnly\":\"crm\"")), kKey, kNode, kNow); },
	              "readOnly", "a readOnly that is no array");
	ExpectRefused([&] { qod::VerifyHandle(Sign(PayloadWithReadOnly(",\"readOnly\":[7]")), kKey, kNode, kNow); },
	              "readOnly", "a readOnly entry that is no string");
	for (auto bad :
	     {"[\"CRM\"]", "[\"\"]", "[\"crm-x\"]", "[\"cr\\u0131m\"]", "[\"erp\",\"crm\"]", "[\"crm\",\"crm\"]"}) {
		ExpectRefused(
		    [&] {
			    qod::VerifyHandle(Sign(PayloadWithReadOnly(std::string(",\"readOnly\":") + bad)), kKey, kNode, kNow);
		    },
		    "bad readOnly", std::string("readOnly ") + bad);
	}
	ExpectRefused(
	    [&] {
		    qod::VerifyHandle(Sign(PayloadWithReadOnly(",\"readOnly\":[\"" + std::string(129, 'a') + "\"]")), kKey,
		                      kNode, kNow);
	    },
	    "bad readOnly", "an alias longer than 128 characters");

	if (failures == 0) {
		std::cout << "handle_test: all passed" << std::endl;
	}
	return failures == 0 ? 0 : 1;
}
