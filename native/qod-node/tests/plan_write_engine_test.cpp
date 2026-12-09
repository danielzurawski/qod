// Engine tests for qod_plan_write (plan_write.hpp): the manager's facts call answers a statement's facts, a stage
// graph is written over their ids, the system principal's writer call answers every task's statement, and the
// tasks, run as the caller under their directives, answer what the statement answers. Also who may call it, and
// its refusals: plan_drift (another hash, statement, clock or mask, or a DuckLake table whose columns at the pin are
// not the re-planned table's), a bad spec or graph, a caller's time travel.
// DuckLake cases (a snapshot pin) need the ducklake extension: skipped when it does not load, a failure under
// QOD_NODE_REQUIRE_DUCKLAKE=1. Built with -DQOD_NODE_TESTS=ON.

#include "stage_runs.hpp"

#include "column_policies.hpp"
#include "json.hpp"
#include "plan_facts.hpp"
#include "plan_write.hpp"

#include <algorithm>
#include <chrono>
#include <cstdlib>
#include <filesystem>
#include <functional>
#include <iostream>
#include <map>
#include <string>
#include <vector>

using namespace stage_test;

namespace {

struct Facts {
	std::string text;
	qod::JsonValue json;
	//! Operator ids by type, in id order.
	std::map<std::string, std::vector<int64_t>> of;
};

Facts Read(const std::string &text) {
	Facts facts;
	facts.text = text;
	facts.json = qod::ParseJson(text);
	if (!facts.json.Get("refusal", qod::JsonValue::Kind::STRING).string.empty()) {
		return facts;
	}
	for (auto &op : facts.json.Get("operators", qod::JsonValue::Kind::ARRAY).array) {
		facts.of[op.Get("type", qod::JsonValue::Kind::STRING).string].push_back(
		    op.Get("id", qod::JsonValue::Kind::INTEGER).integer);
	}
	return facts;
}

//! The facts call: `sql` run under a facts handle answers its facts.
Facts FactsCall(duckdb::Connection &user, const std::string &sql, const std::string &what) {
	Install(user, HandleFor("u-1", false, false, "facts"), what + ": facts handle");
	auto answer = ExpectOk(user, sql, what + ": the facts call");
	if (answer.rows.size() != 1) {
		return Facts();
	}
	return Read(answer.rows[0][0]);
}

//! A chain of operators split at its aggregate (partial over two tasks cut on `column`, gathered, final).
std::string SplitGraph(const Facts &facts, const std::string &column, const std::string &bound) {
	auto get = facts.of.at("get")[0];
	auto aggregate = facts.of.at("aggregate")[0];
	auto root = facts.json.Get("root", qod::JsonValue::Kind::INTEGER).integer;
	std::string below;
	std::string above = "{\"mode\":\"final\",\"op\":" + std::to_string(aggregate) + "}";
	for (int64_t id = 0; id < aggregate; id++) {
		below += "{\"mode\":\"whole\",\"op\":" + std::to_string(id) + "},";
	}
	for (int64_t id = aggregate + 1; id <= root; id++) {
		above += ",{\"mode\":\"whole\",\"op\":" + std::to_string(id) + "}";
	}
	auto cut = "{\"column\":\"" + column + "\",\"ranges\":[{\"hi\":\"" + bound +
	           "\",\"lo\":null,\"nulls\":true},{\"hi\":null,\"lo\":\"" + bound + "\",\"nulls\":false}],\"type\":\"BIGINT\"}";
	return "{\"exchanges\":[{\"cut\":null,\"from\":0,\"id\":0,\"keys\":[],\"kind\":\"gather\",\"partitions\":1,"
	       "\"readers\":[1]}],"
	       "\"final\":1,\"stages\":[{\"id\":0,\"inputs\":[],\"ops\":[" +
	       below + "{\"mode\":\"partial\",\"op\":" + std::to_string(aggregate) +
	       "}],\"outputs\":[0],\"reads\":[{\"cut\":" + cut + ",\"keep\":[],\"op\":" + std::to_string(get) +
	       "}],\"root\":" + std::to_string(aggregate) +
	       ",\"tasks\":2},{\"id\":1,\"inputs\":[{\"exchange\":0,\"op\":" + std::to_string(aggregate) +
	       ",\"slot\":0}],\"ops\":[" + above + "],\"outputs\":[],\"reads\":[],\"root\":" + std::to_string(root) +
	       ",\"tasks\":1}],\"shared\":[],\"v\":3}";
}

//! The operator ids under `from` (itself included), in id order, each consumer in `swapped` walked as its
//! compensation.
std::vector<int64_t> Walk(const qod::JsonValue &facts, int64_t from,
                          const std::map<int64_t, int64_t> &swapped = {}) {
	auto &operators = facts.Get("operators", qod::JsonValue::Kind::ARRAY).array;
	std::vector<int64_t> out;
	std::function<void(int64_t)> walk = [&](int64_t id) {
		auto found = swapped.find(id);
		if (found != swapped.end()) {
			walk(found->second);
			return;
		}
		out.push_back(id);
		for (auto &child : operators[static_cast<size_t>(id)].Get("children", qod::JsonValue::Kind::ARRAY).array) {
			walk(child.integer);
		}
	};
	walk(from);
	std::sort(out.begin(), out.end());
	return out;
}

//! The facts' first share taken: its cover whole in a stage of one task, gathered into a final stage that runs the
//! statement with each consumer replaced by its compensation, each reading the gather at its cte_ref.
std::string SharedGraph(const Facts &facts) {
	auto &json = facts.json;
	auto &operators = json.Get("operators", qod::JsonValue::Kind::ARRAY).array;
	auto type_of = [&](int64_t id) {
		return operators[static_cast<size_t>(id)].Get("type", qod::JsonValue::Kind::STRING).string;
	};
	auto &share = json.Get("shares", qod::JsonValue::Kind::ARRAY).array.at(0);
	auto cover = share.Get("cover", qod::JsonValue::Kind::INTEGER).integer;
	std::map<int64_t, int64_t> swapped;
	std::string inputs;
	for (auto &consumer : share.Get("consumers", qod::JsonValue::Kind::ARRAY).array) {
		auto replacement = consumer.Get("replacement", qod::JsonValue::Kind::INTEGER).integer;
		swapped[consumer.Get("op", qod::JsonValue::Kind::INTEGER).integer] = replacement;
		auto ref = replacement;
		while (type_of(ref) != "cte_ref") {
			ref = operators[static_cast<size_t>(ref)].Get("children", qod::JsonValue::Kind::ARRAY).array.at(0).integer;
		}
		inputs += std::string(inputs.empty() ? "" : ",") + "{\"exchange\":0,\"op\":" + std::to_string(ref) +
		          ",\"slot\":0}";
	}
	auto stage = [&](int64_t id, int64_t root, const std::vector<int64_t> &ops, const std::string &stage_inputs,
	                 const std::string &outputs) {
		std::string list;
		std::string reads;
		for (auto op : ops) {
			list += std::string(list.empty() ? "" : ",") + "{\"mode\":\"whole\",\"op\":" + std::to_string(op) + "}";
			if (type_of(op) == "get") {
				reads += std::string(reads.empty() ? "" : ",") + "{\"cut\":null,\"keep\":[],\"op\":" +
				         std::to_string(op) + "}";
			}
		}
		return "{\"id\":" + std::to_string(id) + ",\"inputs\":[" + stage_inputs + "],\"ops\":[" + list +
		       "],\"outputs\":" + outputs + ",\"reads\":[" + reads + "],\"root\":" + std::to_string(root) +
		       ",\"tasks\":1}";
	};
	auto root = json.Get("root", qod::JsonValue::Kind::INTEGER).integer;
	auto id = share.Get("id", qod::JsonValue::Kind::INTEGER).integer;
	return "{\"exchanges\":[{\"cut\":null,\"from\":0,\"id\":0,\"keys\":[],\"kind\":\"gather\",\"partitions\":1,"
	       "\"readers\":[1]}],\"final\":1,\"shared\":[" +
	       std::to_string(id) + "],\"stages\":[" + stage(0, cover, Walk(json, cover), "", "[0]") + "," +
	       stage(1, root, Walk(json, root, swapped), inputs, "[]") + "],\"v\":3}";
}

//! A statement whose facts offer one share of two consumers, one the child of a lone count of distinct values (the
//! count's own aggregate a consumer of no share), the other under the root's other input, with the count split over
//! the first consumer's compensation (Search.aggregate's countDistinct). Stage 0 runs the cover whole in one task,
//! feeding one exchange per reference; the other part runs whole in one task over its reference gathered. `feed`
//! says how the count's compensation reads the cover and where the count's partial half runs:
//! - "gather": the compensation over its reference gathered (1 task), then a hash of its rows on the count's value
//!   at the count's own input, the partial counts gathered into the final stage;
//! - "hash": the same over its reference hashed on the cover's column the count reads (`partitions` tasks);
//! - "reuse": the partial count in the compensation's own stage over its reference hashed on that column, the
//!   cover's placement reused with no exchange at the count's input, which the writer refuses.
//! Empty when no count of distinct values reads a consumer of the facts' first share.
std::string CountOverCompensationGraph(const Facts &facts, const std::string &feed, int64_t partitions) {
	auto &json = facts.json;
	auto &operators = json.Get("operators", qod::JsonValue::Kind::ARRAY).array;
	auto op_of = [&](int64_t id) -> const qod::JsonValue & { return operators.at(static_cast<size_t>(id)); };
	auto children_of = [&](int64_t id) -> const std::vector<qod::JsonValue> & {
		return op_of(id).Get("children", qod::JsonValue::Kind::ARRAY).array;
	};
	auto output_of = [&](int64_t id) {
		std::vector<int64_t> out;
		for (auto &col : op_of(id).Get("output", qod::JsonValue::Kind::ARRAY).array) {
			out.push_back(col.integer);
		}
		return out;
	};
	auto type_of_column = [&](int64_t col) {
		for (auto &column : json.Get("columns", qod::JsonValue::Kind::ARRAY).array) {
			if (column.Get("id", qod::JsonValue::Kind::INTEGER).integer == col) {
				return column.Get("type", qod::JsonValue::Kind::STRING).string;
			}
		}
		return std::string();
	};
	auto ref_under = [&](int64_t id) {
		while (op_of(id).Get("type", qod::JsonValue::Kind::STRING).string != "cte_ref") {
			id = children_of(id).at(0).integer;
		}
		return id;
	};
	auto &share = json.Get("shares", qod::JsonValue::Kind::ARRAY).array.at(0);
	auto cover = share.Get("cover", qod::JsonValue::Kind::INTEGER).integer;
	auto &consumers = share.Get("consumers", qod::JsonValue::Kind::ARRAY).array;
	// The count: the aggregate whose one call is a count of distinct values and whose child is a consumer.
	int64_t count = -1;
	size_t counted = 0;
	for (auto &op : operators) {
		if (op.Get("type", qod::JsonValue::Kind::STRING).string != "aggregate") {
			continue;
		}
		auto &calls = op.Get("aggregates", qod::JsonValue::Kind::ARRAY).array;
		if (calls.size() != 1 || !calls[0].Get("distinct", qod::JsonValue::Kind::BOOLEAN).boolean) {
			continue;
		}
		auto child = op.Get("children", qod::JsonValue::Kind::ARRAY).array.at(0).integer;
		for (size_t i = 0; i < consumers.size(); i++) {
			if (consumers[i].Get("op", qod::JsonValue::Kind::INTEGER).integer == child) {
				count = op.Get("id", qod::JsonValue::Kind::INTEGER).integer;
				counted = i;
			}
		}
	}
	if (count < 0) {
		return std::string();
	}
	auto &counted_consumer = consumers.at(counted);
	auto &other_consumer = consumers.at(1 - counted);
	auto counted_replacement = counted_consumer.Get("replacement", qod::JsonValue::Kind::INTEGER).integer;
	auto other_replacement = other_consumer.Get("replacement", qod::JsonValue::Kind::INTEGER).integer;
	std::map<int64_t, int64_t> swapped {
	    {counted_consumer.Get("op", qod::JsonValue::Kind::INTEGER).integer, counted_replacement},
	    {other_consumer.Get("op", qod::JsonValue::Kind::INTEGER).integer, other_replacement}};
	auto counted_ref = ref_under(counted_replacement);
	auto other_ref = ref_under(other_replacement);
	// The count's value, as the facts name it (the consumer's own column), and the cover's column it copies.
	auto value = op_of(count)
	                 .Get("aggregates", qod::JsonValue::Kind::ARRAY)
	                 .array.at(0)
	                 .Get("args", qod::JsonValue::Kind::ARRAY)
	                 .array.at(0)
	                 .Get("col", qod::JsonValue::Kind::INTEGER)
	                 .integer;
	auto copied = counted_consumer.Get("from", qod::JsonValue::Kind::ARRAY).array.at(0).integer;
	auto ref_output = output_of(counted_ref);
	auto position = std::find(ref_output.begin(), ref_output.end(), copied) - ref_output.begin();
	if (position == static_cast<std::ptrdiff_t>(ref_output.size())) {
		return std::string();
	}
	auto cover_column = output_of(cover).at(static_cast<size_t>(position));
	// The root's input holding the other consumer.
	auto root = json.Get("root", qod::JsonValue::Kind::INTEGER).integer;
	int64_t other_slot = 0;
	auto &root_children = children_of(root);
	for (size_t slot = 0; slot < root_children.size(); slot++) {
		auto under = Walk(json, root_children[slot].integer, swapped);
		if (std::find(under.begin(), under.end(), other_replacement) != under.end()) {
			other_slot = static_cast<int64_t>(slot);
		}
	}
	auto other_part = root_children.at(static_cast<size_t>(other_slot)).integer;

	auto key = [&](int64_t col) {
		return "{\"col\":" + std::to_string(col) + ",\"type\":\"" + type_of_column(col) + "\"}";
	};
	auto exchange = [](int64_t id, int64_t from, const std::string &kind, const std::string &keys, int64_t parts,
	                   int64_t reader) {
		return "{\"cut\":null,\"from\":" + std::to_string(from) + ",\"id\":" + std::to_string(id) +
		       ",\"keys\":[" + keys + "],\"kind\":\"" + kind + "\",\"partitions\":" + std::to_string(parts) +
		       ",\"readers\":[" + std::to_string(reader) + "]}";
	};
	auto input = [](int64_t exchange_id, int64_t op, int64_t slot) {
		return "{\"exchange\":" + std::to_string(exchange_id) + ",\"op\":" + std::to_string(op) +
		       ",\"slot\":" + std::to_string(slot) + "}";
	};
	// ops: each operator and its mode, in id order.
	auto stage = [&](int64_t id, int64_t stage_root, const std::map<int64_t, std::string> &ops,
	                 const std::string &inputs, const std::string &outputs, int64_t tasks) {
		std::string list;
		std::string reads;
		for (auto &op : ops) {
			list += std::string(list.empty() ? "" : ",") + "{\"mode\":\"" + op.second +
			        "\",\"op\":" + std::to_string(op.first) + "}";
			if (op_of(op.first).Get("type", qod::JsonValue::Kind::STRING).string == "get") {
				reads += std::string(reads.empty() ? "" : ",") + "{\"cut\":null,\"keep\":[],\"op\":" +
				         std::to_string(op.first) + "}";
			}
		}
		return "{\"id\":" + std::to_string(id) + ",\"inputs\":[" + inputs + "],\"ops\":[" + list +
		       "],\"outputs\":[" + outputs + "],\"reads\":[" + reads + "],\"root\":" + std::to_string(stage_root) +
		       ",\"tasks\":" + std::to_string(tasks) + "}";
	};
	auto whole = [](const std::vector<int64_t> &ids) {
		std::map<int64_t, std::string> ops;
		for (auto id : ids) {
			ops[id] = "whole";
		}
		return ops;
	};
	// The final stage: the count's final half and what lies above it and the other part.
	auto above = whole(Walk(json, root, swapped));
	for (auto id : Walk(json, count, swapped)) {
		above.erase(id);
	}
	for (auto id : Walk(json, other_part, swapped)) {
		above.erase(id);
	}
	above[count] = "final";
	auto compensation = whole(Walk(json, counted_replacement));
	auto hashed_feed = feed != "gather";
	auto feed_exchange = exchange(0, 0, hashed_feed ? "hash" : "gather", hashed_feed ? key(cover_column) : "",
	                              hashed_feed ? partitions : 1, 2);
	auto cover_stage = stage(0, cover, whole(Walk(json, cover)), "", "0,1", 1);
	auto other_stage =
	    stage(1, other_part, whole(Walk(json, other_part, swapped)), input(1, other_ref, 0), "2", 1);
	std::string exchanges;
	std::string stages;
	int64_t final_stage;
	if (feed == "reuse") {
		auto with_partial = compensation;
		with_partial[count] = "partial";
		exchanges = feed_exchange + "," + exchange(1, 0, "gather", "", 1, 1) + "," +
		            exchange(2, 1, "gather", "", 1, 3) + "," + exchange(3, 2, "gather", "", 1, 3);
		stages = cover_stage + "," + other_stage + "," +
		         stage(2, count, with_partial, input(0, counted_ref, 0), "3", partitions) + "," +
		         stage(3, root, above, input(3, count, 0) + "," + input(2, root, other_slot), "", 1);
		final_stage = 3;
	} else {
		exchanges = feed_exchange + "," + exchange(1, 0, "gather", "", 1, 1) + "," +
		            exchange(2, 1, "gather", "", 1, 4) + "," + exchange(3, 2, "hash", key(value), partitions, 3) +
		            "," + exchange(4, 3, "gather", "", 1, 4);
		stages = cover_stage + "," + other_stage + "," +
		         stage(2, counted_replacement, compensation, input(0, counted_ref, 0), "3",
		               hashed_feed ? partitions : 1) +
		         "," + stage(3, count, {{count, "partial"}}, input(3, count, 0), "4", partitions) + "," +
		         stage(4, root, above, input(4, count, 0) + "," + input(2, root, other_slot), "", 1);
		final_stage = 4;
	}
	return "{\"exchanges\":[" + exchanges + "],\"final\":" + std::to_string(final_stage) + ",\"shared\":[" +
	       std::to_string(share.Get("id", qod::JsonValue::Kind::INTEGER).integer) + "],\"stages\":[" + stages +
	       "],\"v\":3}";
}

std::string ClockJson(const qod::JsonValue &facts, int64_t shift = 0) {
	auto &clock = facts.Get("clock", qod::JsonValue::Kind::OBJECT);
	return "{\"calendar\":\"" + clock.Get("calendar", qod::JsonValue::Kind::STRING).string +
	       "\",\"start\":" + std::to_string(clock.Get("start", qod::JsonValue::Kind::INTEGER).integer + shift) +
	       ",\"timeZone\":\"" + clock.Get("timeZone", qod::JsonValue::Kind::STRING).string + "\"}";
}

std::string JsonText(const std::string &text) {
	return qod::CanonicalJson(qod::JsonString(text));
}

struct Spec {
	std::string sql;
	std::string hash;
	std::string graph;
	std::string clock;
	std::string snapshot = "null";
	std::string policies = "[]";
	std::string run = NextRun();

	std::string Json() const {
		return "{\"clock\":" + clock + ",\"columnPolicies\":" + policies + ",\"graph\":" + graph +
		       ",\"hash\":" + JsonText(hash) + ",\"run\":\"" + run + "\",\"snapshot\":" + snapshot +
		       ",\"sql\":" + JsonText(sql) + ",\"v\":1}";
	}
};

Spec SpecFor(const std::string &sql, const Facts &facts, const std::string &graph) {
	Spec spec;
	spec.sql = sql;
	spec.hash = facts.json.Get("hash", qod::JsonValue::Kind::STRING).string;
	spec.graph = graph;
	spec.clock = ClockJson(facts.json);
	return spec;
}

std::string WriteCall(const Spec &spec) {
	return "SELECT stage, task, sql FROM system.main.qod_plan_write(" + Quoted(spec.Json()) + ")";
}

//! The writer's answer as tasks, then the tasks run as u-1; the final stage's rows.
Answer Compose(duckdb::Connection &system, duckdb::Connection &user, const Spec &spec, const std::string &what) {
	Install(system, HandleFor("system", false, true), what + ": the writer's handle");
	auto written = ExpectOk(system, WriteCall(spec), what + ": the writer call");
	std::vector<qod::StageTask> tasks;
	for (auto &row : written.rows) {
		tasks.push_back({std::stoll(row[0]), std::stoll(row[1]), row[2]});
	}
	auto graph = qod::ReadStageGraph(qod::ParseJson(spec.graph));
	auto parsed = qod::ParseJson(spec.clock);
	qod::StageClock stage_clock;
	stage_clock.start = parsed.Get("start", qod::JsonValue::Kind::INTEGER).integer;
	stage_clock.time_zone = parsed.Get("timeZone", qod::JsonValue::Kind::STRING).string;
	stage_clock.calendar = parsed.Get("calendar", qod::JsonValue::Kind::STRING).string;
	return RunStages(user, graph, tasks, spec.run, stage_clock, what);
}

void Drifts(duckdb::Connection &system, const Spec &spec, const std::string &needle, const std::string &what) {
	Install(system, HandleFor("system", false, true), what + ": the writer's handle");
	ExpectRefused(system, WriteCall(spec), needle, what);
}

} // namespace

int main() {
	Node node;
	duckdb::Connection setup(node.db);
	ExpectOk(setup,
	         "CREATE TABLE t AS SELECT i::BIGINT AS k, 'g' || (i % 5)::VARCHAR AS g, (i * 1.25)::DECIMAL(15,2) AS v, "
	         "TIMESTAMP '2024-01-01 00:00:00' + to_hours(i) AS ts FROM range(1000) r(i)",
	         "table t");
	duckdb::Connection user(node.db);
	TagAsQuackSession(user);
	duckdb::Connection system(node.db);
	TagAsQuackSession(system);
	duckdb::Connection superuser(node.db);
	TagAsQuackSession(superuser);

	auto sql = std::string("SELECT g, sum(v) AS s, count(*) AS c FROM t GROUP BY g ORDER BY g");
	auto facts = FactsCall(user, sql, "a grouped statement");
	auto spec = SpecFor(sql, facts, SplitGraph(facts, "k", "500"));
	auto expected = ExpectOk(setup, sql, "the statement alone");
	auto answer = Compose(system, user, spec, "the writer's tasks");
	Expect(!expected.rows.empty() && SameRows(answer.rows, expected.rows, true),
	       "the writer's tasks answer what the statement answers");

	// Only the system principal writes.
	Install(user, HandleFor("u-1"), "a tenant user");
	ExpectRefused(user, WriteCall(spec), qod::kPlanWriteRefused,
	              "a tenant user's writer call");
	Install(superuser, HandleFor("root", true), "a superuser");
	ExpectRefused(superuser, WriteCall(spec), qod::kPlanWriteRefused, "a superuser's writer call");

	// plan_drift: another hash, another statement, another clock where the statement reads it.
	auto other_hash = spec;
	other_hash.hash = std::string(64, '0');
	Drifts(system, other_hash, "QoD: plan_drift", "another hash");
	auto other_sql = spec;
	other_sql.sql = "SELECT g, sum(v) AS s, count(*) AS c FROM t WHERE k > 3 GROUP BY g ORDER BY g";
	Drifts(system, other_sql, "QoD: plan_drift", "another statement");
	auto clocked_sql = std::string("SELECT g, count(*) AS c FROM t WHERE ts < CAST(now() AS TIMESTAMP) - INTERVAL 600 "
	                               "DAYS GROUP BY g ORDER BY g");
	auto clocked = FactsCall(user, clocked_sql, "a statement reading the clock");
	auto clocked_spec = SpecFor(clocked_sql, clocked, SplitGraph(clocked, "k", "500"));
	auto clocked_answer = Compose(system, user, clocked_spec, "a statement reading the clock");
	Expect(!clocked_answer.rows.empty(), "a statement reading the clock composes under its own clock");
	auto shifted = clocked_spec;
	shifted.clock = ClockJson(clocked.json, 1000000);
	Drifts(system, shifted, "QoD: plan_drift", "another clock");

	// The caller's masked columns are part of the facts: the writer plans with them.
	{
		qod::ColumnPolicy mask;
		mask.catalog = "memory";
		mask.schema = "main";
		mask.table = "t";
		mask.column = "v";
		duckdb::Connection planner(node.db);
		planner.BeginTransaction();
		auto plan = qod::PlanForFacts(*planner.context, sql);
		auto masked = Read(qod::CanonicalJson(qod::DescribePlanFacts(*planner.context, plan, {mask}, {})));
		planner.Rollback();
		auto masked_spec = SpecFor(sql, masked, spec.graph);
		Drifts(system, masked_spec, "QoD: plan_drift", "masked facts written without the masks");
		masked_spec.policies = "[{\"catalog\":\"memory\",\"column\":\"v\",\"schema\":\"main\",\"table\":\"t\"}]";
		masked_spec.run = NextRun();
		auto masked_answer = Compose(system, user, masked_spec, "masked facts written with the masks");
		Expect(SameRows(masked_answer.rows, expected.rows, true), "masked facts written with the masks compose");
	}

	// Shared scans under a row policy and a mask: the facts are planned without them, every task applies them, the
	// cover's scan included, so the shared run answers what the statement answers under them, and that differs from
	// what it answers without them. One part's predicate reads the masked column: the cover's OR of the predicates and
	// that part's compensation read the masked value, as the statement does. `v < 2` holds for every row masked (v
	// reads 1) and, of the rows the row policy keeps, only for k = 0 raw, so the rows only that part keeps (k from 300
	// to 599, k % 5 <> 1) reach the cover through that predicate alone: a cover filtering on raw values would leave
	// them out, and that part's count with them.
	{
		auto shared_sql = std::string("SELECT (SELECT count(*) FROM t WHERE k < 300) AS a, (SELECT sum(v) FROM t WHERE "
		                              "k >= 600) AS b, (SELECT max(v) FROM t WHERE g = 'g1') AS c, (SELECT count(*) "
		                              "FROM t WHERE v < 2) AS d");
		qod_test::MintSpec policed;
		policed.principal_id = "u-1";
		policed.exp = now_ms + 60000;
		policed.row_policies.push_back({"rl", "memory", "main", "t", "k % 2 = 0"});
		policed.column_policies.push_back({"cp", "memory", "main", "t", "v", "mask", "CAST(1 AS DECIMAL(15,2))"});
		auto facts_handle = policed;
		facts_handle.task = "facts";
		Install(user, qod_test::MintWith(facts_handle), "the policy holder's facts handle");
		auto shared_facts = Read(ExpectOk(user, shared_sql, "the policy holder's facts call").rows.at(0).at(0));
		auto &offered = shared_facts.json.Get("shares", qod::JsonValue::Kind::ARRAY).array;
		Expect(offered.size() == 1,
		       "the facts offer one share under a policy (" + std::to_string(offered.size()) + " offered)");
		if (!offered.empty()) {
			// Every part is a consumer, so none can drop out of the share unseen.
			auto consumers = offered.at(0).Get("consumers", qod::JsonValue::Kind::ARRAY).array.size();
			Expect(consumers == 4, "the share under a policy has the four parts as consumers (" +
			                           std::to_string(consumers) + ")");
			auto shared_spec = SpecFor(shared_sql, shared_facts, SharedGraph(shared_facts));
			shared_spec.policies = "[{\"catalog\":\"memory\",\"column\":\"v\",\"schema\":\"main\",\"table\":\"t\"}]";
			Install(system, HandleFor("system", false, true), "the shared writer's handle");
			auto written = ExpectOk(system, WriteCall(shared_spec), "the shared writer call");
			std::vector<qod::StageTask> tasks;
			for (auto &row : written.rows) {
				tasks.push_back({std::stoll(row[0]), std::stoll(row[1]), row[2]});
			}
			auto parsed = qod::ParseJson(shared_spec.clock);
			qod::StageClock clock {parsed.Get("start", qod::JsonValue::Kind::INTEGER).integer,
			                       parsed.Get("timeZone", qod::JsonValue::Kind::STRING).string,
			                       parsed.Get("calendar", qod::JsonValue::Kind::STRING).string};
			auto shared_answer =
			    RunStages(user, qod::ReadStageGraph(qod::ParseJson(shared_spec.graph)), tasks, shared_spec.run, clock,
			              "a shared run under a policy", false, policed);
			auto ordinary = policed;
			Install(user, qod_test::MintWith(ordinary), "the policy holder's ordinary handle");
			auto alone = ExpectOk(user, shared_sql, "the statement alone under the policy");
			auto unpoliced = ExpectOk(setup, shared_sql, "the statement alone without the policy");
			Expect(SameRows(shared_answer.rows, alone.rows, false), "a shared run applies the row policy and the mask");
			Expect(!SameRows(alone.rows, unpoliced.rows, false), "and the policy changes the answer");
		}
	}

	// A failed re-plan is drift, and its error quotes neither a position nor the statement.
	{
		ExpectOk(setup, "CREATE TABLE d AS SELECT i::BIGINT AS k, (i % 3)::BIGINT AS g FROM range(100) r(i)", "table d");
		auto d_sql = std::string("SELECT g, count(*) AS c FROM d GROUP BY g ORDER BY g");
		auto d_facts = FactsCall(user, d_sql, "a statement over d");
		auto d_spec = SpecFor(d_sql, d_facts, SplitGraph(d_facts, "k", "50"));
		ExpectOk(setup, "ALTER TABLE d RENAME COLUMN g TO h", "d altered");
		Install(system, HandleFor("system", false, true), "the writer's handle");
		auto altered = Run(system, WriteCall(d_spec));
		Expect(altered.error.find("QoD: plan_drift") != std::string::npos, "an altered table is plan_drift: " + altered.error);
		Expect(altered.error.find("count(*)") == std::string::npos && altered.error.find("Error: Table") == std::string::npos,
		       "the drift error quotes no statement: " + altered.error);
		ExpectOk(setup, "DROP TABLE d", "d dropped");
		auto dropped = Run(system, WriteCall(d_spec));
		Expect(dropped.error.find("QoD: plan_drift") != std::string::npos, "a dropped table is plan_drift: " + dropped.error);
		Expect(dropped.error.find("count(*)") == std::string::npos && dropped.error.find("Error: Table") == std::string::npos,
		       "the drift error of a dropped table quotes no statement: " + dropped.error);
	}

	// A facts refusal passes through as it is (the re-plan runs in the writer's own session).
	{
		Install(system, HandleFor("system", false, true), "the writer's handle");
		ExpectOk(system, "SET ieee_floating_point_ops = false", "a session setting");
		ExpectRefused(system, WriteCall(spec), "QoD: session_setting", "a facts refusal passed through");
		ExpectOk(system, "RESET ieee_floating_point_ops", "the setting reset");
	}

	// A wrong version, a NULL spec, a missing member, a stray member, an unknown clock, no graph.
	{
		Install(system, HandleFor("system", false, true), "the writer's handle");
		auto base = spec.Json();
		auto wrong_v = base;
		wrong_v.replace(wrong_v.rfind("\"v\":1"), 5, "\"v\":2");
		ExpectRefused(system, "SELECT * FROM system.main.qod_plan_write(" + Quoted(wrong_v) + ")", "QoD: bad spec: v",
		              "a wrong version");
		ExpectRefused(system, "SELECT * FROM system.main.qod_plan_write(NULL)", "QoD: bad spec: none", "a NULL spec");
		auto no_hash = base;
		auto at = no_hash.find("\"hash\":");
		no_hash.replace(at, no_hash.find(",", at) - at + 1, "");
		ExpectRefused(system, "SELECT * FROM system.main.qod_plan_write(" + Quoted(no_hash) + ")",
		              "QoD: bad spec: hash", "a missing member");
		auto stray = base;
		stray.replace(stray.size() - 1, 1, ",\"zextra\":1}");
		ExpectRefused(system, "SELECT * FROM system.main.qod_plan_write(" + Quoted(stray) + ")",
		              "QoD: bad spec: unknown member", "an unknown member");
		auto bad_zone = spec;
		bad_zone.clock = "{\"calendar\":\"gregorian\",\"start\":0,\"timeZone\":\"Nowhere/Land\"}";
		Drifts(system, bad_zone, "QoD: bad spec: clock", "an unknown time zone");
		// Out of order: refused before anything else (its own excerpt quotes the head, which is why it is refused).
		auto sql_first = std::string("{\"sql\":") + JsonText(spec.sql) + "," + base.substr(1, base.find(",\"sql\":") - 1) +
		                 base.substr(base.rfind(",\"v\":"));
		auto v_first = std::string("{\"v\":1,") + base.substr(1, base.size() - 8) + "}";
		for (auto &out_of_order : {sql_first, v_first}) {
			auto refused = Run(system, "SELECT * FROM system.main.qod_plan_write(" + Quoted(out_of_order) + ")");
			Expect(refused.error.find("QoD: bad spec: member order") != std::string::npos,
			       "a spec out of order: " + refused.error);
		}
		auto no_graph = base;
		at = no_graph.find("\"graph\":");
		no_graph.replace(at, 8, "\"grahp\":");
		ExpectRefused(system, "SELECT * FROM system.main.qod_plan_write(" + Quoted(no_graph) + ")",
		              "QoD: bad spec: unknown member", "a misspelled graph member");
	}

	// No installed handle: refused as internal.
	{
		duckdb::Connection bare(node.db);
		TagAsQuackSession(bare);
		ExpectRefused(bare, WriteCall(spec), qod::kPlanWriteRefused, "a call with no handle");
	}

	// A bad spec, a bad graph, a stage the renderer refuses.
	auto no_run = spec;
	no_run.run = "short";
	Drifts(system, no_run, "QoD: bad spec: run", "a spec with a bad run");
	Install(system, HandleFor("system", false, true), "a spec that is no JSON");
	ExpectRefused(system, "SELECT * FROM system.main.qod_plan_write('{')", "QoD: bad spec", "a spec that is no JSON");
	auto bad_graph = spec;
	bad_graph.graph = "{\"exchanges\":[],\"final\":0,\"shared\":[],\"stages\":[],\"v\":3}";
	Drifts(system, bad_graph, "QoD: bad stage graph", "an empty graph");
	// A shared scan through the writer: the facts offer a share, the graph takes it, the writer re-plans both plans,
	// checks the hash and splices it in; the cover reads t once, and the tasks answer what the statement answers.
	{
		auto shared_sql = std::string("SELECT (SELECT count(*) FROM t WHERE k < 100) AS a, (SELECT sum(v) FROM t WHERE "
		                              "k >= 300 AND k < 600) AS b, (SELECT max(ts) FROM t WHERE g = 'g1') AS c");
		auto shared_facts = FactsCall(user, shared_sql, "a statement offering a share");
		auto offered = shared_facts.json.GetOptional("shares", qod::JsonValue::Kind::ARRAY);
		Expect(offered && !offered->array.empty(), "a statement offering a share: the facts offer one");
		if (offered && !offered->array.empty()) {
			auto shared_spec = SpecFor(shared_sql, shared_facts, SharedGraph(shared_facts));
			Install(system, HandleFor("system", false, true), "the shared writer's handle");
			auto written = ExpectOk(system, WriteCall(shared_spec), "the shared writer call");
			size_t reads = 0;
			for (auto &row : written.rows) {
				for (auto at = row[2].find("memory.main.t "); at != std::string::npos;
				     at = row[2].find("memory.main.t ", at + 1)) {
					reads++;
				}
			}
			Expect(written.rows.size() == 2 && reads == 1, "the shared tasks read t once (" + std::to_string(reads) +
			                                                    " reads in " + std::to_string(written.rows.size()) +
			                                                    " tasks)");
			shared_spec.run = NextRun();
			auto shared_answer = Compose(system, user, shared_spec, "a shared scan through the writer");
			auto shared_expected = ExpectOk(setup, shared_sql, "the shared statement alone");
			Expect(!shared_expected.rows.empty() && SameRows(shared_answer.rows, shared_expected.rows, false),
			       "a shared scan through the writer answers what the statement answers");
		}
	}
	// A lone count of distinct values over a compensation: the count's own aggregate groups with no other part, the
	// filtered scan under it does, beside the grouped part's, so the count reads its scan's compensation. The writer
	// splits such a count only over rows hashed on its value by an exchange at the count's own input
	// (CheckPartialAggregate; Search.freshlyHashed plans it so): with the compensation over its reference gathered,
	// or hashed on the cover's column the count reads, then hashed again on the count's value, the tasks answer what
	// the statement answers. With the partial count over the compensation's rows already hashed on that column (the
	// cover's placement reused), the graph is refused. Of 200 values, the count's part keeps 40 (q < 10) and the
	// grouped part answers 36 groups (q > 40): 37 rows.
	{
		ExpectOk(setup,
		         "CREATE TABLE cd AS SELECT i::BIGINT AS k, (i % 200)::BIGINT AS s, (i % 50)::DECIMAL(15,2) AS q FROM "
		         "range(1000) r(i)",
		         "table cd");
		auto cd_sql = std::string("SELECT 0 AS k, count(DISTINCT s) AS n FROM cd WHERE q < 10 UNION ALL SELECT s, "
		                          "count(*) FROM cd WHERE q > 40 GROUP BY s");
		auto cd_facts = FactsCall(user, cd_sql, "a count of distinct values over a compensation");
		auto offered = cd_facts.json.GetOptional("shares", qod::JsonValue::Kind::ARRAY);
		auto consumers = offered && offered->array.size() == 1
		                     ? offered->array[0].Get("consumers", qod::JsonValue::Kind::ARRAY).array.size()
		                     : size_t(0);
		Expect(consumers == 2, "a count of distinct values over a compensation: the facts offer one share of two "
		                       "consumers (" + std::to_string(consumers) + ")");
		Expect(consumers != 2 || !CountOverCompensationGraph(cd_facts, "gather", 4).empty(),
		       "a count of distinct values over a compensation: the count reads a consumer of the share");
		if (consumers == 2 && !CountOverCompensationGraph(cd_facts, "gather", 4).empty()) {
			auto cd_expected = ExpectOk(setup, cd_sql, "the count over a compensation alone");
			for (auto feed : {std::string("gather"), std::string("hash")}) {
				auto what = "a count split over a compensation fed by a " + feed;
				auto cd_spec = SpecFor(cd_sql, cd_facts, CountOverCompensationGraph(cd_facts, feed, 4));
				auto cd_answer = Compose(system, user, cd_spec, what);
				Expect(cd_expected.rows.size() == 37 && SameRows(cd_answer.rows, cd_expected.rows, false),
				       what + " answers what the statement answers");
			}
			auto reuse = SpecFor(cd_sql, cd_facts, CountOverCompensationGraph(cd_facts, "reuse", 4));
			Drifts(system, reuse,
			       "QoD: bad stage graph: a split count of distinct values over rows not hashed on its value",
			       "a count split over the cover's placement reused");
		}
	}
	// A share the facts do not offer (the grouped statement offers none): refused before any task is written.
	auto unoffered = spec;
	unoffered.graph.replace(unoffered.graph.find("\"shared\":[]"), std::string("\"shared\":[]").size(),
	                        "\"shared\":[0]");
	Drifts(system, unoffered, "QoD: bad stage graph: shared", "a share the facts do not offer");
	auto unsorted = spec;
	unsorted.graph.replace(unsorted.graph.find("\"shared\":[]"), std::string("\"shared\":[]").size(),
	                       "\"shared\":[1,0]");
	Drifts(system, unsorted, "QoD: bad stage graph: shared", "shares out of order");
	auto bad_cut = spec;
	bad_cut.graph = SplitGraph(facts, "nope", "500");
	Drifts(system, bad_cut, "QoD: unrenderable: a cut column the table lacks", "a cut on a column t lacks");

	// DuckLake: every table read is pinned to the run's snapshot; a caller's own time travel is refused.
	auto loaded = Run(setup, "LOAD ducklake");
	auto required = std::getenv("QOD_NODE_REQUIRE_DUCKLAKE");
	if (required && std::string(required) == "1") {
		Expect(loaded.error.empty(), "DuckLake loads (QOD_NODE_REQUIRE_DUCKLAKE=1): " + loaded.error);
	}
	if (loaded.error.empty()) {
		auto dir = std::filesystem::temp_directory_path() /
		           ("qod-plan-write-" + std::to_string(std::chrono::system_clock::now().time_since_epoch().count()));
		std::filesystem::remove_all(dir);
		std::filesystem::create_directories(dir);
		auto path = dir.generic_string();
		ExpectOk(setup, "ATTACH 'ducklake:" + path + "/catalog.duckdb' AS lake (DATA_PATH '" + path + "/data/')",
		         "DuckLake attach");
		ExpectOk(setup, "CREATE TABLE lake.main.l AS SELECT i::BIGINT AS k, (i % 3)::BIGINT AS g FROM range(100) r(i)",
		         "a DuckLake table");
		auto pinned = ExpectOk(setup, "SELECT max(snapshot_id) FROM ducklake_snapshots('lake')", "its snapshot");
		ExpectOk(setup, "INSERT INTO lake.main.l SELECT i::BIGINT, 7 FROM range(100, 150) r(i)", "a later insert");
		auto lake_sql = std::string("SELECT g, count(*) AS c, sum(k) AS s FROM lake.main.l GROUP BY g ORDER BY g");
		auto lake = FactsCall(user, lake_sql, "a DuckLake statement");
		auto lake_spec = SpecFor(lake_sql, lake, SplitGraph(lake, "k", "50"));
		lake_spec.snapshot = pinned.rows.empty() ? "null" : pinned.rows[0][0];
		Install(system, HandleFor("system", false, true), "the DuckLake writer's handle");
		auto written = ExpectOk(system, WriteCall(lake_spec), "the DuckLake writer call");
		Expect(!written.rows.empty() &&
		           written.rows[0][2].find("AT (VERSION => " + lake_spec.snapshot + ")") != std::string::npos,
		       "a DuckLake read is pinned to the run's snapshot");
		lake_spec.run = NextRun();
		auto lake_answer = Compose(system, user, lake_spec, "a DuckLake run at a snapshot");
		auto at = ExpectOk(setup,
		                   "SELECT g, count(*) AS c, sum(k) AS s FROM lake.main.l AT (VERSION => " + lake_spec.snapshot +
		                       ") GROUP BY g ORDER BY g",
		                   "the table at the snapshot");
		Expect(at.rows.size() == 3 && SameRows(lake_answer.rows, at.rows, true),
		       "the tasks read the table as it was at the run's snapshot");
		// A shared cover's read is pinned too: it is a get like any other.
		{
			auto lake_shared_sql = std::string("SELECT (SELECT count(*) FROM lake.main.l WHERE k < 30) AS a, (SELECT "
			                                   "sum(k) FROM lake.main.l WHERE k >= 60) AS b");
			auto lake_shared = FactsCall(user, lake_shared_sql, "a DuckLake statement offering a share");
			auto offered = lake_shared.json.GetOptional("shares", qod::JsonValue::Kind::ARRAY);
			Expect(offered && !offered->array.empty(), "a DuckLake statement offering a share: the facts offer one");
			if (offered && !offered->array.empty()) {
				auto lake_shared_spec = SpecFor(lake_shared_sql, lake_shared, SharedGraph(lake_shared));
				lake_shared_spec.snapshot = lake_spec.snapshot;
				auto shared_answer = Compose(system, user, lake_shared_spec, "a shared DuckLake run at a snapshot");
				auto shared_at = ExpectOk(setup,
				                          "SELECT (SELECT count(*) FROM lake.main.l AT (VERSION => " +
				                              lake_spec.snapshot + ") WHERE k < 30) AS a, (SELECT sum(k) FROM "
				                              "lake.main.l AT (VERSION => " + lake_spec.snapshot +
				                              ") WHERE k >= 60) AS b",
				                          "the shared statement at the snapshot");
				Expect(shared_at.rows.size() == 1 && SameRows(shared_answer.rows, shared_at.rows, false),
				       "a shared cover reads the table as it was at the run's snapshot");
			}
		}
		auto travel_sql = "SELECT g, count(*) AS c FROM lake.main.l AT (VERSION => " + lake_spec.snapshot +
		                  ") GROUP BY g ORDER BY g";
		auto travel = FactsCall(user, travel_sql, "a caller's time travel");
		Expect(travel.json.Get("refusal", qod::JsonValue::Kind::STRING).string == "caller_time_travel",
		       "the facts call refuses a caller's time travel");
		auto travel_spec = lake_spec;
		travel_spec.sql = travel_sql;
		Drifts(system, travel_spec, "QoD: caller_time_travel", "the writer refuses a caller's time travel");
		// A share never spans two snapshots: a statement reading one table at two snapshots is refused before any
		// share is offered, and a shared run reads its cover at the run's snapshot.
		auto two_snapshots = "SELECT (SELECT count(*) FROM lake.main.l WHERE k < 10) AS a, (SELECT count(*) FROM "
		                     "lake.main.l AT (VERSION => " + lake_spec.snapshot + ") WHERE k > 50) AS b";
		auto two = FactsCall(user, two_snapshots, "one table at two snapshots");
		Expect(two.json.Get("refusal", qod::JsonValue::Kind::STRING).string == "caller_time_travel",
		       "one table at two snapshots is refused caller_time_travel");
		auto lake_shared_sql = std::string("SELECT (SELECT count(*) FROM lake.main.l WHERE k < 10) AS a, "
		                                   "(SELECT sum(k) FROM lake.main.l WHERE g = 7) AS b");
		auto lake_shared = FactsCall(user, lake_shared_sql, "a shared DuckLake statement");
		auto lake_offered = lake_shared.json.GetOptional("shares", qod::JsonValue::Kind::ARRAY);
		Expect(lake_offered && lake_offered->array.size() == 1,
		       "a shared DuckLake statement: the facts offer one share");
		if (lake_offered && !lake_offered->array.empty()) {
			auto lake_shared_spec = SpecFor(lake_shared_sql, lake_shared, SharedGraph(lake_shared));
			lake_shared_spec.snapshot = lake_spec.snapshot;
			Install(system, HandleFor("system", false, true), "the shared DuckLake writer's handle");
			auto lake_written = ExpectOk(system, WriteCall(lake_shared_spec), "the shared DuckLake writer call");
			bool pinned_cover = !lake_written.rows.empty();
			for (auto &row : lake_written.rows) {
				if (row[0] == "0") {
					pinned_cover =
					    pinned_cover && row[2].find("AT (VERSION => " + lake_spec.snapshot + ")") != std::string::npos;
				}
			}
			Expect(pinned_cover, "the cover reads at the run's snapshot");
			lake_shared_spec.run = NextRun();
			auto lake_shared_answer = Compose(system, user, lake_shared_spec, "a shared DuckLake run");
			auto at_snapshot =
			    ExpectOk(setup,
			             "SELECT (SELECT count(*) FROM lake.main.l AT (VERSION => " + lake_spec.snapshot +
			                 ") WHERE k < 10) AS a, (SELECT sum(k) FROM lake.main.l AT (VERSION => " +
			                 lake_spec.snapshot + ") WHERE g = 7) AS b",
			             "the statement at the snapshot");
			Expect(SameRows(lake_shared_answer.rows, at_snapshot.rows, false), "a shared run answers at its snapshot");
		}
		// With no snapshot each task would read the table as it is when the task runs: refused.
		auto unpinned_spec = lake_spec;
		unpinned_spec.snapshot = "null";
		Drifts(system, unpinned_spec, "QoD: bad spec: snapshot", "a DuckLake read with no snapshot");

		// A DuckLake read is rendered by position (`AS r0(column0, ...)`) from the table the writer binds now, and
		// run at the pin. DDL after the facts call that keeps the hash but moves a column is drift: the table at the
		// pin must hold the bound table's columns, in order, by name and type. Each case: the statement composes
		// with no DDL in between, then the DDL, then the writer refuses.
		auto latest = std::string("SELECT max(snapshot_id) FROM ducklake_snapshots('lake')");
		auto moved = [&](const std::string &table, const std::string &read, const std::string &cut,
		                 const std::vector<std::string> &ddl, const std::string &what) {
			ExpectOk(setup,
			         "CREATE TABLE lake.main." + table + " AS SELECT i::BIGINT AS k, (i % 3)::BIGINT AS a, "
			         "(100 + i % 3)::BIGINT AS b FROM range(100) r(i)",
			         what + ": the table");
			auto pin = ExpectOk(setup, latest, what + ": its snapshot");
			auto moved_sql = "SELECT " + read + ", count(*) AS c FROM lake.main." + table + " GROUP BY " + read +
			                 " ORDER BY " + read;
			auto moved_facts = FactsCall(user, moved_sql, what + ": the facts call");
			auto moved_spec = SpecFor(moved_sql, moved_facts, SplitGraph(moved_facts, cut, "50"));
			moved_spec.snapshot = pin.rows.empty() ? "null" : pin.rows[0][0];
			auto moved_answer = Compose(system, user, moved_spec, what + ": no DDL in between");
			auto at_pin = ExpectOk(setup,
			                       "SELECT " + read + ", count(*) AS c FROM lake.main." + table + " AT (VERSION => " +
			                           moved_spec.snapshot + ") GROUP BY " + read + " ORDER BY " + read,
			                       what + ": the statement at the pin");
			Expect(at_pin.rows.size() == 3 && SameRows(moved_answer.rows, at_pin.rows, true),
			       what + ": with no DDL in between the tasks answer the statement at the pin");
			for (auto &statement : ddl) {
				ExpectOk(setup, statement, what + ": " + statement);
			}
			moved_spec.run = NextRun();
			Drifts(system, moved_spec, "QoD: plan_drift", what);
		};
		auto renamed = [](const std::string &table, const std::string &from, const std::string &to) {
			return "ALTER TABLE lake.main." + table + " RENAME COLUMN " + from + " TO " + to;
		};
		moved("swapped", "a", "k",
		      {renamed("swapped", "a", "tmp"), renamed("swapped", "b", "a"), renamed("swapped", "tmp", "b")},
		      "two columns that swapped names");
		moved("narrowed", "b", "k", {"ALTER TABLE lake.main.narrowed DROP COLUMN a"},
		      "a column the statement does not read dropped");
		moved("recreated", "a", "k",
		      {"DROP TABLE lake.main.recreated",
		       "CREATE TABLE lake.main.recreated AS SELECT i::BIGINT AS k, (200 + i % 3)::BIGINT AS b, "
		       "(300 + i % 3)::BIGINT AS a FROM range(100) r(i)"},
		      "the table recreated with its columns in another order");
		// The cut column is held by the same check: its name moved to another column of its type.
		moved("cut_moved", "a", "k",
		      {renamed("cut_moved", "k", "tmp"), renamed("cut_moved", "b", "k"), renamed("cut_moved", "tmp", "b")},
		      "the cut column's name moved to another column");
		// A table that did not exist at the pin: its read at the pin does not bind, which is drift too.
		{
			auto before = ExpectOk(setup, latest, "a snapshot before");
			ExpectOk(setup,
			         "CREATE TABLE lake.main.late AS SELECT i::BIGINT AS k, (i % 3)::BIGINT AS a FROM range(100) r(i)",
			         "a table created after it");
			auto late_sql = std::string("SELECT a, count(*) AS c FROM lake.main.late GROUP BY a ORDER BY a");
			auto late = FactsCall(user, late_sql, "a table created after the pin");
			auto late_spec = SpecFor(late_sql, late, SplitGraph(late, "k", "50"));
			late_spec.snapshot = before.rows.empty() ? "null" : before.rows[0][0];
			Drifts(system, late_spec, "QoD: plan_drift", "a table created after the pin");
		}
		ExpectOk(setup, "DETACH lake", "DuckLake detach");
		std::filesystem::remove_all(dir);
	} else {
		std::cout << "plan_write_engine: DuckLake cases skipped: " << loaded.error << std::endl;
	}

	if (failures != 0) {
		std::cerr << failures << " failure(s)" << std::endl;
		return 1;
	}
	std::cout << "plan_write_engine: all passed" << std::endl;
	return 0;
}
