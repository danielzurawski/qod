// Engine tests for the stage SQL renderer (stage_sql.hpp): statements planned for their facts, cut into stage
// graphs written by hand over the facts' own operator and column ids, rendered, and run task after task on one
// DuckDB through the in-process exchange, each under its stage directive; the final stage must answer what the
// statement answers. Also the graph reader's rules and the renderer's refusals. Built with -DQOD_NODE_TESTS=ON.

#include "stage_runs.hpp"

#include "facts_plan.hpp"
#include "json.hpp"
#include "plan_facts.hpp"
#include "stage_sql.hpp"

#include <functional>
#include <map>
#include <optional>
#include <set>
#include <string>
#include <vector>

using namespace stage_test;

namespace {

std::string Ints(const std::vector<int64_t> &values) {
	std::string out = "[";
	for (size_t i = 0; i < values.size(); i++) {
		out += (i ? "," : "") + std::to_string(values[i]);
	}
	return out + "]";
}

struct FactOp {
	int64_t id = 0;
	std::string type;
	std::vector<int64_t> children;
	std::vector<int64_t> output;
	const qod::JsonValue *json = nullptr;
};

struct ConsumerSpec {
	int64_t op = 0;
	int64_t replacement = 0;
};

struct ShareSpec {
	int64_t id = 0;
	int64_t cte_id = 0;
	int64_t cover = 0;
	std::vector<ConsumerSpec> consumers;
};

//! A statement planned for its facts on `planner`, inside a transaction the caller ends.
struct Planned {
	qod::FactsPlan facts;
	qod::FactsIds ids;
	qod::JsonValue json;
	std::vector<FactOp> ops;
	int64_t root = 0;
	std::vector<ShareSpec> shares;

	//! The ids of the operators of `type`, in id order.
	std::vector<int64_t> Of(const std::string &type) const {
		std::vector<int64_t> out;
		for (auto &op : ops) {
			if (op.type == type) {
				out.push_back(op.id);
			}
		}
		return out;
	}

	const FactOp &Op(int64_t id) const {
		return ops[static_cast<size_t>(id)];
	}

	//! The get of `table`.
	int64_t Get(const std::string &table) const {
		for (auto &op : ops) {
			if (op.type == "get" && op.json->Get("table", qod::JsonValue::Kind::STRING).string == table) {
				return op.id;
			}
		}
		throw std::runtime_error("no get of " + table);
	}

	//! The slot of `op` whose subtree holds `inner`.
	int64_t SlotOf(int64_t op, int64_t inner) const {
		auto &children = Op(op).children;
		for (size_t slot = 0; slot < children.size(); slot++) {
			auto under = Under(children[slot], {});
			if (std::find(under.begin(), under.end(), inner) != under.end()) {
				return static_cast<int64_t>(slot);
			}
		}
		throw std::runtime_error("not under");
	}

	//! The column of `op`'s output named `name`.
	int64_t Column(int64_t op, const std::string &name) const {
		for (auto column : Op(op).output) {
			auto &json = json_columns[static_cast<size_t>(column)];
			auto found = json->GetOptional("name", qod::JsonValue::Kind::STRING);
			if (found && found->string == name) {
				return column;
			}
		}
		throw std::runtime_error("no column " + name);
	}

	std::vector<const qod::JsonValue *> json_columns;

	//! The operators under `root` (itself included), stopping at the children `inputs` names (operator, slot)
	//! and skipping a materialized_cte (in no stage) for its body.
	std::vector<int64_t> Under(int64_t from, const std::set<std::pair<int64_t, int64_t>> &inputs) const {
		std::vector<int64_t> out;
		std::function<void(int64_t)> walk = [&](int64_t id) {
			auto &op = Op(id);
			if (op.type == "materialized_cte") {
				walk(op.children[1]);
				return;
			}
			out.push_back(id);
			for (size_t slot = 0; slot < op.children.size(); slot++) {
				if (!inputs.count({id, static_cast<int64_t>(slot)})) {
					walk(op.children[slot]);
				}
			}
		};
		walk(from);
		std::sort(out.begin(), out.end());
		return out;
	}

	//! The get of `table` under `from`.
	int64_t GetUnder(int64_t from, const std::string &table) const {
		for (auto id : Under(from, {})) {
			auto &op = Op(id);
			if (op.type == "get" && op.json->Get("table", qod::JsonValue::Kind::STRING).string == table) {
				return id;
			}
		}
		throw std::runtime_error("no get of " + table + " under " + std::to_string(from));
	}

	//! The operators under `from` with `share` taken: each consumer's subtree swapped for its compensation's.
	std::vector<int64_t> UnderShared(int64_t from, const ShareSpec &share) const {
		std::map<int64_t, int64_t> swapped;
		for (auto &consumer : share.consumers) {
			swapped[consumer.op] = consumer.replacement;
		}
		std::vector<int64_t> out;
		std::function<void(int64_t)> walk = [&](int64_t id) {
			auto found = swapped.find(id);
			if (found != swapped.end()) {
				walk(found->second);
				return;
			}
			out.push_back(id);
			for (auto child : Op(id).children) {
				walk(child);
			}
		};
		walk(from);
		std::sort(out.begin(), out.end());
		return out;
	}

	//! The reference a compensation rooted at `from` reads.
	int64_t RefUnder(int64_t from) const {
		auto id = from;
		while (Op(id).type != "cte_ref") {
			id = Op(id).children.at(0);
		}
		return id;
	}
};

Planned Plan(duckdb::Connection &planner, const std::string &sql) {
	Planned planned;
	planned.facts = qod::PlanForFacts(*planner.context, sql);
	planned.json = qod::DescribePlanFacts(*planner.context, planned.facts, {}, {}, &planned.ids);
	if (planned.json.Get("refusal", qod::JsonValue::Kind::STRING).string != "") {
		throw std::runtime_error("facts refused: " + planned.json.Get("refusal", qod::JsonValue::Kind::STRING).string);
	}
	planned.root = planned.json.Get("root", qod::JsonValue::Kind::INTEGER).integer;
	for (auto &column : planned.json.Get("columns", qod::JsonValue::Kind::ARRAY).array) {
		planned.json_columns.push_back(&column);
	}
	for (auto &op : planned.json.Get("operators", qod::JsonValue::Kind::ARRAY).array) {
		FactOp out;
		out.id = op.Get("id", qod::JsonValue::Kind::INTEGER).integer;
		out.type = op.Get("type", qod::JsonValue::Kind::STRING).string;
		for (auto &child : op.Get("children", qod::JsonValue::Kind::ARRAY).array) {
			out.children.push_back(child.integer);
		}
		for (auto &column : op.Get("output", qod::JsonValue::Kind::ARRAY).array) {
			out.output.push_back(column.integer);
		}
		out.json = &op;
		planned.ops.push_back(std::move(out));
	}
	for (auto &share : planned.json.Get("shares", qod::JsonValue::Kind::ARRAY).array) {
		ShareSpec out;
		out.id = share.Get("id", qod::JsonValue::Kind::INTEGER).integer;
		out.cte_id = share.Get("cteId", qod::JsonValue::Kind::INTEGER).integer;
		out.cover = share.Get("cover", qod::JsonValue::Kind::INTEGER).integer;
		for (auto &consumer : share.Get("consumers", qod::JsonValue::Kind::ARRAY).array) {
			out.consumers.push_back({consumer.Get("op", qod::JsonValue::Kind::INTEGER).integer,
			                         consumer.Get("replacement", qod::JsonValue::Kind::INTEGER).integer});
		}
		planned.shares.push_back(std::move(out));
	}
	if (std::getenv("QOD_STAGE_SQL_VERBOSE")) {
		for (auto &op : planned.ops) {
			std::cerr << "  op " << op.id << " " << op.type << " children " << Ints(op.children) << " output "
			          << Ints(op.output) << std::endl;
		}
	}
	return planned;
}

// ---- writing graphs ------------------------------------------------------------------------------------

struct StageSpec {
	int64_t root = 0;
	int64_t tasks = 1;
	std::vector<int64_t> ops;
	std::map<int64_t, std::string> modes;
	//! Raw read JSON objects.
	std::vector<std::string> reads;
	//! {exchange, op, slot}.
	std::vector<std::vector<int64_t>> inputs;
	std::vector<int64_t> outputs;
};

struct ExchangeSpec {
	std::string kind;
	int64_t from = 0;
	//! {column id, type}.
	std::vector<std::pair<int64_t, std::string>> keys;
	int64_t partitions = 1;
	std::vector<int64_t> readers;
	//! A range exchange's cut, as raw JSON; empty writes null.
	std::string cut;
};

std::string GraphJson(const std::vector<StageSpec> &stages, const std::vector<ExchangeSpec> &exchanges,
                      const std::vector<int64_t> &shared = {}) {
	std::string out = "{\"exchanges\":[";
	for (size_t e = 0; e < exchanges.size(); e++) {
		auto &x = exchanges[e];
		std::string keys;
		for (size_t k = 0; k < x.keys.size(); k++) {
			keys += (k ? "," : "") + std::string("{\"col\":") + std::to_string(x.keys[k].first) + ",\"type\":\"" +
			        x.keys[k].second + "\"}";
		}
		out += (e ? "," : "") + std::string("{\"cut\":") + (x.cut.empty() ? std::string("null") : x.cut) +
		       ",\"from\":" + std::to_string(x.from) + ",\"id\":" + std::to_string(e) + ",\"keys\":[" + keys +
		       "],\"kind\":\"" + x.kind + "\",\"partitions\":" + std::to_string(x.partitions) +
		       ",\"readers\":" + Ints(x.readers) + "}";
	}
	out += "],\"final\":" + std::to_string(stages.size() - 1) + ",\"shared\":" + Ints(shared) + ",\"stages\":[";
	for (size_t s = 0; s < stages.size(); s++) {
		auto &stage = stages[s];
		std::string ops;
		for (size_t i = 0; i < stage.ops.size(); i++) {
			auto mode = stage.modes.count(stage.ops[i]) ? stage.modes.at(stage.ops[i]) : "whole";
			ops += (i ? "," : "") + std::string("{\"mode\":\"") + mode + "\",\"op\":" + std::to_string(stage.ops[i]) +
			       "}";
		}
		std::string reads;
		for (size_t i = 0; i < stage.reads.size(); i++) {
			reads += (i ? "," : "") + stage.reads[i];
		}
		std::string inputs;
		for (size_t i = 0; i < stage.inputs.size(); i++) {
			inputs += (i ? "," : "") + std::string("{\"exchange\":") + std::to_string(stage.inputs[i][0]) +
			          ",\"op\":" + std::to_string(stage.inputs[i][1]) + ",\"slot\":" +
			          std::to_string(stage.inputs[i][2]) + "}";
		}
		out += (s ? "," : "") + std::string("{\"id\":") + std::to_string(s) + ",\"inputs\":[" + inputs +
		       "],\"ops\":[" + ops + "],\"outputs\":" + Ints(stage.outputs) + ",\"reads\":[" + reads +
		       "],\"root\":" + std::to_string(stage.root) + ",\"tasks\":" + std::to_string(stage.tasks) + "}";
	}
	return out + "],\"v\":3}";
}

//! A read's keeps (KeepText objects) as the graph lists them.
std::string KeepList(const std::vector<std::string> &keeps) {
	std::string out;
	for (size_t i = 0; i < keeps.size(); i++) {
		out += (i ? "," : "") + keeps[i];
	}
	return "[" + out + "]";
}

//! A keep of `column` of `type` to [lo, hi], or to no row when both are absent (written null).
std::string KeepText(const std::string &column, const std::string &type, const std::optional<std::string> &lo,
                     const std::optional<std::string> &hi) {
	auto text = [](const std::optional<std::string> &v) { return v ? "\"" + *v + "\"" : std::string("null"); };
	return "{\"column\":\"" + column + "\",\"hi\":" + text(hi) + ",\"lo\":" + text(lo) + ",\"type\":\"" + type +
	       "\"}";
}

std::string Whole(int64_t op, const std::vector<std::string> &keeps = {}) {
	return "{\"cut\":null,\"keep\":" + KeepList(keeps) + ",\"op\":" + std::to_string(op) + "}";
}

//! The ranges of a cut at the bounds given (as text): (-inf, b0) with the NULLs, [b0, b1), ..., [bn, +inf).
std::string RangesText(const std::vector<std::string> &bounds) {
	std::string ranges;
	for (size_t i = 0; i <= bounds.size(); i++) {
		auto lo = i == 0 ? std::string("null") : "\"" + bounds[i - 1] + "\"";
		auto hi = i == bounds.size() ? std::string("null") : "\"" + bounds[i] + "\"";
		ranges += (i ? "," : "") + std::string("{\"hi\":") + hi + ",\"lo\":" + lo +
		          ",\"nulls\":" + (i == 0 ? "true" : "false") + "}";
	}
	return "[" + ranges + "]";
}

//! A read of `op` cut on `column` of `type` into ranges at the bounds given (as text), kept to `keeps`.
std::string CutText(int64_t op, const std::string &column, const std::string &type,
                    const std::vector<std::string> &bounds, const std::vector<std::string> &keeps = {}) {
	return "{\"cut\":{\"column\":\"" + column + "\",\"ranges\":" + RangesText(bounds) + ",\"type\":\"" + type +
	       "\"},\"keep\":" + KeepList(keeps) + ",\"op\":" + std::to_string(op) + "}";
}

//! A range exchange's cut: `type` and the ranges at `bounds`, as a cut read of the same family has them.
std::string RangeCutText(const std::string &type, const std::vector<std::string> &bounds) {
	return "{\"ranges\":" + RangesText(bounds) + ",\"type\":\"" + type + "\"}";
}

//! A read of `op` cut on `column` (BIGINT) at the bounds given.
std::string Cut(int64_t op, const std::string &column, const std::vector<int64_t> &bounds) {
	std::vector<std::string> text;
	for (auto bound : bounds) {
		text.push_back(std::to_string(bound));
	}
	return CutText(op, column, "BIGINT", text);
}

//! `inner` partial in a stage of `tasks` tasks reading `read`, gathered into a final stage holding the rest.
std::string SplitInTwo(const Planned &p, int64_t inner, int64_t tasks, const std::string &read) {
	StageSpec scan {inner, tasks, p.Under(inner, {}), {{inner, "partial"}}, {read}, {}, {0}};
	StageSpec last {p.root, 1, p.Under(p.root, {{inner, 0}}), {{inner, "final"}}, {}, {{0, inner, 0}}, {}};
	return GraphJson({scan, last}, {{"gather", 0, {}, 1, {1}}});
}

//! `aggregate` partial in a stage of three tasks reading `read`, hashed on its first output column (typed `type`)
//! into a final stage of two tasks, gathered into a last stage holding what sits above it.
std::string SplitHashed(const Planned &p, int64_t aggregate, const std::string &read, const std::string &type) {
	int64_t parent = -1;
	for (auto &op : p.ops) {
		for (auto child : op.children) {
			if (child == aggregate) {
				parent = op.id;
			}
		}
	}
	auto slot = p.SlotOf(parent, aggregate);
	StageSpec scan {aggregate, 3, p.Under(aggregate, {}), {{aggregate, "partial"}}, {read}, {}, {0}};
	StageSpec merge {aggregate, 2, p.Under(aggregate, {{aggregate, 0}}), {{aggregate, "final"}}, {}, {{0, aggregate, 0}},
	                 {1}};
	StageSpec last {p.root, 1, p.Under(p.root, {{parent, slot}}), {}, {}, {{1, parent, slot}}, {}};
	return GraphJson({scan, merge, last},
	                 {{"hash", 0, {{p.Op(aggregate).output[0], type}}, 2, {1}}, {"gather", 1, {}, 1, {2}}});
}

//! The subtree of `op`'s child `slot` that reads `small` whole in one task, broadcast into a stage of three
//! tasks cut on `big`'s k that runs `op` and everything up to `aggregate` (partial); gathered into the final.
std::string Broadcast(const Planned &p, int64_t op, const std::string &small, const std::string &big, int64_t aggregate) {
	auto small_get = p.Get(small);
	auto slot = p.SlotOf(op, small_get);
	auto side = p.Op(op).children[static_cast<size_t>(slot)];
	StageSpec once {side, 1, p.Under(side, {}), {}, {Whole(small_get)}, {}, {0}};
	StageSpec scan {aggregate, 3, p.Under(aggregate, {{op, slot}}), {{aggregate, "partial"}},
	                {Cut(p.Get(big), "k", {300, 700})}, {{0, op, slot}}, {1}};
	StageSpec last {p.root, 1, p.Under(p.root, {{aggregate, 0}}), {{aggregate, "final"}}, {}, {{1, aggregate, 0}}, {}};
	return GraphJson({once, scan, last}, {{"broadcast", 0, {}, 1, {1}}, {"gather", 1, {}, 1, {2}}});
}

//! Everything under `op` hashed into two partitions on `key` (a column of `op`'s child) from three tasks cut
//! on k, `op` and what sits up to the order's child run per partition, gathered into the order.
std::string HashedUnder(const Planned &p, int64_t op, const std::string &key, const std::string &key_type,
                        const std::string &table = "t", const std::string &cut_column = "k") {
	auto child = p.Op(op).children[0];
	auto order = p.Of("order")[0];
	auto top = p.Op(order).children[0];
	StageSpec scan {child, 3, p.Under(child, {}), {}, {Cut(p.Get(table), cut_column, {250, 500})}, {}, {0}};
	StageSpec middle {top, 2, p.Under(top, {{op, 0}}), {}, {}, {{0, op, 0}}, {1}};
	StageSpec last {p.root, 1, p.Under(p.root, {{order, 0}}), {}, {}, {{1, order, 0}}, {}};
	return GraphJson({scan, middle, last},
	                 {{"hash", 0, {{p.Column(child, key), key_type}}, 2, {1}}, {"gather", 1, {}, 1, {2}}});
}

//! `aggregate` whole, with everything under it, in a stage of `tasks` tasks reading `reads`, gathered into a final
//! stage holding what sits above it.
std::string WholeUnderGather(const Planned &p, int64_t aggregate, int64_t tasks,
                             const std::vector<std::string> &reads) {
	int64_t parent = -1;
	for (auto &op : p.ops) {
		for (auto child : op.children) {
			if (child == aggregate) {
				parent = op.id;
			}
		}
	}
	auto slot = p.SlotOf(parent, aggregate);
	StageSpec scan {aggregate, tasks, p.Under(aggregate, {}), {}, reads, {}, {0}};
	StageSpec last {p.root, 1, p.Under(p.root, {{parent, slot}}), {}, {}, {{0, parent, slot}}, {}};
	return GraphJson({scan, last}, {{"gather", 0, {}, 1, {1}}});
}

// ---- running ------------------------------------------------------------------------------------------

struct Rendered {
	std::string error;
	std::vector<qod::StageTask> tasks;
	qod::StageGraph graph;
	std::string run = NextRun();
	qod::StageClock clock;
	//! The statement's result types, as DuckDB writes them.
	std::vector<std::string> types;
};

Rendered Render(duckdb::Connection &planner, const std::string &sql,
                const std::function<std::string(const Planned &)> &graph_of,
                std::optional<int64_t> snapshot = std::nullopt) {
	Rendered out;
	planner.BeginTransaction();
	try {
		auto planned = Plan(planner, sql);
		auto text = graph_of(planned);
		out.graph = qod::ReadStageGraph(qod::ParseJson(text));
		out.clock = ClockOf(planned.facts.clock);
		for (auto &type : planned.facts.types) {
			out.types.push_back(type.ToString());
		}
		out.tasks = qod::RenderStages(*planner.context, planned.facts, planned.ids, out.graph, out.run, snapshot);
	} catch (std::exception &error) {
		out.error = error.what();
	}
	planner.Rollback();
	return out;
}

bool verbose = std::getenv("QOD_STAGE_SQL_VERBOSE") != nullptr;

//! Renders `sql` cut by `graph_of`, runs every task, and compares the final answer with the statement's own: a DOUBLE
//! or a FLOAT cell within a relative 1e-9 (summed in another order), unless `exact`, which compares every cell's text.
//! `zone`, when given, is the planning session's TimeZone (and the statement's own answer's); the tasks run on a
//! session set to another, which the stage clock overrides.
void ComposesAs(Node &node, const std::string &what, const std::string &sql,
                const std::function<std::string(const Planned &)> &graph_of, bool ordered, const std::string &zone,
                bool exact) {
	duckdb::Connection planner(node.db);
	if (!zone.empty()) {
		ExpectOk(planner, "SET TimeZone = '" + zone + "'", what + ": the planning zone");
	}
	auto rendered = Render(planner, sql, graph_of);
	if (!rendered.error.empty()) {
		Expect(false, what + ": rendered (" + rendered.error + ")");
		return;
	}
	if (verbose) {
		for (auto &task : rendered.tasks) {
			std::cerr << what << " stage " << task.stage << " task " << task.task << ": " << task.sql << std::endl;
		}
	}
	duckdb::Connection user(node.db);
	TagAsQuackSession(user);
	if (!zone.empty()) {
		Install(user, HandleFor("u-1"), what + ": the task session");
		ExpectOk(user, "SET TimeZone = 'America/New_York'", what + ": the task session's own zone");
	}
	auto answer = RunStages(user, rendered.graph, rendered.tasks, rendered.run, rendered.clock, what);
	duckdb::Connection plain(node.db);
	if (!zone.empty()) {
		ExpectOk(plain, "SET TimeZone = '" + zone + "'", what + ": the statement's zone");
	}
	auto expected = ExpectOk(plain, sql, what + ": the statement alone");
	Expect(!expected.rows.empty(), what + ": the statement answers rows");
	auto same = exact ? SameRowsBy(answer.rows, expected.rows, ordered,
	                               [](size_t, const std::string &a, const std::string &b) { return a == b; })
	                  : SameRows(answer.rows, expected.rows, ordered, rendered.types);
	std::string shown;
	if (!same) {
		for (auto *rows : {&answer.rows, &expected.rows}) {
			shown += rows == &answer.rows ? " stages:" : "; alone:";
			for (auto &row : *rows) {
				shown += " (";
				for (size_t c = 0; c < row.size(); c++) {
					shown += (c ? ", " : "") + row[c];
				}
				shown += ")";
			}
		}
	}
	Expect(same, what + ": the stages answer what the statement answers" + shown);
}

void Composes(Node &node, const std::string &what, const std::string &sql,
              const std::function<std::string(const Planned &)> &graph_of, bool ordered, const std::string &zone = "") {
	ComposesAs(node, what, sql, graph_of, ordered, zone, false);
}

//! Composes, every cell compared exactly: an average must be the very double the statement answers alone.
void ComposesExactly(Node &node, const std::string &what, const std::string &sql,
                     const std::function<std::string(const Planned &)> &graph_of, bool ordered) {
	ComposesAs(node, what, sql, graph_of, ordered, "", true);
}

void Refused(Node &node, const std::string &what, const std::string &sql,
             const std::function<std::string(const Planned &)> &graph_of, const std::string &needle) {
	duckdb::Connection planner(node.db);
	auto rendered = Render(planner, sql, graph_of);
	Expect(rendered.error.find(needle) != std::string::npos,
	       what + ": expected \"" + needle + "\", got \"" + (rendered.error.empty() ? "no error" : rendered.error) +
	           "\"");
}

} // namespace

int main() {
	Node node;
	{
		duckdb::Connection setup(node.db);
		ExpectOk(setup,
		         "CREATE TABLE t AS SELECT i::BIGINT AS k, 'g' || (i % 5)::VARCHAR AS g, (i * 1.25)::DECIMAL(15,2) AS v, "
		         "i / 7.0 AS d, CASE WHEN i % 11 = 0 THEN NULL ELSE (i % 13)::BIGINT END AS n FROM range(1000) r(i)",
		         "table t");
		ExpectOk(setup, "CREATE TABLE u AS SELECT i::BIGINT AS k, 'name' || i::VARCHAR AS name FROM range(0, 1000, 3) r(i)",
		         "table u");
		ExpectOk(setup,
		         "CREATE TABLE tzt AS SELECT i::BIGINT AS k, (TIMESTAMPTZ '2024-01-01 00:00:00+00' + to_hours(i)) AS ts,"
		         " (TIMESTAMP '2024-01-01 00:00:00' + to_hours(i)) AS nts FROM range(100) r(i)",
		         "table tzt");
		ExpectOk(setup,
		         "CREATE TABLE v AS SELECT i::BIGINT AS a, (CASE WHEN i % 10 = 0 THEN i + 1 ELSE i END)::BIGINT AS b "
		         "FROM range(0, 1000, 2) r(i)",
		         "table v");
		// A DATE and a DECIMAL(7,2) key: a day of 2000 per row, prices from -99.75 to its type's greatest value.
		ExpectOk(setup,
		         "CREATE TABLE kd AS SELECT DATE '2000-01-01' + i::INTEGER AS d, "
		         "(CASE WHEN i = 365 THEN 99999.99 ELSE i * 0.25 - 99.75 END)::DECIMAL(7,2) AS p, "
		         "'g' || (i % 3)::VARCHAR AS g FROM range(366) r(i)",
		         "table kd");
	}

	// ---- An average split over an exact type is the double one node computes, whichever form DuckDB gives it there.
	// One node keeps a grouped average native unless DuckDB rewrites it to SUM(x) / COUNT(x) (no group; a SUM(x) or
	// COUNT(x) beside it; or x with no NULL beside a count or average whose argument has none). Native, it divides
	// the exact sum once, in double for a 16-bit argument and in long double for a 32- or 64-bit one; the rewritten
	// form casts the sum to DOUBLE first. Three 1.41s give 1.41 native and 1.4100000000000001 rewritten.
	{
		duckdb::Connection setup(node.db);
		ExpectOk(setup,
		         "CREATE TABLE av AS SELECT i::BIGINT AS k, 'g' || (i % 3)::VARCHAR AS g, 1.41::DECIMAL(15,2) AS x, "
		         "1.41::DECIMAL(4,2) AS s, 1.41::DECIMAL(9,2) AS m, (i % 7)::INTEGER AS n, (i % 5)::TINYINT AS t, "
		         "1.41::DECIMAL(38,2) AS big, (i * 3)::HUGEINT AS h FROM range(9) r(i)",
		         "table av");
		ExpectOk(setup, "CREATE TABLE avn AS SELECT * FROM av UNION ALL SELECT 99, 'gz', NULL, NULL, NULL, NULL, NULL, "
		                "NULL, NULL",
		         "table avn, a NULL in a group of its own");
	}
	auto split_av = [](const Planned &p) {
		return SplitInTwo(p, p.Of("aggregate")[0], 3, Cut(p.Get("av"), "k", {3, 6}));
	};
	auto split_avn = [](const Planned &p) {
		return SplitInTwo(p, p.Of("aggregate")[0], 3, Cut(p.Get("avn"), "k", {3, 6}));
	};
	for (auto &c : std::vector<std::vector<std::string>> {{"DECIMAL(15,2)", "x"},
	                                                      {"DECIMAL(4,2)", "s"},
	                                                      {"DECIMAL(9,2)", "m"},
	                                                      {"DECIMAL(38,2)", "big"},
	                                                      {"INTEGER", "n"},
	                                                      {"TINYINT", "t"},
	                                                      {"HUGEINT", "h"}}) {
		ComposesExactly(node, "a lone grouped average of a " + c[0],
		                "SELECT g, avg(" + c[1] + ") AS a FROM av GROUP BY g", split_av, false);
	}
	ComposesExactly(node, "a HAVING on a split average", "SELECT g FROM av GROUP BY g HAVING avg(x) = 1.41", split_av,
	                false);
	ComposesExactly(node, "an average beside count(*), no NULL (rewritten on one node)",
	                "SELECT g, avg(x) AS a, count(*) AS c FROM av GROUP BY g", split_av, false);
	ComposesExactly(node, "an average beside count(*), a NULL in another group (native on one node)",
	                "SELECT g, avg(x) AS a, count(*) AS c FROM avn GROUP BY g", split_avn, false);
	ComposesExactly(node, "an average beside a sum of its argument",
	                "SELECT g, avg(x) AS a, sum(x) AS t FROM av GROUP BY g", split_av, false);
	ComposesExactly(node, "an average with no group", "SELECT avg(x) AS a FROM av", split_av, false);
	ComposesExactly(node, "a sum of a DECIMAL(38,2) and of a HUGEINT",
	                "SELECT g, sum(big) AS b, sum(h) AS c FROM av GROUP BY g", split_av, false);

	// A whole aggregate's task plans SQL written after the optimizers, which can prove an argument holds no NULL where
	// the statement did not: a cut's range on it, a filter the optimizer derived from a join on it. A native average
	// stays native there all the same, so a HAVING on it keeps the group one node keeps.
	{
		duckdb::Connection setup(node.db);
		ExpectOk(setup, "CREATE TABLE aw AS SELECT 1.41::DECIMAL(15,2) AS y", "table aw");
		ExpectOk(setup, "CREATE TABLE a3 AS SELECT * FROM avn WHERE k < 3 OR k = 99",
		         "table a3, three 1.41s and a NULL");
	}
	ComposesExactly(
	    node, "a HAVING on a whole average in tasks cut on its argument",
	    "SELECT x, count(*) AS c FROM a3 GROUP BY x HAVING avg(x) = 1.41",
	    [](const Planned &p) {
		    return WholeUnderGather(p, p.Of("aggregate")[0], 3,
		                            {CutText(p.Get("a3"), "x", "DECIMAL(15,2)", {"1.00", "2.00"})});
	    },
	    false);
	ComposesExactly(
	    node, "a whole average of a join's key, filtered through the join",
	    "SELECT a.g, avg(a.x) AS m, count(*) AS c FROM avn a JOIN aw ON a.x = aw.y WHERE aw.y > 1.00 GROUP BY a.g",
	    [](const Planned &p) {
		    return WholeUnderGather(p, p.Of("aggregate")[0], 1, {Whole(p.Get("avn")), Whole(p.Get("aw"))});
	    },
	    false);
	auto whole_avn = [](const Planned &p) {
		return WholeUnderGather(p, p.Of("aggregate")[0], 1, {Whole(p.Get("avn"))});
	};
	for (auto &c : std::vector<std::vector<std::string>> {{"DECIMAL(15,2)", "x"},
	                                                      {"DECIMAL(4,2)", "s"},
	                                                      {"DECIMAL(9,2)", "m"},
	                                                      {"DECIMAL(38,2)", "big"},
	                                                      {"INTEGER", "n"},
	                                                      {"TINYINT", "t"},
	                                                      {"HUGEINT", "h"}}) {
		ComposesExactly(node, "a whole average of a " + c[0] + " beside count(*)",
		                "SELECT g, avg(" + c[1] + ") AS a, count(*) AS c FROM avn GROUP BY g", whole_avn, false);
	}
	ComposesExactly(
	    node, "a whole aggregate's other calls beside its averages",
	    "SELECT x, avg(x) FILTER (WHERE k > 0) AS f, avg(DISTINCT x) AS d, min(g) AS mn, string_agg(g, ',' ORDER BY k) "
	    "AS s, count(*) AS c FROM a3 GROUP BY x",
	    [](const Planned &p) {
		    return WholeUnderGather(p, p.Of("aggregate")[0], 3,
		                            {CutText(p.Get("a3"), "x", "DECIMAL(15,2)", {"1.00", "2.00"})});
	    },
	    false);
	// A grouping-sets aggregate runs whole (Search.rolledUp): with a native average, the writer's own SQL renders
	// its sets and its GROUPING() calls; without one, DuckDB's exporter does.
	ComposesExactly(node, "a whole rollup holding a native average and GROUPING()",
	                "SELECT g, k % 2 AS p, avg(n) AS a, count(*) AS c, GROUPING(g, k % 2) AS gr FROM avn "
	                "GROUP BY ROLLUP (g, k % 2)",
	                whole_avn, false);
	ComposesExactly(node, "a whole cube holding a native average of a DECIMAL",
	                "SELECT g, k % 2 AS p, avg(x) AS a FROM avn GROUP BY CUBE (g, k % 2)", whole_avn, false);
	Composes(node, "whole grouping sets with no average",
	         "SELECT g, k % 3 AS p, count(*) AS c, GROUPING(k % 3) AS gr FROM avn GROUP BY GROUPING SETS ((g), (k % 3), ())",
	         whole_avn, false);
	// Split at the finest grouping: each task's partial groups by every group, the gathered final makes the sets.
	ComposesExactly(node, "a split rollup holding a native average and GROUPING()",
	                "SELECT g, k % 2 AS p, avg(n) AS a, count(*) AS c, GROUPING(g, k % 2) AS gr FROM avn "
	                "GROUP BY ROLLUP (g, k % 2)",
	                split_avn, false);
	ComposesExactly(node, "a split cube of DECIMAL sums and extremes",
	                "SELECT g, k % 2 AS p, sum(x) AS s, min(x) AS lo, max(x) AS hi FROM avn GROUP BY CUBE (g, k % 2)",
	                split_avn, false);
	ComposesExactly(node, "a split rollup over no rows answers its grand total",
	                "SELECT g, count(*) AS c, sum(n) AS s, GROUPING(g) AS gr FROM avn WHERE k < 0 GROUP BY ROLLUP (g)",
	                split_avn, false);
	Refused(
	    node, "a split grouping-sets aggregate hashed into its final", "SELECT g, count(*) AS c FROM avn GROUP BY ROLLUP (g)",
	    [](const Planned &p) {
		    return SplitHashed(p, p.Of("aggregate")[0], Cut(p.Get("avn"), "k", {3, 6}), "VARCHAR");
	    },
	    "a split grouping-sets aggregate that does not gather");
	// Whole in a stage of several tasks, a grouping-sets aggregate needs every row under it in every task: over a
	// table each task reads whole (the planner's replicated input) it composes, each task's sets joined to its own
	// range of the cut side; over rows the tasks split it is refused, whichever renders it (the writer's own SQL for a
	// native average, DuckDB's exporter otherwise) and whether a cut or a hash exchange splits them.
	Composes(node, "a whole rollup read whole in every task of a cut join",
	         "SELECT r.p, r.gr, sum(r.c) AS s, count(*) AS n FROM t JOIN (SELECT k % 5 AS p, count(*) AS c, "
	         "GROUPING(k % 5) AS gr FROM avn GROUP BY ROLLUP (k % 5)) r ON t.k % 6 = COALESCE(r.p, 5) GROUP BY r.p, r.gr",
	         [](const Planned &p) {
		         return WholeUnderGather(p, p.Of("comparison_join")[0], 3,
		                                 {Cut(p.Get("t"), "k", {300, 700}), Whole(p.Get("avn"))});
	         },
	         false);
	auto whole_rollup_cut = [](const Planned &p) {
		return WholeUnderGather(p, p.Of("aggregate")[0], 3, {Cut(p.Get("avn"), "k", {3, 6})});
	};
	Refused(node, "a whole rollup over a cut read", "SELECT g, count(*) AS c FROM avn GROUP BY ROLLUP (g)",
	        whole_rollup_cut, "a whole grouping-sets aggregate over rows its tasks split");
	Refused(node, "a whole rollup holding a native average over a cut read",
	        "SELECT g, avg(n) AS a, GROUPING(g) AS gr FROM avn GROUP BY ROLLUP (g)", whole_rollup_cut,
	        "a whole grouping-sets aggregate over rows its tasks split");
	Refused(
	    node, "a whole rollup over a hash exchange's partitions",
	    "SELECT g, count(*) AS c FROM avn GROUP BY ROLLUP (g) ORDER BY g",
	    [](const Planned &p) { return HashedUnder(p, p.Of("aggregate")[0], "g", "VARCHAR", "avn", "k"); },
	    "a whole grouping-sets aggregate over rows its tasks split");

	// A node whose trusted init SQL turned DuckDB's rewrite off keeps every average native, even one with no group.
	{
		duckdb::Connection setup(node.db);
		ExpectOk(setup, "SET GLOBAL disabled_optimizers = 'aggregate_function_rewriter'", "the rewrite off");
	}
	ComposesExactly(node, "an average with no group, the rewrite off", "SELECT avg(x) AS a FROM av WHERE k < 3",
	                split_av, false);
	{
		duckdb::Connection setup(node.db);
		ExpectOk(setup, "RESET GLOBAL disabled_optimizers", "the rewrite back on");
	}

	// An aggregate split around a gather: three tasks each cut on k aggregate their range, one task regroups.
	Composes(
	    node, "an aggregate split around a gather",
	    "SELECT g, sum(v) AS s, avg(d) AS a, count(*) AS c, min(k) AS mn, max(n) AS mx, count(n) AS cn FROM t "
	    "GROUP BY g",
	    [](const Planned &p) {
		    auto get = p.Of("get")[0];
		    auto aggregate = p.Of("aggregate")[0];
		    StageSpec scan {aggregate, 3, p.Under(aggregate, {}), {{aggregate, "partial"}}, {Cut(get, "k", {300, 700})},
		                    {}, {0}};
		    StageSpec last {p.root, 1, p.Under(p.root, {{aggregate, 0}}), {{aggregate, "final"}}, {}, {{0, aggregate, 0}},
		                    {}};
		    return GraphJson({scan, last}, {{"gather", 0, {}, 1, {1}}});
	    },
	    false);

	// An aggregate split around a hash exchange on its group, then ordered in the final stage.
	Composes(
	    node, "an aggregate split around a hash exchange",
	    "SELECT g, sum(v) AS s, avg(k) AS a, count(*) AS c, bool_and(k > 3) AS b, any_value(5) AS x FROM t "
	    "GROUP BY g ORDER BY g",
	    [](const Planned &p) {
		    auto aggregate = p.Of("aggregate")[0];
		    auto order = p.Of("order")[0];
		    auto top = p.Op(order).children[0];
		    StageSpec scan {aggregate, 3, p.Under(aggregate, {}), {{aggregate, "partial"}},
		                    {Cut(p.Get("t"), "k", {100, 900})}, {}, {0}};
		    StageSpec middle {top, 2, p.Under(top, {{aggregate, 0}}), {{aggregate, "final"}}, {}, {{0, aggregate, 0}},
		                      {1}};
		    StageSpec last {p.root, 1, p.Under(p.root, {{order, 0}}), {}, {}, {{1, order, 0}}, {}};
		    return GraphJson({scan, middle, last}, {{"hash", 0, {{p.Op(aggregate).output[0], "VARCHAR"}}, 2, {1}},
		                                            {"gather", 1, {}, 1, {2}}});
	    },
	    true);

	// An aggregate with no group: every partial answers one row, even over an empty range.
	Composes(
	    node, "an aggregate with no group", "SELECT count(*) AS c, sum(v) AS s, min(d) AS m FROM t WHERE k < 400",
	    [](const Planned &p) { return SplitInTwo(p, p.Of("aggregate")[0], 3, Cut(p.Get("t"), "k", {500, 800})); },
	    false);

	// A FILTER stays in the partial half, so each task folds only the rows it keeps, and the final merges the
	// partials as usual: a task keeping none of a group's rows answers NULL (a count 0), which the final skips.
	Composes(
	    node, "split aggregates with a FILTER",
	    "SELECT g, sum(v) FILTER (WHERE k % 3 = 0) AS s, count(n) FILTER (WHERE k > 100) AS cn, count(*) FILTER "
	    "(WHERE k < 250) AS c, count(*) FILTER (WHERE k > 5000) AS none, min(k) FILTER (WHERE k > 50) AS mn, max(n) "
	    "FILTER (WHERE k < 250) AS mx, avg(d) FILTER (WHERE k % 2 = 0) AS a, bool_or(k > 990) FILTER (WHERE k % 5 = 0) "
	    "AS b, bool_and(k > 3) FILTER (WHERE k > 600) AS ba, any_value(g) FILTER (WHERE k > 10) AS x, sum(v) FILTER "
	    "(WHERE k > 5000) AS nothing FROM t GROUP BY g ORDER BY g",
	    [](const Planned &p) { return SplitInTwo(p, p.Of("aggregate")[0], 3, Cut(p.Get("t"), "k", {300, 700})); },
	    true);
	// A DISTINCT or an ORDER BY that cannot change an aggregate's value is dropped by DuckDB's own rewriter (the
	// facts run it): the call splits as the plain one.
	Composes(
	    node, "split aggregates whose DISTINCT or ORDER BY DuckDB drops",
	    "SELECT g, min(DISTINCT v) AS mn, max(n ORDER BY k DESC) AS mx, bool_and(DISTINCT k > 3) AS b, "
	    "any_value(DISTINCT g) AS x FROM t GROUP BY g ORDER BY g",
	    [](const Planned &p) { return SplitInTwo(p, p.Of("aggregate")[0], 3, Cut(p.Get("t"), "k", {300, 700})); },
	    true);

	// A top-n and a limit split: each task keeps limit + offset rows, the final applies the offset.
	Composes(
	    node, "a top-n split", "SELECT k, v FROM t ORDER BY v DESC, k LIMIT 7 OFFSET 2",
	    [](const Planned &p) { return SplitInTwo(p, p.Of("top_n")[0], 3, Cut(p.Get("t"), "k", {300, 700})); }, true);
	Composes(
	    node, "a limit split", "SELECT count(*) AS c FROM (SELECT k FROM t LIMIT 5 OFFSET 3) s",
	    [](const Planned &p) { return SplitInTwo(p, p.Of("limit")[0], 3, Cut(p.Get("t"), "k", {300, 700})); }, false);

	// count(DISTINCT n): hashed on n, counted per partition, the counts summed. A cast argument is hashed as the
	// type it is cast to.
	auto count_distinct = [](const std::string &key, const std::string &key_type) {
		return [key, key_type](const Planned &p) {
			auto aggregate = p.Of("aggregate")[0];
			auto child = p.Op(aggregate).children[0];
			StageSpec scan {child, 3, p.Under(child, {}), {}, {Cut(p.Get("t"), "k", {300, 700})}, {}, {0}};
			StageSpec count {aggregate, 2, {aggregate}, {{aggregate, "partial"}}, {}, {{0, aggregate, 0}}, {1}};
			StageSpec last {p.root, 1, p.Under(p.root, {{aggregate, 0}}), {{aggregate, "final"}}, {},
			                {{1, aggregate, 0}}, {}};
			return GraphJson({scan, count, last},
			                 {{"hash", 0, {{p.Column(child, key), key_type}}, 2, {1}}, {"gather", 1, {}, 1, {2}}});
		};
	};
	Composes(node, "a count of distinct values", "SELECT count(DISTINCT n) AS c FROM t", count_distinct("n", "BIGINT"),
	         false);
	Composes(node, "a count of distinct values cast", "SELECT count(DISTINCT CAST(n AS VARCHAR)) AS c FROM t",
	         count_distinct("n", "VARCHAR"), false);

	// A cut on a column holding NULLs: the first range reads them too.
	Composes(
	    node, "a cut on a column holding NULLs",
	    "SELECT count(*) AS c, sum(v) AS s, count(n) AS cn, sum(n) AS sn FROM t",
	    [](const Planned &p) { return SplitInTwo(p, p.Of("aggregate")[0], 3, Cut(p.Get("t"), "n", {4, 9})); }, false);

	// Joins: the small side read once and broadcast; or both sides hashed on the key.
	auto join_sql = "SELECT t.g, count(*) AS c, sum(u.k) AS s, sum(t.v) AS sv FROM t JOIN u ON t.k = u.k "
	                "GROUP BY t.g ORDER BY 1";
	Composes(
	    node, "a broadcast join", join_sql,
	    [](const Planned &p) { return Broadcast(p, p.Of("comparison_join")[0], "u", "t", p.Of("aggregate")[0]); },
	    true);
	// Both sides hashed on the key; `swapped` feeds each side's exchange into the other side's slot.
	auto hash_join = [](const Planned &p, bool swapped) {
		auto join = p.Of("comparison_join")[0];
		auto aggregate = p.Of("aggregate")[0];
		auto t_slot = p.SlotOf(join, p.Get("t"));
		auto u_slot = 1 - t_slot;
		auto t_side = p.Op(join).children[static_cast<size_t>(t_slot)];
		auto u_side = p.Op(join).children[static_cast<size_t>(u_slot)];
		StageSpec left {t_side, 3, p.Under(t_side, {}), {}, {Cut(p.Get("t"), "k", {300, 700})}, {}, {0}};
		StageSpec right {u_side, 1, p.Under(u_side, {}), {}, {Whole(p.Get("u"))}, {}, {1}};
		StageSpec joined {aggregate, 2, p.Under(aggregate, {{join, 0}, {join, 1}}), {{aggregate, "partial"}}, {},
		                  {{0, join, swapped ? u_slot : t_slot}, {1, join, swapped ? t_slot : u_slot}}, {2}};
		StageSpec last {p.root, 1, p.Under(p.root, {{aggregate, 0}}), {{aggregate, "final"}}, {}, {{2, aggregate, 0}},
		                {}};
		return GraphJson({left, right, joined, last}, {{"hash", 0, {{p.Column(t_side, "k"), "BIGINT"}}, 2, {2}},
		                                               {"hash", 1, {{p.Column(u_side, "k"), "BIGINT"}}, 2, {2}},
		                                               {"gather", 2, {}, 1, {3}}});
	};
	Composes(node, "a hash join", join_sql, [hash_join](const Planned &p) { return hash_join(p, false); }, true);

	// A join on two pairs repeating a column (DuckDB keeps both conditions): t hashed on [k, k], v on [a, b], as
	// Search.join's hashedBoth hashes them; matching rows hash alike.
	Composes(
	    node, "a hash join on a repeated key",
	    "SELECT t.g, count(*) AS c, sum(v.a) AS s FROM t JOIN v ON t.k = v.a AND t.k = v.b GROUP BY t.g ORDER BY 1",
	    [](const Planned &p) {
		    auto join = p.Of("comparison_join")[0];
		    auto aggregate = p.Of("aggregate")[0];
		    auto t_slot = p.SlotOf(join, p.Get("t"));
		    auto v_slot = 1 - t_slot;
		    auto t_side = p.Op(join).children[static_cast<size_t>(t_slot)];
		    auto v_side = p.Op(join).children[static_cast<size_t>(v_slot)];
		    auto k = p.Column(t_side, "k");
		    auto a = p.Column(v_side, "a");
		    auto b = p.Column(v_side, "b");
		    StageSpec left {t_side, 3, p.Under(t_side, {}), {}, {Cut(p.Get("t"), "k", {300, 700})}, {}, {0}};
		    StageSpec right {v_side, 1, p.Under(v_side, {}), {}, {Whole(p.Get("v"))}, {}, {1}};
		    StageSpec joined {aggregate, 2, p.Under(aggregate, {{join, 0}, {join, 1}}), {{aggregate, "partial"}}, {},
		                      {{0, join, t_slot}, {1, join, v_slot}}, {2}};
		    StageSpec last {p.root, 1, p.Under(p.root, {{aggregate, 0}}), {{aggregate, "final"}}, {},
		                    {{2, aggregate, 0}}, {}};
		    return GraphJson({left, right, joined, last},
		                     {{"hash", 0, {{k, "BIGINT"}, {k, "BIGINT"}}, 2, {2}},
		                      {"hash", 1, {{a, "BIGINT"}, {b, "BIGINT"}}, 2, {2}},
		                      {"gather", 2, {}, 1, {3}}});
	    },
	    true);
	// t stays in its cut ranges on k; u is moved by range into them on its own k (Search.join's range move). u's k are
	// the multiples of 3, so the bounds 300 and 699 are values u and t both hold: the cut read and the CASE must
	// place a key equal to a bound in the same task.
	auto range_join = [](const Planned &p, const std::string &key_type) {
		auto join = p.Of("comparison_join")[0];
		auto aggregate = p.Of("aggregate")[0];
		auto t_slot = p.SlotOf(join, p.Get("t"));
		auto u_slot = 1 - t_slot;
		auto u_side = p.Op(join).children[static_cast<size_t>(u_slot)];
		StageSpec right {u_side, 1, p.Under(u_side, {}), {}, {Whole(p.Get("u"))}, {}, {0}};
		StageSpec joined {aggregate, 3, p.Under(aggregate, {{join, u_slot}}), {{aggregate, "partial"}},
		                  {Cut(p.Get("t"), "k", {300, 699})}, {{0, join, u_slot}}, {1}};
		StageSpec last {p.root, 1, p.Under(p.root, {{aggregate, 0}}), {{aggregate, "final"}}, {}, {{1, aggregate, 0}},
		                {}};
		ExchangeSpec moved {"range", 0, {{p.Column(u_side, "k"), key_type}}, 3, {1},
		                    RangeCutText("BIGINT", {"300", "699"})};
		return GraphJson({right, joined, last}, {moved, {"gather", 1, {}, 1, {2}}});
	};
	Composes(node, "a range join", join_sql, [range_join](const Planned &p) { return range_join(p, "BIGINT"); }, true);
	Refused(node, "a range exchange keyed on another type than its cut's", join_sql,
	        [range_join](const Planned &p) { return range_join(p, "INTEGER"); },
	        "bad stage graph: a range exchange's key not of its cut's type");

	// A LEFT join whose preserved side is moved by range on a key holding NULLs: each of its rows, the NULL-keyed ones
	// included, lands in exactly one task (the NULLs in task 0), so every unmatched row is kept once. t's n holds 0 to
	// 12 and NULLs, u's k holds 9 but not 4: the bound 9 matches on both sides, the bound 4 only on t's.
	Composes(
	    node, "a left join whose preserved side moves by range with NULL keys",
	    "SELECT count(*) AS c, count(u.k) AS m, sum(t.v) AS s FROM t LEFT JOIN u ON t.n = u.k",
	    [](const Planned &p) {
		    auto join = p.Of("comparison_join")[0];
		    auto aggregate = p.Of("aggregate")[0];
		    auto t_slot = p.SlotOf(join, p.Get("t"));
		    auto t_side = p.Op(join).children[static_cast<size_t>(t_slot)];
		    StageSpec left {t_side, 1, p.Under(t_side, {}), {}, {Whole(p.Get("t"))}, {}, {0}};
		    StageSpec joined {aggregate, 3, p.Under(aggregate, {{join, t_slot}}), {{aggregate, "partial"}},
		                      {Cut(p.Get("u"), "k", {4, 9})}, {{0, join, t_slot}}, {1}};
		    StageSpec last {p.root, 1, p.Under(p.root, {{aggregate, 0}}), {{aggregate, "final"}}, {},
		                    {{1, aggregate, 0}}, {}};
		    ExchangeSpec moved {"range", 0, {{p.Column(t_side, "n"), "BIGINT"}}, 3, {1},
		                        RangeCutText("BIGINT", {"4", "9"})};
		    return GraphJson({left, joined, last}, {moved, {"gather", 1, {}, 1, {2}}});
	    },
	    false);
	Composes(
	    node, "a semi join", "SELECT count(*) AS c, sum(v) AS s FROM t WHERE k IN (SELECT k FROM u WHERE k > 100)",
	    [](const Planned &p) { return Broadcast(p, p.Of("comparison_join")[0], "u", "t", p.Of("aggregate")[0]); },
	    false);
	Composes(
	    node, "a null-aware anti join",
	    "SELECT count(*) AS c FROM t WHERE n NOT IN (SELECT k % 7 FROM u WHERE k > 600)",
	    [](const Planned &p) { return Broadcast(p, p.Of("comparison_join")[0], "u", "t", p.Of("aggregate")[0]); },
	    false);

	// A set operation of three inputs, each its own stage, read at slots 0, 1 and 2. `misplaced` lists the second
	// input's get in the first input's stage, which never reaches it.
	auto union_sql = "SELECT g, count(*) AS c, sum(k) AS s FROM (SELECT g, k FROM t WHERE k < 100 UNION ALL SELECT g, k "
	                 "FROM t WHERE k BETWEEN 100 AND 499 UNION ALL SELECT g, k FROM t WHERE k >= 900) s GROUP BY g "
	                 "ORDER BY g";
	auto union_graph = [](const Planned &p, bool misplaced) {
		auto set = p.Of("set_operation")[0];
		auto &children = p.Op(set).children;
		std::vector<StageSpec> stages;
		std::vector<ExchangeSpec> exchanges;
		StageSpec last {p.root, 1, {}, {}, {}, {}, {}};
		std::set<std::pair<int64_t, int64_t>> cut;
		for (size_t slot = 0; slot < children.size(); slot++) {
			auto get = p.Under(children[slot], {}).front();
			auto tasks = slot == 1 ? 2 : 1;
			stages.push_back({children[slot], tasks, p.Under(children[slot], {}), {},
			                  {tasks == 2 ? Cut(get, "k", {300}) : Whole(get)}, {}, {static_cast<int64_t>(slot)}});
			exchanges.push_back({"gather", static_cast<int64_t>(slot), {}, 1, {static_cast<int64_t>(children.size())}});
			last.inputs.push_back({static_cast<int64_t>(slot), set, static_cast<int64_t>(slot)});
			cut.insert({set, static_cast<int64_t>(slot)});
		}
		if (misplaced) {
			auto get = p.Under(children[1], {}).front();
			stages[0].ops.push_back(get);
			stages[0].reads.push_back(Whole(get));
			stages[1].ops = {children[1]};
			stages[1].reads = {};
			// One task: a stage of two with no cut read is refused before any stage renders.
			stages[1].tasks = 1;
		}
		last.ops = p.Under(p.root, cut);
		stages.push_back(last);
		return GraphJson(stages, exchanges);
	};
	Composes(node, "a union of three inputs", union_sql,
	         [union_graph](const Planned &p) { return union_graph(p, false); }, true);

	// A TIMESTAMPTZ key or cut is written `TIMESTAMPTZ` by the planner and `TIMESTAMP WITH TIME ZONE` by DuckDB: the
	// statement carries DuckDB's own text, which a hash key's producer and consumer both render.
	Composes(
	    node, "a cut on a timestamptz column", "SELECT count(*) AS c, min(ts) AS lo, max(ts) AS hi, sum(k) AS s FROM tzt",
	    [](const Planned &p) {
		    auto aggregate = p.Of("aggregate")[0];
		    return SplitInTwo(p, aggregate, 3, CutText(p.Get("tzt"), "ts", "TIMESTAMPTZ",
		                                              {"2024-01-02 00:00:00+00", "2024-01-03 00:00:00+00"}));
	    },
	    false);
	{
		duckdb::Connection planner(node.db);
		auto rendered = Render(planner, "SELECT count(*) AS c FROM tzt", [](const Planned &p) {
			return SplitInTwo(p, p.Of("aggregate")[0], 3,
			                  CutText(p.Get("tzt"), "ts", "TIMESTAMPTZ", {"2024-01-02 00:00:00+00", "2024-01-03 00:00:00+00"}));
		});
		Expect(rendered.error.empty(), "the timestamptz cut renders (" + rendered.error + ")");
		for (auto &task : rendered.tasks) {
			if (task.stage == 0) {
				Expect(task.sql.find("AS TIMESTAMP WITH TIME ZONE)") != std::string::npos &&
				           task.sql.find("AS TIMESTAMPTZ") == std::string::npos,
				       "the timestamptz cut's task carries DuckDB's own type text: " + task.sql);
			}
		}
	}
	Composes(
	    node, "a hash key typed timestamptz", "SELECT ts, count(*) AS c, sum(k) AS s FROM tzt GROUP BY ts ORDER BY ts",
	    [](const Planned &p) { return HashedUnder(p, p.Of("aggregate")[0], "ts", "TIMESTAMPTZ", "tzt"); }, true);
	// A spelling DuckDB parses to the column's type reads, and the statement carries the parsed type's text.
	Composes(
	    node, "a hash key typed in lower case", "SELECT g, count(*) AS c FROM t GROUP BY g ORDER BY g",
	    [](const Planned &p) { return HashedUnder(p, p.Of("aggregate")[0], "g", "varchar"); }, true);

	// A window over a hash exchange on its partition, and a distinct over a hash exchange on its first column.
	Composes(
	    node, "a window",
	    "SELECT k, g, row_number() OVER (PARTITION BY g ORDER BY k) AS rn, sum(v) OVER (PARTITION BY g) AS sv FROM t "
	    "ORDER BY k",
	    [](const Planned &p) { return HashedUnder(p, p.Of("window")[0], "g", "VARCHAR"); }, true);
	Composes(
	    node, "a distinct", "SELECT DISTINCT g, n % 3 AS m FROM t ORDER BY 1, 2",
	    [](const Planned &p) {
		    auto distinct = p.Of("distinct")[0];
		    auto child = p.Op(distinct).children[0];
		    auto order = p.Of("order")[0];
		    auto top = p.Op(order).children[0];
		    StageSpec scan {child, 3, p.Under(child, {}), {}, {Cut(p.Get("t"), "k", {250, 500})}, {}, {0}};
		    StageSpec middle {top, 2, p.Under(top, {{distinct, 0}}), {}, {}, {{0, distinct, 0}}, {1}};
		    StageSpec last {p.root, 1, p.Under(p.root, {{order, 0}}), {}, {}, {{1, order, 0}}, {}};
		    return GraphJson({scan, middle, last}, {{"hash", 0, {{p.Op(child).output[0], "VARCHAR"}}, 2, {1}},
		                                            {"gather", 1, {}, 1, {2}}});
	    },
	    true);

	// A materialized CTE read twice: its definition is a stage of its own, feeding one exchange read at two
	// inputs, or two exchanges, one per reference.
	auto cte_sql = "WITH c AS MATERIALIZED (SELECT g, sum(v) AS s FROM t GROUP BY g) SELECT a.g, a.s, b.s AS s2 "
	               "FROM c a JOIN c b ON a.g = b.g ORDER BY 1";
	// `stray` adds an input at a slot the final stage's root does not have.
	auto cte_graph = [](const Planned &p, bool two, bool stray) {
		auto cte = p.Of("materialized_cte")[0];
		auto definition = p.Op(cte).children[0];
		auto refs = p.Of("cte_ref");
		StageSpec once {definition, 1, p.Under(definition, {}), {}, {Whole(p.Get("t"))}, {}, {0}};
		if (two) {
			once.outputs.push_back(1);
		}
		// A materialized_cte is in no stage: at the plan's root, the final stage's root is its body.
		auto root = p.root == cte ? p.Op(cte).children[1] : p.root;
		StageSpec last {root, 1, p.Under(root, {}), {}, {}, {{0, refs[0], 0}, {two ? 1 : 0, refs[1], 0}}, {}};
		if (stray) {
			last.inputs.push_back({0, root, 9});
		}
		std::vector<ExchangeSpec> exchanges {{"gather", 0, {}, 1, {1}}};
		if (two) {
			exchanges.push_back({"gather", 0, {}, 1, {1}});
		}
		return GraphJson({once, last}, exchanges);
	};
	for (auto two : {false, true}) {
		Composes(node, two ? "a CTE through two exchanges" : "a CTE through one exchange read twice", cte_sql,
		         [cte_graph, two](const Planned &p) { return cte_graph(p, two, false); }, true);
	}

	// Shared scans: the cover is a stage of its own feeding one gather; the final stage runs the statement with every
	// consumer replaced by its compensation, each reading the gather at its reference.
	auto shared_graph = [](const Planned &p) {
		auto &share = p.shares.at(0);
		StageSpec cover {share.cover, 1, p.Under(share.cover, {}), {}, {Whole(p.GetUnder(share.cover, "t"))}, {}, {0}};
		std::vector<std::vector<int64_t>> inputs;
		for (auto &consumer : share.consumers) {
			inputs.push_back({0, p.RefUnder(consumer.replacement), 0});
		}
		StageSpec last {p.root, 1, p.UnderShared(p.root, share), {}, {}, inputs, {}};
		return GraphJson({cover, last}, {{"gather", 0, {}, 1, {1}}}, {share.id});
	};
	// The joins order on their unique group, so their rows are compared in order.
	for (auto &statement : std::vector<std::pair<std::string, bool>> {
	         {"SELECT (SELECT count(*) FROM t WHERE k < 100) AS a, (SELECT sum(v) FROM t WHERE k >= 300 AND k < 600) "
	          "AS b, (SELECT avg(v) FROM t WHERE g = 'g1') AS c",
	          false},
	         {"SELECT x.g, x.s, y.c FROM (SELECT g, sum(v) s FROM t WHERE k < 500 GROUP BY g) x JOIN (SELECT g, "
	          "count(*) c FROM t WHERE k > 700 GROUP BY g) y ON x.g = y.g ORDER BY 1",
	          true},
	         {"SELECT x.g, x.s, y.c FROM (SELECT g, sum(v) s FROM t WHERE k < 500 GROUP BY g) x FULL JOIN (SELECT g, "
	          "count(*) c FROM t WHERE k < 0 GROUP BY g) y ON x.g = y.g ORDER BY 1",
	          true},
	         {"SELECT k FROM t WHERE k < 10 UNION ALL SELECT k FROM t WHERE k > 990", false}}) {
		Composes(node, "shared: " + statement.first.substr(0, 48), statement.first, shared_graph, statement.second);
	}
	// Two shares taken at once: each cover a stage of its own, each feeding its own gather into the final stage.
	Composes(node, "two shares at once",
	         "SELECT (SELECT count(*) FROM t WHERE k < 100) AS a, (SELECT sum(v) FROM t WHERE k > 900) AS b, "
	         "(SELECT count(*) FROM u WHERE k < 50) AS c, (SELECT max(name) FROM u WHERE k > 600) AS d",
	         [](const Planned &p) {
		         Expect(p.shares.size() == 2, "two shares at once: the facts offer two shares");
		         std::vector<StageSpec> stages;
		         std::vector<ExchangeSpec> exchanges;
		         std::vector<std::vector<int64_t>> inputs;
		         std::map<int64_t, int64_t> swapped;
		         std::vector<int64_t> shared;
		         for (size_t s = 0; s < p.shares.size(); s++) {
			         auto &share = p.shares[s];
			         std::vector<std::string> reads;
			         for (auto id : p.Under(share.cover, {})) {
				         if (p.Op(id).type == "get") {
					         reads.push_back(Whole(id));
				         }
			         }
			         auto exchange = static_cast<int64_t>(s);
			         stages.push_back({share.cover, 1, p.Under(share.cover, {}), {}, reads, {}, {exchange}});
			         exchanges.push_back({"gather", exchange, {}, 1, {static_cast<int64_t>(p.shares.size())}});
			         for (auto &consumer : share.consumers) {
				         inputs.push_back({exchange, p.RefUnder(consumer.replacement), 0});
				         swapped[consumer.op] = consumer.replacement;
			         }
			         shared.push_back(share.id);
		         }
		         ShareSpec all;
		         for (auto &entry : swapped) {
			         all.consumers.push_back({entry.first, entry.second});
		         }
		         stages.push_back({p.root, 1, p.UnderShared(p.root, all), {}, {}, inputs, {}});
		         return GraphJson(stages, exchanges, shared);
	         },
	         false);
	// Facts that offer a share, run without it: the statement's own plan, in one stage over every get of plan A.
	auto unshared_sql = std::string("SELECT (SELECT count(*) FROM t WHERE k < 100) AS a, (SELECT count(*) FROM t WHERE "
	                                "k >= 900) AS b");
	Composes(node, "a share offered and not taken", unshared_sql,
	         [](const Planned &p) {
		         Expect(!p.shares.empty(), "a share offered and not taken: the facts offer a share");
		         auto below = p.Op(p.root).children.at(0);
		         std::vector<std::string> reads;
		         for (auto id : p.Under(below, {})) {
			         if (p.Op(id).type == "get") {
				         reads.push_back(Whole(id));
			         }
		         }
		         StageSpec scan {below, 1, p.Under(below, {}), {}, reads, {}, {0}};
		         StageSpec last {p.root, 1, p.Under(p.root, {{p.root, 0}}), {}, {}, {{0, p.root, 0}}, {}};
		         return GraphJson({scan, last}, {{"gather", 0, {}, 1, {1}}});
	         },
	         false);
	// A share the facts do not offer.
	Refused(node, "a share the facts do not offer", unshared_sql,
	        [shared_graph](const Planned &p) {
		        auto graph = shared_graph(p);
		        auto at = graph.find("\"shared\":[0]");
		        return graph.replace(at, std::string("\"shared\":[0]").size(), "\"shared\":[7]");
	        },
	        "QoD: bad stage graph: shared");

	// A share's blocks below the root of a materialized CTE's definition: the cover feeds the stage of the
	// definition, whose compensations read it, and that stage feeds the final one at the CTE's reference.
	auto in_definition_sql = std::string("WITH a AS MATERIALIZED (SELECT k FROM t WHERE k < 10 UNION ALL SELECT k "
	                                     "FROM t WHERE k > 990) SELECT * FROM a");
	Composes(node, "a share inside a CTE definition", in_definition_sql,
	         [](const Planned &p) {
		         Expect(p.shares.size() == 1, "a share inside a CTE definition: the facts offer one share");
		         auto &share = p.shares.at(0);
		         auto cte = p.Of("materialized_cte").at(0);
		         auto definition = p.Op(cte).children[0];
		         for (auto &consumer : share.consumers) {
			         auto under = p.Under(definition, {});
			         Expect(consumer.op != definition &&
			                    std::find(under.begin(), under.end(), consumer.op) != under.end(),
			                "a share inside a CTE definition: its blocks lie below the definition's root");
		         }
		         auto reads = std::vector<std::string> {Whole(p.GetUnder(share.cover, "t"))};
		         StageSpec cover {share.cover, 1, p.Under(share.cover, {}), {}, reads, {}, {0}};
		         std::vector<std::vector<int64_t>> inputs;
		         for (auto &consumer : share.consumers) {
			         inputs.push_back({0, p.RefUnder(consumer.replacement), 0});
		         }
		         StageSpec defined {definition, 1, p.UnderShared(definition, share), {}, {}, inputs, {1}};
		         auto root = p.root == cte ? p.Op(cte).children[1] : p.root;
		         std::vector<std::vector<int64_t>> refs;
		         for (auto id : p.Under(root, {})) {
			         if (p.Op(id).type == "cte_ref") {
				         refs.push_back({1, id, 0});
			         }
		         }
		         Expect(refs.size() == 1, "a share inside a CTE definition: the body reads the CTE once");
		         StageSpec last {root, 1, p.Under(root, {}), {}, {}, refs, {}};
		         return GraphJson({cover, defined, last}, {{"gather", 0, {}, 1, {1}}, {"gather", 1, {}, 1, {2}}},
		                          {share.id});
	         },
	         false);

	// A share's cover and compensations run only when the graph names the share. Each compensation a stage of its
	// own, feeding the final stage at its block's slot: that slot holds the compensation once the share is spliced.
	auto ungrouped_sql = std::string("SELECT (SELECT count(*) FROM t WHERE k < 100) AS a, (SELECT sum(v) FROM t "
	                                 "WHERE k >= 300 AND k < 600) AS b, (SELECT avg(v) FROM t WHERE g = 'g1') AS c");
	auto compensation_stages = [](const Planned &p, bool named) {
		auto &share = p.shares.at(0);
		StageSpec cover {share.cover, 1, p.Under(share.cover, {}), {}, {Whole(p.GetUnder(share.cover, "t"))}, {}, {0}};
		std::vector<StageSpec> stages {cover};
		std::vector<ExchangeSpec> exchanges;
		auto last_id = static_cast<int64_t>(share.consumers.size()) + 1;
		std::vector<int64_t> readers;
		std::set<std::pair<int64_t, int64_t>> slots;
		std::vector<std::vector<int64_t>> inputs;
		for (size_t c = 0; c < share.consumers.size(); c++) {
			auto &consumer = share.consumers[c];
			auto exchange = static_cast<int64_t>(c) + 1; // fed by stage c + 1, the compensation's
			readers.push_back(static_cast<int64_t>(c) + 1);
			stages.push_back({consumer.replacement, 1, p.Under(consumer.replacement, {}), {}, {},
			                  {{0, p.RefUnder(consumer.replacement), 0}}, {exchange}});
			for (auto &op : p.ops) {
				for (size_t slot = 0; slot < op.children.size(); slot++) {
					if (op.children[slot] == consumer.op) {
						slots.insert({op.id, static_cast<int64_t>(slot)});
						inputs.push_back({exchange, op.id, static_cast<int64_t>(slot)});
					}
				}
			}
		}
		exchanges.push_back({"gather", 0, {}, 1, readers});
		for (size_t c = 0; c < share.consumers.size(); c++) {
			exchanges.push_back({"gather", static_cast<int64_t>(c) + 1, {}, 1, {last_id}});
		}
		stages.push_back({p.root, 1, p.Under(p.root, slots), {}, {}, inputs, {}});
		return GraphJson(stages, exchanges, named ? std::vector<int64_t> {share.id} : std::vector<int64_t> {});
	};
	Composes(node, "a stage per compensation, the share named", ungrouped_sql,
	         [compensation_stages](const Planned &p) { return compensation_stages(p, true); }, false);
	Refused(node, "a stage per compensation, the share not named", ungrouped_sql,
	        [compensation_stages](const Planned &p) { return compensation_stages(p, false); },
	        "QoD: bad stage graph: an input from a stage rooted elsewhere");
	Refused(node, "the shared graph, the share not named", ungrouped_sql,
	        [shared_graph](const Planned &p) {
		        auto graph = shared_graph(p);
		        auto at = graph.find("\"shared\":[0]");
		        return graph.replace(at, std::string("\"shared\":[0]").size(), "\"shared\":[]");
	        },
	        "QoD: unrenderable: an operator outside its stage");
	// A share named with its cover left inline, in the final stage: no stage feeds its references.
	Refused(node, "a share named, its cover inline",
	        "SELECT (SELECT count(*) FROM t WHERE k < 100) AS a, (SELECT sum(v) FROM t WHERE k > 900) AS b, "
	        "(SELECT count(*) FROM u WHERE k < 50) AS c, (SELECT max(name) FROM u WHERE k > 600) AS d",
	        [](const Planned &p) {
		        Expect(p.shares.size() == 2, "a share named, its cover inline: the facts offer two shares");
		        auto reads_t = [&](int64_t cover) {
			        for (auto id : p.Under(cover, {})) {
				        if (p.Op(id).type == "get" &&
				            p.Op(id).json->Get("table", qod::JsonValue::Kind::STRING).string == "t") {
					        return true;
				        }
			        }
			        return false;
		        };
		        auto &inline_share = reads_t(p.shares.at(0).cover) ? p.shares.at(0) : p.shares.at(1);
		        auto &staged_share = reads_t(p.shares.at(0).cover) ? p.shares.at(1) : p.shares.at(0);
		        StageSpec cover {staged_share.cover, 1, p.Under(staged_share.cover, {}), {},
		                         {Whole(p.GetUnder(staged_share.cover, "u"))}, {}, {0}};
		        std::vector<std::vector<int64_t>> inputs;
		        ShareSpec all;
		        for (auto &consumer : staged_share.consumers) {
			        inputs.push_back({0, p.RefUnder(consumer.replacement), 0});
			        all.consumers.push_back(consumer);
		        }
		        for (auto &consumer : inline_share.consumers) {
			        all.consumers.push_back(consumer);
		        }
		        auto ops = p.UnderShared(p.root, all);
		        for (auto id : p.Under(inline_share.cover, {})) {
			        ops.push_back(id);
		        }
		        std::sort(ops.begin(), ops.end());
		        StageSpec last {p.root, 1, ops, {}, {}, inputs, {}};
		        std::vector<int64_t> shared {p.shares[0].id, p.shares[1].id};
		        std::sort(shared.begin(), shared.end());
		        return GraphJson({cover, last}, {{"gather", 0, {}, 1, {1}}}, shared);
	        },
	        "QoD: unrenderable: a cte_ref without its input");

	// A filter on zoned constants: planned under Asia/Tokyo, its tasks run on a session in America/New_York. The
	// facts plan folds the constants under the planning clock (the writer re-plans under it), and the stage clock
	// carries that clock to whatever a task evaluates as it runs.
	{
		duckdb::Connection setup(node.db);
		ExpectOk(setup,
		         "CREATE TABLE w AS SELECT TIMESTAMP '2024-01-01 00:00:00' + to_hours(i) AS ts, i::BIGINT AS k "
		         "FROM range(48) r(i)",
		         "table w");
		ExpectOk(setup,
		         "CREATE TABLE z AS SELECT TIMESTAMPTZ '2024-01-01 00:00:00+09' + to_hours(i) AS tz, i::BIGINT AS k "
		         "FROM range(24) r(i)",
		         "table z");
	}
	Composes(
	    node, "a zoned constant", "SELECT count(*) AS c, min(k) AS lo, max(k) AS hi FROM w WHERE "
	    "ts >= CAST(TIMESTAMPTZ '2024-01-01 05:00:00+00' AS TIMESTAMP) AND ts < CAST(now() AS TIMESTAMP)",
	    [](const Planned &p) { return SplitInTwo(p, p.Of("aggregate")[0], 2, Cut(p.Get("w"), "k", {24})); }, false,
	    "Asia/Tokyo");

	// What the renderer refuses, naming a class or a rule, never the statement.
	Refused(
	    node, "an aggregate that does not split", "SELECT string_agg(g, ',') AS s FROM t",
	    [](const Planned &p) { return SplitInTwo(p, p.Of("aggregate")[0], 3, Cut(p.Get("t"), "k", {300, 700})); },
	    "QoD: unrenderable: a split aggregate string_agg");
	// max(x, n) and min(x, n) answer the n largest or smallest as a list: a max or min of the partial lists keeps one
	// task's list, so only the one-argument overloads split.
	Refused(
	    node, "max(x, n) and min(x, n)", "SELECT g, max(v, 3) AS m, min(v, 2) AS n FROM t GROUP BY g ORDER BY g",
	    [](const Planned &p) { return SplitInTwo(p, p.Of("aggregate")[0], 3, Cut(p.Get("t"), "k", {300, 700})); },
	    "QoD: unrenderable: a split aggregate max");
	Refused(
	    node, "min(x, n)", "SELECT g, min(v, 2) AS n FROM t GROUP BY g ORDER BY g",
	    [](const Planned &p) { return SplitInTwo(p, p.Of("aggregate")[0], 3, Cut(p.Get("t"), "k", {300, 700})); },
	    "QoD: unrenderable: a split aggregate min");
	// A DISTINCT or an ORDER BY that DuckDB keeps (it changes the value) is not split.
	for (auto &c : std::vector<std::vector<std::string>> {
	         {"sum(DISTINCT v)", "SELECT g, sum(DISTINCT v) AS s FROM t GROUP BY g ORDER BY g", "sum"},
	         {"avg(DISTINCT k)", "SELECT g, avg(DISTINCT k) AS a FROM t GROUP BY g ORDER BY g", "avg"},
	         {"sum(d ORDER BY k)", "SELECT g, sum(d ORDER BY k) AS s FROM t GROUP BY g ORDER BY g", "sum"}}) {
		Refused(
		    node, c[0], c[1],
		    [](const Planned &p) { return SplitInTwo(p, p.Of("aggregate")[0], 3, Cut(p.Get("t"), "k", {300, 700})); },
		    "QoD: unrenderable: a split aggregate " + c[2]);
	}
	// EXPORT_STATE answers the aggregate's state, which no final half merges: DuckDB's exporter does not render the
	// call (a min or max, typed otherwise than its argument, is refused before it).
	Refused(
	    node, "an aggregate's exported state", "SELECT g, any_value(n) EXPORT_STATE AS x FROM t GROUP BY g ORDER BY g",
	    [](const Planned &p) { return SplitInTwo(p, p.Of("aggregate")[0], 3, Cut(p.Get("t"), "k", {300, 700})); },
	    "QoD: unrenderable");
	Refused(
	    node, "a partial window", "SELECT k, row_number() OVER (ORDER BY k) AS rn FROM t",
	    [](const Planned &p) { return SplitInTwo(p, p.Of("window")[0], 3, Cut(p.Get("t"), "k", {300, 700})); },
	    "QoD: unrenderable: a partial");
	Refused(
	    node, "a cut on a column the table lacks", "SELECT count(*) AS c FROM t",
	    [](const Planned &p) { return SplitInTwo(p, p.Of("aggregate")[0], 3, Cut(p.Get("t"), "zz", {300, 700})); },
	    "QoD: unrenderable: a cut column the table lacks");
	Refused(
	    node, "an exchange key outside its stage's columns", "SELECT DISTINCT g, n % 3 AS m FROM t ORDER BY 1, 2",
	    [](const Planned &p) {
		    auto distinct = p.Of("distinct")[0];
		    auto child = p.Op(distinct).children[0];
		    auto order = p.Of("order")[0];
		    auto top = p.Op(order).children[0];
		    StageSpec scan {child, 3, p.Under(child, {}), {}, {Cut(p.Get("t"), "k", {250, 500})}, {}, {0}};
		    StageSpec middle {top, 2, p.Under(top, {{distinct, 0}}), {}, {}, {{0, distinct, 0}}, {1}};
		    StageSpec last {p.root, 1, p.Under(p.root, {{order, 0}}), {}, {}, {{1, order, 0}}, {}};
		    // The hash key is the get's column, which the projection under the distinct does not pass on.
		    return GraphJson({scan, middle, last}, {{"hash", 0, {{p.Op(p.Get("t")).output[0], "VARCHAR"}}, 2, {1}},
		                                            {"gather", 1, {}, 1, {2}}});
	    },
	    "QoD: unrenderable: an exchange key outside its stage's columns");
	Refused(
	    node, "a final stage of two tasks", "SELECT count(*) AS c FROM t",
	    [](const Planned &p) {
		    auto aggregate = p.Of("aggregate")[0];
		    StageSpec scan {aggregate, 3, p.Under(aggregate, {}), {{aggregate, "partial"}},
		                    {Cut(p.Get("t"), "k", {300, 700})}, {}, {0}};
		    StageSpec last {p.root, 2, p.Under(p.root, {{aggregate, 0}}), {{aggregate, "final"}}, {}, {{0, aggregate, 0}},
		                    {}};
		    return GraphJson({scan, last}, {{"gather", 0, {}, 1, {1}}});
	    },
	    "bad stage graph: a final stage of one task feeding nothing");

	// The graph is read strictly: unknown and missing members, wrong kinds, bad ranges and repeats are refused, and a
	// type written into the task statements must be one DuckDB writes.
	auto count_sql = "SELECT count(*) AS c FROM t";
	auto split = [](const Planned &p) {
		return SplitInTwo(p, p.Of("aggregate")[0], 3, Cut(p.Get("t"), "k", {300, 700}));
	};
	auto replaced = [split](const std::string &from, const std::string &to) {
		return [split, from, to](const Planned &p) {
			auto text = split(p);
			auto at = text.find(from);
			Expect(at != std::string::npos && text.find(from, at + 1) == std::string::npos, "one \"" + from + "\" to replace");
			return at == std::string::npos ? text : text.replace(at, from.size(), to);
		};
	};
	std::vector<std::vector<std::string>> strict {
	    {"an unknown member of the graph", "{\"exchanges\":", "{\"extra\":0,\"exchanges\":",
	     "bad stage graph: an unknown member of the graph"},
	    {"an unknown member of a stage", "\"tasks\":3", "\"tasks\":3,\"weight\":1",
	     "bad stage graph: an unknown member of a stage"},
	    {"an unknown member of an exchange", "\"partitions\":1", "\"partitions\":1,\"spill\":true",
	     "bad stage graph: an unknown member of an exchange"},
	    {"an unknown member of a cut's range", "\"nulls\":true", "\"nulls\":true,\"step\":1",
	     "bad stage graph: an unknown member of a cut's range"},
	    {"a missing member", ",\"slot\":0}", "}", "bad stage graph: \"slot\" is missing or null"},
	    {"a member of the wrong kind", "\"tasks\":3", "\"tasks\":\"3\"", "bad stage graph: \"tasks\" is not an integer"},
	    {"a cut's type that does not parse", "\"type\":\"BIGINT\"", "\"type\":\"BIGINT) OR (1=1\"",
	     "QoD: bad stage graph: a cut's type"},
	    {"a cut's type with a default", "\"type\":\"BIGINT\"", "\"type\":\"BIGINT DEFAULT 1\"",
	     "QoD: bad stage graph: a cut's type"},
	    {"a cut's type with a second column", "\"type\":\"BIGINT\"", "\"type\":\"BIGINT, b INTEGER\"",
	     "QoD: bad stage graph: a cut's type"},
	    // A member the format allows to be null must still be there.
	    {"a missing cut", "{\"cut\":{\"column\":\"k\",\"ranges\":[{\"hi\":\"300\",\"lo\":null,\"nulls\":true},{\"hi\":"
	     "\"700\",\"lo\":\"300\",\"nulls\":false},{\"hi\":null,\"lo\":\"700\",\"nulls\":false}],\"type\":\"BIGINT\"},",
	     "{", "bad stage graph: \"cut\" is missing"},
	    {"a missing lower bound", "\"lo\":null,", "", "bad stage graph: \"lo\" is missing"},
	    {"a missing upper bound", "\"hi\":null,", "", "bad stage graph: \"hi\" is missing"},
	    // A cut's ranges cover the column's line once, in task order, the NULLs in the first.
	    {"a first range bounded below", "\"lo\":null,", "\"lo\":\"0\",",
	     "bad stage graph: a cut's first range bounded below"},
	    {"a last range bounded above", "\"hi\":null,", "\"hi\":\"900\",",
	     "bad stage graph: a cut's last range bounded above"},
	    {"ranges with a gap", "\"lo\":\"700\"", "\"lo\":\"701\"", "bad stage graph: a cut's ranges not contiguous"},
	    {"NULLs on no range", "\"nulls\":true", "\"nulls\":false",
	     "bad stage graph: a cut's NULLs not on its first range alone"},
	    {"NULLs on a later range", "\"lo\":\"300\",\"nulls\":false", "\"lo\":\"300\",\"nulls\":true",
	     "bad stage graph: a cut's NULLs not on its first range alone"},
	    // A cut's type is its column's, so that its bounds order as the column's values compare.
	    {"a cut's type other than its column's", "\"type\":\"BIGINT\"", "\"type\":\"INTEGER\"",
	     "QoD: bad stage graph: a cut's type other than its column's"},
	};
	for (auto &c : strict) {
		Refused(node, c[0], count_sql, replaced(c[1], c[2]), c[3]);
	}
	// ---- A key range every task keeps (stage graph format 2): alone, beside a cut, or no row at all.
	{
		auto count_in_range = "SELECT g, count(*) AS c, sum(v) AS s FROM t WHERE k >= 200 AND k <= 400 GROUP BY g";
		auto keep = KeepText("k", "BIGINT", "200", "400");
		Composes(
		    node, "a whole read kept to a key range", count_in_range,
		    [&](const Planned &p) { return WholeUnderGather(p, p.Of("aggregate")[0], 1, {Whole(p.Get("t"), {keep})}); },
		    false);
		Composes(
		    node, "a cut read kept to a wider key range", count_in_range,
		    [&](const Planned &p) {
			    return SplitInTwo(p, p.Of("aggregate")[0], 3,
			                      CutText(p.Get("t"), "k", "BIGINT", {"250", "300"},
			                              {KeepText("k", "BIGINT", "150", "450")}));
		    },
		    false);
		Composes(
		    node, "a read kept to no key", "SELECT count(*) AS c FROM t WHERE k < 0",
		    [](const Planned &p) {
			    return WholeUnderGather(p, p.Of("aggregate")[0], 1,
			                            {Whole(p.Get("t"), {KeepText("k", "BIGINT", std::nullopt, std::nullopt)})});
		    },
		    false);
		duckdb::Connection planner(node.db);
		auto rendered = Render(planner, count_in_range, [&](const Planned &p) {
			return SplitInTwo(p, p.Of("aggregate")[0], 3, CutText(p.Get("t"), "k", "BIGINT", {"250", "300"}, {keep}));
		});
		Expect(rendered.error.empty(), "a cut and kept read renders (" + rendered.error + ")");
		auto kept_tasks = 0;
		for (auto &task : rendered.tasks) {
			if (task.sql.find(">= CAST('200' AS BIGINT)") != std::string::npos &&
			    task.sql.find("<= CAST('400' AS BIGINT)") != std::string::npos) {
				kept_tasks++;
			}
		}
		Expect(kept_tasks == 3, "each of the three cut tasks keeps the key range (" + std::to_string(kept_tasks) + ")");
		// The stage reading t, and only it, holds the keep: in every one of its tasks.
		auto reading_tasks = [](const Rendered &r, int64_t stage) {
			int64_t n = 0;
			for (auto &task : r.tasks) {
				n += task.stage == stage ? 1 : 0;
			}
			return n;
		};
		auto whole = Render(planner, count_in_range, [&](const Planned &p) {
			return WholeUnderGather(p, p.Of("aggregate")[0], 1, {Whole(p.Get("t"), {keep})});
		});
		Expect(whole.error.empty(), "a whole kept read renders (" + whole.error + ")");
		auto whole_kept = 0;
		for (auto &task : whole.tasks) {
			auto keeps = task.sql.find(">= CAST('200' AS BIGINT)") != std::string::npos &&
			             task.sql.find("<= CAST('400' AS BIGINT)") != std::string::npos;
			auto what = task.stage == 0 ? " keeps" : " does not repeat";
			Expect(keeps == (task.stage == 0),
			       "the whole read's task of stage " + std::to_string(task.stage) + what + " the key range");
			whole_kept += keeps ? 1 : 0;
		}
		Expect(whole_kept == reading_tasks(whole, 0) && whole_kept == 1,
		       "the whole read's one task keeps the key range (" + std::to_string(whole_kept) + ")");
		auto none = Render(planner, "SELECT count(*) AS c FROM t WHERE k < 0", [](const Planned &p) {
			return WholeUnderGather(p, p.Of("aggregate")[0], 1,
			                        {Whole(p.Get("t"), {KeepText("k", "BIGINT", std::nullopt, std::nullopt)})});
		});
		Expect(none.error.empty(), "a read kept to no key renders (" + none.error + ")");
		auto none_kept = 0;
		for (auto &task : none.tasks) {
			auto where = task.sql.find("WHERE");
			if (task.stage == 0 && where != std::string::npos && task.sql.find("false", where) != std::string::npos) {
				none_kept++;
			}
		}
		Expect(none_kept == reading_tasks(none, 0) && none_kept == 1,
		       "the read kept to no key has false in its task's WHERE (" + std::to_string(none_kept) + ")");
		auto keep_one = [](const std::string &keep_text) {
			return [keep_text](const Planned &p) {
				return WholeUnderGather(p, p.Of("aggregate")[0], 1, {Whole(p.Get("t"), {keep_text})});
			};
		};
		Refused(node, "a keep's type other than its column's", count_in_range,
		        keep_one(KeepText("k", "INTEGER", "200", "400")),
		        "QoD: bad stage graph: a keep's type other than its column's");
		Refused(node, "a keep's type that does not parse", count_in_range,
		        keep_one(KeepText("k", "BIGINT) OR (1=1", "200", "400")), "QoD: bad stage graph: a keep's type");
		Refused(node, "a keep's bound not of its type", count_in_range, keep_one(KeepText("k", "BIGINT", "x", "400")),
		        "QoD: bad stage graph: a keep's bound not of its type");
		Refused(node, "a keep's bounds out of order", count_in_range, keep_one(KeepText("k", "BIGINT", "400", "200")),
		        "QoD: bad stage graph: a keep's bounds out of order");
		Refused(node, "a keep column the table lacks", count_in_range,
		        keep_one(KeepText("nope", "BIGINT", "1", "2")), "QoD: unrenderable: a keep column the table lacks");
	}
	// ---- A key range on a DATE and on a DECIMAL(7,2) column: bounds written as DuckDB writes the type's values.
	{
		auto on_kd = [](const std::string &keep_text) {
			return [keep_text](const Planned &p) {
				return WholeUnderGather(p, p.Of("aggregate")[0], 1, {Whole(p.Get("kd"), {keep_text})});
			};
		};
		// Each composes to the statement's own answer, and its one reading task writes both bounds cast to the type.
		// The statement keeps the same rows by other bounds, so that the keep's text is its own and the answer holds
		// only if the keep keeps its bounds' own rows.
		auto kept_as = [&](const std::string &what, const std::string &sql, const std::string &keep_text,
		                   const std::string &lo, const std::string &hi) {
			Composes(node, what, sql, on_kd(keep_text), false);
			duckdb::Connection planner(node.db);
			auto rendered = Render(planner, sql, on_kd(keep_text));
			Expect(rendered.error.empty(), what + ": renders (" + rendered.error + ")");
			auto kept = 0;
			for (auto &task : rendered.tasks) {
				if (task.stage == 0 && task.sql.find(">= " + lo) != std::string::npos &&
				    task.sql.find("<= " + hi) != std::string::npos) {
					kept++;
				}
			}
			Expect(kept == 1, what + ": its task keeps the range (" + std::to_string(kept) + ")");
		};
		kept_as("a read kept to a DATE key range",
		        "SELECT g, count(*) AS c FROM kd WHERE d > DATE '2000-01-31' AND d < DATE '2000-03-16' GROUP BY g",
		        KeepText("d", "DATE", "2000-02-01", "2000-03-15"), "CAST('2000-02-01' AS DATE)",
		        "CAST('2000-03-15' AS DATE)");
		kept_as("a read kept to a DECIMAL(7,2) key range",
		        "SELECT g, count(*) AS c, sum(p) AS s FROM kd WHERE p > -12.75 GROUP BY g",
		        KeepText("p", "DECIMAL(7,2)", "-12.50", "99999.99"), "CAST('-12.50' AS DECIMAL(7, 2))",
		        "CAST('99999.99' AS DECIMAL(7, 2))");
	}
	// A type DuckDB reads, but not the column's own: TIMESTAMPTZ bounds would not order as a TIMESTAMP's values.
	Refused(
	    node, "a TIMESTAMPTZ cut on a TIMESTAMP column", "SELECT count(*) AS c FROM tzt",
	    [](const Planned &p) {
		    return SplitInTwo(p, p.Of("aggregate")[0], 3,
		                      CutText(p.Get("tzt"), "nts", "TIMESTAMPTZ",
		                              {"2024-01-02 00:00:00+00", "2024-01-03 00:00:00+00"}));
	    },
	    "QoD: bad stage graph: a cut's type other than its column's");
	Refused(
	    node, "a cut's bounds out of order", count_sql,
	    [](const Planned &p) { return SplitInTwo(p, p.Of("aggregate")[0], 3, Cut(p.Get("t"), "k", {700, 300})); },
	    "QoD: bad stage graph: a cut's bounds out of order");
	Refused(
	    node, "a cut's bound that is not of its type", count_sql,
	    [](const Planned &p) {
		    return SplitInTwo(p, p.Of("aggregate")[0], 3, CutText(p.Get("t"), "k", "BIGINT", {"300", "x7"}));
	    },
	    "QoD: bad stage graph: a cut's bound");
	auto with = [](const std::function<void(const Planned &, StageSpec &, StageSpec &, ExchangeSpec &)> &change) {
		return [change](const Planned &p) {
			auto aggregate = p.Of("aggregate")[0];
			StageSpec scan {aggregate, 3, p.Under(aggregate, {}), {{aggregate, "partial"}},
			                {Cut(p.Get("t"), "k", {300, 700})}, {}, {0}};
			StageSpec last {p.root, 1, p.Under(p.root, {{aggregate, 0}}), {{aggregate, "final"}}, {}, {{0, aggregate, 0}},
			                {}};
			ExchangeSpec gather {"gather", 0, {}, 1, {1}};
			change(p, scan, last, gather);
			return GraphJson({scan, last}, {gather});
		};
	};
	Refused(node, "a negative operator id", count_sql,
	        with([](const Planned &, StageSpec &scan, StageSpec &, ExchangeSpec &) { scan.ops.push_back(-1); }),
	        "bad stage graph: an operator id");
	Refused(node, "an output twice", count_sql,
	        with([](const Planned &, StageSpec &scan, StageSpec &, ExchangeSpec &) { scan.outputs = {0, 0}; }),
	        "bad stage graph: an output twice");
	Refused(node, "keys on a gather", count_sql,
	        with([](const Planned &p, StageSpec &, StageSpec &, ExchangeSpec &gather) {
		        gather.keys = {{p.Op(p.Get("t")).output[0], "BIGINT"}};
	        }),
	        "bad stage graph: keys on an exchange that does not hash");
	Refused(node, "a negative key column", "SELECT g, k, count(*) AS c FROM t GROUP BY g, k ORDER BY g, k",
	        [](const Planned &p) {
		        auto text = HashedUnder(p, p.Of("aggregate")[0], "g", "VARCHAR");
		        auto at = text.find("{\"col\":");
		        auto end = text.find(',', at);
		        return text.replace(at, end - at, "{\"col\":-1");
	        },
	        "bad stage graph: an exchange key's column");
	for (auto type : {"VARCHAR) OR (1=1", "VARCHAR DEFAULT 'x'", "VARCHAR COLLATE NOCASE",
	                  "VARCHAR, b INTEGER", "VARCHAR; SELECT 1", "no_such_type"}) {
		Refused(node, std::string("a key type ") + type, "SELECT g, k, count(*) AS c FROM t GROUP BY g, k ORDER BY g, k",
		        [type](const Planned &p) { return HashedUnder(p, p.Of("aggregate")[0], "g", type); },
		        "QoD: bad stage graph: an exchange key's type");
	}

	// An operator split in two is read whole: its final half reads the exchange its partial half sends into, and
	// nothing else reads the partial results (a whole aggregate over them would answer a wrong count).
	Refused(node, "a final reading rows its partial did not send", count_sql,
	        with([](const Planned &p, StageSpec &scan, StageSpec &, ExchangeSpec &) {
		        auto aggregate = p.Of("aggregate")[0];
		        auto child = p.Op(aggregate).children[0];
		        scan.root = child;
		        scan.ops = p.Under(child, {});
		        scan.modes = {};
	        }),
	        "bad stage graph: a final operator that does not read its partial's exchange");
	Refused(node, "a partial's exchange read by a whole operator", count_sql,
	        with([](const Planned &, StageSpec &, StageSpec &last, ExchangeSpec &) { last.modes = {}; }),
	        "bad stage graph: a partial's exchange read other than by its final");
	Refused(node, "a partial below its stage's root", count_sql,
	        with([](const Planned &p, StageSpec &scan, StageSpec &, ExchangeSpec &) {
		        scan.modes = {{p.Get("t"), "partial"}};
	        }),
	        "bad stage graph: a partial operator below its stage's root");

	// A partial runs over rows the stage's tasks split between them (a cut read or a hash exchange's partitions):
	// over rows every task holds, its final would count them once per task. It feeds one exchange, gathered or
	// hashed.
	Refused(node, "a partial over rows every task holds", count_sql,
	        with([](const Planned &p, StageSpec &scan, StageSpec &, ExchangeSpec &) {
		        scan.reads = {Whole(p.Get("t"))};
	        }),
	        "bad stage graph: a partial over rows every task holds");
	// The final stage is rooted at the plan's root: rooted below it, the operators above (a DISTINCT, a top-n, a
	// filter) would be in no stage, and the answer would hold the rows they drop, under the statement's own names
	// and types.
	for (std::string sql : {"SELECT k + 1 AS k1, v FROM t ORDER BY v DESC, k LIMIT 7",
	                        "SELECT DISTINCT g FROM (SELECT g, k + 1 AS x FROM t) s",
	                        "SELECT k1 FROM (SELECT k + 1 AS k1, d FROM t) s WHERE d * 2 > 100"}) {
		Refused(node, "a final stage rooted below the plan's root (" + sql + ")", sql,
		        [](const Planned &p) {
			        auto below = p.Op(p.root).children[0];
			        auto get = p.Of("get")[0];
			        if (below == get) {
				        throw std::runtime_error("the root sits right over the get");
			        }
			        auto under = p.Op(below).children[0];
			        StageSpec scan {under, 3, p.Under(under, {}), {}, {Cut(get, "k", {300, 700})}, {}, {0}};
			        StageSpec last {below, 1, p.Under(below, {{below, 0}}), {}, {}, {{0, below, 0}}, {}};
			        return GraphJson({scan, last}, {{"gather", 0, {}, 1, {1}}});
		        },
		        "QoD: bad stage graph: a final stage not rooted at the plan's root");
	}
	// A whole stage of several tasks reads rows its tasks split between them too: a get read whole by three tasks
	// and gathered would answer every row three times.
	Refused(node, "a whole stage of three tasks over a whole read", "SELECT g, k + 1 AS x FROM t",
	        [](const Planned &p) {
		        auto get = p.Of("get")[0];
		        auto above = p.root;
		        for (auto &op : p.ops) {
			        for (auto child : op.children) {
				        if (child == get) {
					        above = op.id;
				        }
			        }
		        }
		        StageSpec scan {get, 3, {get}, {}, {Whole(get)}, {}, {0}};
		        StageSpec last {p.root, 1, p.Under(p.root, {{above, 0}}), {}, {}, {{0, above, 0}}, {}};
		        return GraphJson({scan, last}, {{"gather", 0, {}, 1, {1}}});
	        },
	        "bad stage graph: a stage of several tasks over rows every task holds");
	Refused(node, "a partial's exchange broadcast", count_sql,
	        with([](const Planned &, StageSpec &, StageSpec &, ExchangeSpec &gather) { gather.kind = "broadcast"; }),
	        "bad stage graph: a partial's exchange that neither gathers nor hashes");
	Refused(node, "a partial feeding two exchanges", count_sql,
	        [](const Planned &p) {
		        auto aggregate = p.Of("aggregate")[0];
		        StageSpec scan {aggregate, 3, p.Under(aggregate, {}), {{aggregate, "partial"}},
		                        {Cut(p.Get("t"), "k", {300, 700})}, {}, {0, 1}};
		        StageSpec last {p.root, 1, p.Under(p.root, {{aggregate, 0}}), {{aggregate, "final"}}, {},
		                        {{0, aggregate, 0}, {1, p.root, 1}}, {}};
		        return GraphJson({scan, last}, {{"gather", 0, {}, 1, {1}}, {"gather", 0, {}, 1, {1}}});
	        },
	        "bad stage graph: a partial's exchange read other than by its final");
	Refused(node, "an operator in two stages", count_sql,
	        with([](const Planned &p, StageSpec &, StageSpec &last, ExchangeSpec &) { last.ops.push_back(p.Get("t")); }),
	        "bad stage graph: an operator that is neither whole in one stage nor a partial and a later final");

	// A partial aggregate is hashed on its groups or some of them, in their order, as their own types; a partial top-n
	// or limit is gathered.
	auto group_hash = [](const std::function<std::vector<std::pair<int64_t, std::string>>(const Planned &)> &keys) {
		return [keys](const Planned &p) {
			auto aggregate = p.Of("aggregate")[0];
			auto order = p.Of("order")[0];
			auto top = p.Op(order).children[0];
			StageSpec scan {aggregate, 3, p.Under(aggregate, {}), {{aggregate, "partial"}},
			                {Cut(p.Get("t"), "k", {300, 700})}, {}, {0}};
			StageSpec middle {top, 2, p.Under(top, {{aggregate, 0}}), {{aggregate, "final"}}, {}, {{0, aggregate, 0}},
			                  {1}};
			StageSpec last {p.root, 1, p.Under(p.root, {{order, 0}}), {}, {}, {{1, order, 0}}, {}};
			return GraphJson({scan, middle, last}, {{"hash", 0, keys(p), 2, {1}}, {"gather", 1, {}, 1, {2}}});
		};
	};
	auto grouped_sql = "SELECT g, n, count(*) AS c, sum(v) AS s FROM t GROUP BY g, n ORDER BY g, n";
	Composes(node, "an aggregate of two groups split around a hash exchange", grouped_sql,
	         group_hash([](const Planned &p) -> std::vector<std::pair<int64_t, std::string>> {
		         auto &output = p.Op(p.Of("aggregate")[0]).output;
		         return {{output[0], "VARCHAR"}, {output[1], "BIGINT"}};
	         }),
	         true);
	Composes(node, "an aggregate of two groups split around a hash exchange on its first group", grouped_sql,
	         group_hash([](const Planned &p) -> std::vector<std::pair<int64_t, std::string>> {
		         return {{p.Op(p.Of("aggregate")[0]).output[0], "VARCHAR"}};
	         }),
	         true);
	Composes(node, "an aggregate of two groups split around a hash exchange on its second group", grouped_sql,
	         group_hash([](const Planned &p) -> std::vector<std::pair<int64_t, std::string>> {
		         return {{p.Op(p.Of("aggregate")[0]).output[1], "BIGINT"}};
	         }),
	         true);
	std::vector<std::pair<std::string, std::function<std::vector<std::pair<int64_t, std::string>>(const Planned &)>>>
	    other_keys {
	        {"a column of its input",
	         [](const Planned &p) -> std::vector<std::pair<int64_t, std::string>> {
		         return {{p.Op(p.Get("t")).output[0], "VARCHAR"}, {p.Op(p.Get("t")).output[1], "BIGINT"}};
	         }},
	        {"its groups out of order",
	         [](const Planned &p) -> std::vector<std::pair<int64_t, std::string>> {
		         auto &output = p.Op(p.Of("aggregate")[0]).output;
		         return {{output[1], "BIGINT"}, {output[0], "VARCHAR"}};
	         }},
	        {"a group typed otherwise",
	         [](const Planned &p) -> std::vector<std::pair<int64_t, std::string>> {
		         auto &output = p.Op(p.Of("aggregate")[0]).output;
		         return {{output[0], "VARCHAR"}, {output[1], "VARCHAR"}};
	         }},
	        {"one of its groups twice",
	         [](const Planned &p) -> std::vector<std::pair<int64_t, std::string>> {
		         auto &output = p.Op(p.Of("aggregate")[0]).output;
		         return {{output[0], "VARCHAR"}, {output[0], "VARCHAR"}};
	         }},
	        {"one of its groups typed otherwise",
	         [](const Planned &p) -> std::vector<std::pair<int64_t, std::string>> {
		         return {{p.Op(p.Of("aggregate")[0]).output[1], "VARCHAR"}};
	         }},
	    };
	for (auto &c : other_keys) {
		Refused(node, "a partial aggregate hashed on " + c.first, grouped_sql, group_hash(c.second),
		        "QoD: bad stage graph: a partial aggregate hashed on other than its groups");
	}
	// Of three groups, the first and the third, skipping the middle one, as Search sends the groups an operator above
	// partitions on: accepted. More keys than groups, or those two out of order: refused.
	auto three_sql = "SELECT g, n, k % 3 AS m, count(*) AS c, sum(v) AS s FROM t GROUP BY g, n, k % 3 ORDER BY g, n, m";
	Composes(node, "an aggregate of three groups split around a hash exchange on its first and third groups", three_sql,
	         group_hash([](const Planned &p) -> std::vector<std::pair<int64_t, std::string>> {
		         auto &output = p.Op(p.Of("aggregate")[0]).output;
		         return {{output[0], "VARCHAR"}, {output[2], "BIGINT"}};
	         }),
	         true);
	std::vector<std::pair<std::string, std::function<std::vector<std::pair<int64_t, std::string>>(const Planned &)>>>
	    three_other_keys {
	        {"more keys than its groups",
	         [](const Planned &p) -> std::vector<std::pair<int64_t, std::string>> {
		         auto &output = p.Op(p.Of("aggregate")[0]).output;
		         return {{output[0], "VARCHAR"}, {output[1], "BIGINT"}, {output[2], "BIGINT"}, {output[0], "VARCHAR"}};
	         }},
	        {"its first and third groups out of order",
	         [](const Planned &p) -> std::vector<std::pair<int64_t, std::string>> {
		         auto &output = p.Op(p.Of("aggregate")[0]).output;
		         return {{output[2], "BIGINT"}, {output[0], "VARCHAR"}};
	         }},
	    };
	for (auto &c : three_other_keys) {
		Refused(node, "a partial aggregate of three groups hashed on " + c.first, three_sql, group_hash(c.second),
		        "QoD: bad stage graph: a partial aggregate hashed on other than its groups");
	}
	for (auto &c : std::vector<std::vector<std::string>> {
	         {"a top-n", "SELECT k, v FROM t ORDER BY v DESC, k LIMIT 7 OFFSET 2", "top_n"},
	         {"a limit", "SELECT count(*) AS c FROM (SELECT k FROM t LIMIT 5 OFFSET 3) s", "limit"}}) {
		auto type = c[2];
		Refused(node, c[0] + " hashed", c[1],
		        [type](const Planned &p) {
			        auto op = p.Of(type)[0];
			        StageSpec scan {op, 3, p.Under(op, {}), {{op, "partial"}}, {Cut(p.Get("t"), "k", {300, 700})}, {},
			                        {0}};
			        StageSpec last {p.root, 1, p.Under(p.root, {{op, 0}}), {{op, "final"}}, {}, {{0, op, 0}}, {}};
			        return GraphJson({scan, last}, {{"hash", 0, {{p.Op(op).output[0], "BIGINT"}}, 1, {1}}});
		        },
		        "QoD: bad stage graph: a partial top-n or limit that does not gather");
	}

	// A count of distinct values splits only alone (no group, no other aggregate, no filter, over a column), over
	// rows hashed on that column as the count reads it, and its partial counts are gathered.
	for (auto &c : std::vector<std::vector<std::string>> {
	         {"beside another aggregate", "SELECT count(DISTINCT n) AS c, count(*) AS d FROM t"},
	         {"grouped", "SELECT g, count(DISTINCT n) AS c FROM t GROUP BY g"},
	         {"filtered", "SELECT count(DISTINCT n) FILTER (WHERE k > 5) AS c FROM t"},
	         {"over an expression", "SELECT count(DISTINCT n + k) AS c FROM t"}}) {
		Refused(node, "a count of distinct values " + c[0], c[1], count_distinct("n", "BIGINT"),
		        "QoD: bad stage graph: a split count of distinct values not alone");
	}
	auto not_hashed = "QoD: bad stage graph: a split count of distinct values over rows not hashed on its value";
	Refused(
	    node, "a count of distinct values over a cut", "SELECT count(DISTINCT n) AS c FROM t",
	    [](const Planned &p) { return SplitInTwo(p, p.Of("aggregate")[0], 3, Cut(p.Get("t"), "k", {300, 700})); },
	    not_hashed);
	Refused(node, "a count of distinct values hashed on another column",
	        "SELECT count(DISTINCT n) AS c FROM t WHERE n > k", count_distinct("k", "BIGINT"), not_hashed);
	Refused(node, "a count of distinct values hashed as another type", "SELECT count(DISTINCT n) AS c FROM t",
	        count_distinct("n", "VARCHAR"), not_hashed);
	Refused(node, "a count of distinct values hashed after its partial", "SELECT count(DISTINCT n) AS c FROM t",
	        [](const Planned &p) {
		        auto aggregate = p.Of("aggregate")[0];
		        auto child = p.Op(aggregate).children[0];
		        StageSpec scan {child, 3, p.Under(child, {}), {}, {Cut(p.Get("t"), "k", {300, 700})}, {}, {0}};
		        StageSpec count {aggregate, 2, {aggregate}, {{aggregate, "partial"}}, {}, {{0, aggregate, 0}}, {1}};
		        StageSpec last {p.root, 1, p.Under(p.root, {{aggregate, 0}}), {{aggregate, "final"}}, {},
		                        {{1, aggregate, 0}}, {}};
		        return GraphJson({scan, count, last}, {{"hash", 0, {{p.Column(child, "n"), "BIGINT"}}, 2, {1}},
		                                               {"hash", 1, {{p.Op(aggregate).output[0], "BIGINT"}}, 1, {2}}});
	        },
	        "QoD: bad stage graph: a split count of distinct values that does not gather");

	// Every read and input a stage lists is one it reaches, and every get it reaches is one it reads; an input
	// carries the rows of the operator it replaces (for a cte_ref, its CTE's definition).
	Refused(node, "a read of an operator that is not a get", count_sql,
	        with([](const Planned &p, StageSpec &scan, StageSpec &, ExchangeSpec &) {
		        scan.reads.push_back(Whole(p.Of("aggregate")[0]));
	        }),
	        "QoD: bad stage graph: a read of an operator that is not a get");
	Refused(node, "a read the stage does not reach", union_sql,
	        [union_graph](const Planned &p) { return union_graph(p, true); },
	        "QoD: bad stage graph: a read the stage does not reach");
	Refused(node, "a get the stage does not read", count_sql,
	        with([](const Planned &, StageSpec &scan, StageSpec &, ExchangeSpec &) {
		        scan.tasks = 1;
		        scan.reads = {};
	        }),
	        "QoD: bad stage graph: a get the stage does not read");
	Refused(node, "an input the stage does not reach", cte_sql,
	        [cte_graph](const Planned &p) { return cte_graph(p, false, true); },
	        "QoD: bad stage graph: an input the stage does not reach");
	Refused(node, "an exchange from a stage rooted elsewhere", join_sql,
	        [hash_join](const Planned &p) { return hash_join(p, true); },
	        "QoD: bad stage graph: an input from a stage rooted elsewhere");

	// The reader's rules on the graph alone, over operator ids no plan names. Stage 0 cuts get 0 into two ranges
	// and runs aggregate 1's partial half, gathered into the final stage, which runs its final half under
	// projection 2.
	auto fake = [](const std::function<void(std::vector<StageSpec> &, std::vector<ExchangeSpec> &)> &change) {
		std::vector<StageSpec> stages {{1, 2, {0, 1}, {{1, "partial"}}, {Cut(0, "k", {5})}, {}, {0}},
		                               {2, 1, {1, 2}, {{1, "final"}}, {}, {{0, 1, 0}}, {}}};
		std::vector<ExchangeSpec> exchanges {{"gather", 0, {}, 1, {1}}};
		change(stages, exchanges);
		return GraphJson(stages, exchanges);
	};
	// Stage 0 cuts get 0, hashed on its column 0 into stage 1, gathered into the final stage.
	auto fake_hashed = [](const std::function<void(std::vector<StageSpec> &, std::vector<ExchangeSpec> &)> &change) {
		std::vector<StageSpec> stages {{0, 2, {0}, {}, {Cut(0, "k", {5})}, {}, {0}},
		                               {1, 2, {1}, {}, {}, {{0, 1, 0}}, {1}},
		                               {2, 1, {2}, {}, {}, {{1, 2, 0}}, {}}};
		std::vector<ExchangeSpec> exchanges {{"hash", 0, {{0, "BIGINT"}}, 2, {1}}, {"gather", 1, {}, 1, {2}}};
		change(stages, exchanges);
		return GraphJson(stages, exchanges);
	};
	auto same = [](std::vector<StageSpec> &, std::vector<ExchangeSpec> &) {};
	auto edited = [](std::string text, const std::string &from, const std::string &to) {
		auto at = text.find(from);
		Expect(at != std::string::npos && text.find(from, at + 1) == std::string::npos, "one \"" + from + "\" to edit");
		return at == std::string::npos ? text : text.replace(at, from.size(), to);
	};
	auto read = [](const std::string &text) {
		try {
			qod::ReadStageGraph(qod::ParseJson(text));
		} catch (std::exception &error) {
			return std::string(error.what());
		}
		return std::string();
	};
	auto read_refused = [read](const std::string &what, const std::string &text, const std::string &needle) {
		auto error = read(text);
		Expect(error.find(needle) != std::string::npos,
		       what + ": expected \"" + needle + "\", got \"" + (error.empty() ? "no error" : error) + "\"");
	};
	Expect(read(fake(same)).empty(), "the fake graph reads (" + read(fake(same)) + ")");
	Expect(read(fake_hashed(same)).empty(), "the hashed fake graph reads (" + read(fake_hashed(same)) + ")");
	// Stage 0 reads get 0 whole, moved by range into stage 1's two tasks, gathered into the final stage.
	auto fake_ranged = [](const std::function<void(std::vector<StageSpec> &, std::vector<ExchangeSpec> &)> &change) {
		std::vector<StageSpec> stages {{0, 1, {0}, {}, {Whole(0)}, {}, {0}},
		                               {1, 2, {1}, {}, {}, {{0, 1, 0}}, {1}},
		                               {2, 1, {2}, {}, {}, {{1, 2, 0}}, {}}};
		std::vector<ExchangeSpec> exchanges {{"range", 0, {{0, "BIGINT"}}, 2, {1}, RangeCutText("BIGINT", {"5"})},
		                                     {"gather", 1, {}, 1, {2}}};
		change(stages, exchanges);
		return GraphJson(stages, exchanges);
	};
	Expect(read(fake_ranged(same)).empty(), "the ranged fake graph reads (" + read(fake_ranged(same)) + ")");
	read_refused("a range exchange without a cut", fake_ranged([](auto &, auto &e) { e[0].cut = ""; }),
	             "bad stage graph: a range exchange's cut");
	read_refused("a range exchange on two keys",
	             fake_ranged([](auto &, auto &e) { e[0].keys = {{0, "BIGINT"}, {0, "BIGINT"}}; }),
	             "bad stage graph: a range exchange's keys");
	read_refused("a range exchange with a range per partition missing",
	             fake_ranged([](auto &, auto &e) { e[0].cut = RangeCutText("BIGINT", {"5", "9"}); }),
	             "bad stage graph: a range exchange's ranges");
	read_refused("a range exchange whose ranges leave a gap",
	             fake_ranged([](auto &, auto &e) {
		             e[0].cut = "{\"ranges\":[{\"hi\":\"5\",\"lo\":null,\"nulls\":true},{\"hi\":null,\"lo\":\"6\","
		                        "\"nulls\":false}],\"type\":\"BIGINT\"}";
	             }),
	             "bad stage graph: a cut's ranges not contiguous");
	read_refused("a cut on a gather", fake_ranged([](auto &, auto &e) { e[1].cut = RangeCutText("BIGINT", {}); }),
	             "bad stage graph: a cut on an exchange that does not range");
	// A partial never sends by range: its final regroups whatever it reads, so it reads one gathered or hashed stream.
	read_refused("a partial's exchange ranged",
	             fake([](auto &, auto &e) {
		             e[0] = {"range", 0, {{0, "BIGINT"}}, 1, {1}, RangeCutText("BIGINT", {})};
	             }),
	             "bad stage graph: a partial's exchange that neither gathers nor hashes");
	std::vector<std::pair<std::string, std::string>> existing {
	    {"a reader twice", fake([](auto &, auto &e) { e[0].readers = {1, 1}; })},
	    {"an input slot twice", fake([](auto &s, auto &) { s[1].inputs = {{0, 1, 0}, {0, 1, 0}}; })},
	    {"a read twice", fake([](auto &s, auto &) { s[0].reads = {Cut(0, "k", {5}), Whole(0)}; })},
	    {"an operator twice in one stage", fake([](auto &s, auto &) { s[0].ops = {0, 0, 1}; })},
	    {"a stage's tasks", fake([](auto &s, auto &) { s[0].tasks = 0; })},
	    {"a stage's tasks", fake([](auto &s, auto &) { s[0].tasks = 257; })},
	    {"too many stages", fake([](auto &s, auto &) {
		     for (int64_t i = 2; i < 257; i++) {
			     s.push_back({i + 1, 1, {i + 1}, {}, {}, {}, {}});
		     }
	     })},
	    {"an exchange's partitions", fake([](auto &, auto &e) { e[0].partitions = 2; })},
	    {"an exchange's partitions", fake_hashed([](auto &, auto &e) { e[0].partitions = 0; })},
	    {"a hash exchange's keys", fake_hashed([](auto &, auto &e) { e[0].keys.clear(); })},
	    {"a reader that does not read its exchange", fake_hashed([](auto &s, auto &) { s[1].inputs.clear(); })},
	    {"an exchange's partitions", fake_hashed([](auto &, auto &e) { e[0].partitions = 257; })},
	    // Nine hash exchanges of 256 partitions: 2304 answers of one qod_exchange_send, which takes 2048.
	    {"a stage feeding too many partitions", fake_hashed([](auto &s, auto &e) {
		     s[0].tasks = 1;
		     s[0].reads = {Whole(0)};
		     s[1].tasks = 256;
		     s[1].inputs.clear();
		     e[1].from = 1;
		     for (int64_t i = 0; i < 9; i++) {
			     if (i > 0) {
				     e.push_back({"gather", 1, {}, 1, {2}});
				     s[1].outputs.push_back(i + 1);
			     }
			     e[static_cast<size_t>(i == 0 ? 0 : i + 1)] = {"hash", 0, {{0, "BIGINT"}}, 256, {1}};
			     s[1].inputs.push_back({i == 0 ? 0 : i + 1, 1, i});
		     }
		     s[0].outputs = {0, 2, 3, 4, 5, 6, 7, 8, 9};
		     s[1].outputs = {1};
	     })},
	    {"too many exchanges", fake([](auto &s, auto &e) {
		     for (int64_t i = 1; i <= 4096; i++) {
			     e.push_back({"gather", 0, {}, 1, {1}});
			     s[0].outputs.push_back(i);
		     }
	     })},
	    {"version", edited(fake(same), "\"v\":3}", "\"v\":2}")},
	    {"the final stage last", edited(fake(same), "\"final\":1", "\"final\":0")},
	    {"stage ids in order", edited(fake(same), "{\"id\":1,\"inputs\"", "{\"id\":7,\"inputs\"")},
	    {"a reader after its producer", fake([](auto &, auto &e) { e[0].readers = {0}; })},
	    {"a reader's tasks", fake_hashed([](auto &s, auto &) { s[1].tasks = 3; })},
	    {"a reader's tasks", fake_hashed([](auto &s, auto &e) {
		     e[0] = {"gather", 0, {}, 1, {1}};
		     s[1].tasks = 2;
	     })},
	};
	for (auto &c : existing) {
		read_refused("the reader's rule \"" + c.first + "\"", c.second, "bad stage graph: " + c.first);
	}
	// `shared` is there, and lists share ids of 0..kMaxShareGroups - 1, sorted, each once.
	auto with_shared = [&](const std::string &list) {
		return edited(fake(same), "\"shared\":[]", "\"shared\":" + list);
	};
	for (auto list : {"[0,2,7]", "[7]", "[0]"}) {
		auto error = read(with_shared(list));
		Expect(error.empty(), std::string("shared ") + list + " reads (" + error + ")");
	}
	for (auto list : {"[8]", "[-1]", "[1,0]", "[2,2]", "[\"0\"]", "[true]", "{}", "null", "[[0]]"}) {
		read_refused(std::string("shared ") + list, with_shared(list), "bad stage graph: shared");
	}
	read_refused("no shared", edited(fake(same), "\"shared\":[],", ""), "bad stage graph: shared");
	read_refused("a keep with one bound", fake([](auto &s, auto &) {
		             s[0].reads = {CutText(0, "k", "BIGINT", {"5"}, {KeepText("k", "BIGINT", "1", std::nullopt)})};
	             }),
	             "bad stage graph: a keep with one bound");
	read_refused("a read with too many keeps", fake([](auto &s, auto &) {
		             std::vector<std::string> keeps(9, KeepText("k", "BIGINT", "1", "2"));
		             s[0].reads = {CutText(0, "k", "BIGINT", {"5"}, keeps)};
	             }),
	             "bad stage graph: a read with too many keeps");
	read_refused("an unknown member of a read's keep",
	             fake([](auto &s, auto &) {
		             s[0].reads = {CutText(
		                 0, "k", "BIGINT", {"5"},
		                 {"{\"column\":\"k\",\"hi\":\"2\",\"lo\":\"1\",\"step\":1,\"type\":\"BIGINT\"}"})};
	             }),
	             "bad stage graph: an unknown member of a read's keep");
	read_refused("a read with no keep", edited(fake(same), ",\"keep\":[]", ""), "\"keep\" is missing");
	// A task's directive lists at most 256 sends and 256 reads (kMaxStageDirectiveEntries): a stage feeding 257
	// exchanges, or reading 257, is refused here, where the writer reads the graph, never by a worker's handle.
	auto feeding = [&](int64_t outputs) {
		return fake([outputs](auto &s, auto &e) {
			for (int64_t i = 1; i < outputs; i++) {
				e.push_back({"gather", 0, {}, 1, {1}});
				s[0].outputs.push_back(i);
			}
		});
	};
	read_refused("a stage feeding 257 exchanges", feeding(257), "bad stage graph: a stage with too many exchanges");
	Expect(read(feeding(256)).find("too many exchanges") == std::string::npos,
	       "a stage feeding 256 exchanges is not too many (" + read(feeding(256)) + ")");
	// Stage 0 feeds 255 more gathers and stage 1 one more, all read by the final stage beside stage 1's own.
	auto reading = [&](int64_t inputs) {
		return fake_hashed([inputs](auto &s, auto &e) {
			for (int64_t i = 0; i < inputs - 1; i++) {
				auto from = i == inputs - 2 ? 1 : 0;
				auto id = static_cast<int64_t>(e.size());
				e.push_back({"gather", from, {}, 1, {2}});
				s[static_cast<size_t>(from)].outputs.push_back(id);
				s[2].inputs.push_back({id, 2, i + 1});
			}
		});
	};
	read_refused("a stage reading 257 exchanges", reading(257), "bad stage graph: a stage with too many exchanges");
	Expect(read(reading(256)).find("too many exchanges") == std::string::npos,
	       "a stage reading 256 exchanges is not too many (" + read(reading(256)) + ")");
	// A key may repeat (a join on `a.x = b.y AND a.x = b.z` hashes a on [x, x]).
	auto repeated = read(fake_hashed([](auto &, auto &e) { e[0].keys = {{0, "BIGINT"}, {0, "BIGINT"}}; }));
	Expect(repeated.empty(), "an exchange key twice reads (" + repeated + ")");
	// A partial of two tasks whose only input is a broadcast: every task holds the same rows.
	read_refused("a partial over a broadcast",
	             GraphJson({{0, 1, {0}, {}, {Whole(0)}, {}, {0}}, {1, 2, {1}, {{1, "partial"}}, {}, {{0, 1, 0}}, {1}},
	                        {2, 1, {1, 2}, {{1, "final"}}, {}, {{1, 1, 0}}, {}}},
	                       {{"broadcast", 0, {}, 1, {1}}, {"gather", 1, {}, 1, {2}}}),
	             "bad stage graph: a partial over rows every task holds");

	if (failures != 0) {
		std::cerr << failures << " failure(s)" << std::endl;
		return 1;
	}
	std::cout << "stage_sql_engine: all passed" << std::endl;
	return 0;
}
