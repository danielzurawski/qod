#include "plan_write.hpp"

#include "column_policies.hpp"
#include "facts_plan.hpp"
#include "json.hpp"
#include "node_hooks.hpp"
#include "plan_facts.hpp"
#include "stage_sql.hpp"

#include "duckdb/common/error_data.hpp"
#include "duckdb/function/table_function.hpp"

#include <algorithm>
#include <iostream>
#include <optional>
#include <set>

namespace qod {

using namespace duckdb;

namespace {

struct PlanWriteInfo : public TableFunctionInfo {
	explicit PlanWriteInfo(std::shared_ptr<NodeAuthz> authz_p) : authz(std::move(authz_p)) {
	}
	std::shared_ptr<NodeAuthz> authz;
};

struct PlanWriteData : public TableFunctionData {
	std::vector<StageTask> tasks;
	std::string spec;

	unique_ptr<FunctionData> Copy() const override {
		auto copy = make_uniq<PlanWriteData>();
		copy->tasks = tasks;
		copy->spec = spec;
		return std::move(copy);
	}
	bool Equals(const FunctionData &other) const override {
		return spec == other.Cast<PlanWriteData>().spec;
	}
};

//! The names of the top-level members of the object `text` (already parsed as one), in the order they are written.
//! Walks the text: depth, strings and their escapes; a key is the string that follows `{` or `,` at depth 1.
std::vector<std::string> TopLevelKeys(const std::string &text) {
	std::vector<std::string> keys;
	int depth = 0;
	bool expect_key = false;
	for (size_t i = 0; i < text.size(); i++) {
		auto c = text[i];
		if (c == '"') {
			size_t end = i + 1;
			while (end < text.size() && text[end] != '"') {
				end += text[end] == '\\' ? 2 : 1;
			}
			if (depth == 1 && expect_key) {
				keys.push_back(text.substr(i + 1, end - i - 1));
			}
			expect_key = false;
			i = end;
		} else if (c == '{' || c == '[') {
			depth++;
			expect_key = depth == 1 && c == '{';
		} else if (c == '}' || c == ']') {
			depth--;
		} else if (c == ',') {
			expect_key = depth == 1;
		}
	}
	return keys;
}

//! `object` holds exactly `members`, else bad spec naming the first stray or missing one.
void ExpectMembers(const JsonValue &object, const std::set<std::string> &members, const std::string &where) {
	for (auto &entry : object.object) {
		if (!members.count(entry.first)) {
			throw std::invalid_argument("unknown member");
		}
	}
	for (auto &member : members) {
		if (!object.object.count(member)) {
			throw std::invalid_argument(where.empty() ? member : where + "." + member);
		}
	}
}

//! An exception a failed re-plan, or a failed rendering, is the statement's for; an interrupt, a fatal error, running
//! out of memory and an internal error are not (the rule of stage_sql.cpp's BindSql, except that this one lets an
//! internal error through).
bool IsPlanFailure(std::exception &error) {
	ErrorData data(error);
	auto type = data.Type();
	return dynamic_cast<Exception *>(&error) && type != ExceptionType::INTERRUPT && type != ExceptionType::FATAL &&
	       type != ExceptionType::OUT_OF_MEMORY && type != ExceptionType::INTERNAL;
}

struct PlanWriteState : public GlobalTableFunctionState {
	size_t next = 0;
};

[[noreturn]] void Refuse(const std::string &code, const std::string &detail = "") {
	throw InvalidInputException("QoD: " + code + (detail.empty() ? "" : ": " + detail));
}

std::vector<StageTask> Write(ClientContext &context, const std::string &text) {
	JsonValue spec;
	try {
		spec = ParseJson(text);
		// Refusals quote the head of this call's text (DuckDB's LINE excerpt), so the members come in ascending
		// order: the statement, written late, is never in it.
		auto keys = TopLevelKeys(text);
		if (!std::is_sorted(keys.begin(), keys.end())) {
			Refuse("bad spec", "member order");
		}
		if (spec.Get("v", JsonValue::Kind::INTEGER).integer != kPlanWriteSpecVersion) {
			Refuse("bad spec", "v");
		}
		ExpectMembers(spec, {"v", "sql", "snapshot", "clock", "hash", "columnPolicies", "graph", "run"}, "");
	} catch (std::invalid_argument &error) {
		Refuse("bad spec", error.what());
	}
	std::string sql;
	std::string hash;
	std::string run;
	std::optional<int64_t> snapshot;
	FactsClock clock;
	std::vector<ColumnPolicy> policies;
	StageGraph graph;
	try {
		sql = spec.Get("sql", JsonValue::Kind::STRING).string;
		hash = spec.Get("hash", JsonValue::Kind::STRING).string;
		run = spec.Get("run", JsonValue::Kind::STRING).string;
		if (auto pin = spec.GetOptional("snapshot", JsonValue::Kind::INTEGER)) {
			snapshot = pin->integer;
		}
		auto &time = spec.Get("clock", JsonValue::Kind::OBJECT);
		ExpectMembers(time, {"start", "timeZone", "calendar"}, "clock");
		clock.start = time.Get("start", JsonValue::Kind::INTEGER).integer;
		clock.time_zone = time.Get("timeZone", JsonValue::Kind::STRING).string;
		clock.calendar = time.Get("calendar", JsonValue::Kind::STRING).string;
		for (auto &policy : spec.Get("columnPolicies", JsonValue::Kind::ARRAY).array) {
			ExpectMembers(policy, {"catalog", "schema", "table", "column"}, "columnPolicies");
			ColumnPolicy out;
			out.catalog = policy.Get("catalog", JsonValue::Kind::STRING).string;
			out.schema = policy.Get("schema", JsonValue::Kind::STRING).string;
			out.table = policy.Get("table", JsonValue::Kind::STRING).string;
			out.column = policy.Get("column", JsonValue::Kind::STRING).string;
			policies.push_back(std::move(out));
		}
		// Read here so that a missing or non-object graph is a bad spec; the graph's own rules follow.
		spec.Get("graph", JsonValue::Kind::OBJECT);
	} catch (std::invalid_argument &error) {
		Refuse("bad spec", error.what());
	}
	if (run.size() != 32 || run.find_first_not_of("0123456789abcdef") != std::string::npos) {
		Refuse("bad spec", "run");
	}
	try {
		graph = ReadStageGraph(spec.Get("graph", JsonValue::Kind::OBJECT));
	} catch (std::invalid_argument &error) {
		throw InvalidInputException(std::string("QoD: ") + error.what());
	}
	// The statement planned again as the facts call planned it: under its clock, for the caller's masks. A zone or a
	// calendar the node cannot set is refused as the stage handle's clock is (ClockPin).
	std::unique_ptr<ClockPin> pin;
	try {
		pin = std::make_unique<ClockPin>(context, clock);
	} catch (std::exception &error) {
		if (!IsPlanFailure(error)) {
			throw;
		}
		Refuse("bad spec", "clock");
	}
	// A failed re-plan (a table dropped or altered since the facts call) is drift; so is a DuckLake table whose
	// columns at the snapshot are not the re-planned table's (RenderStages), which the hash cannot show. DuckDB's own
	// error would carry a position that ProcessError applies to this call's text, quoting the spec, so it is never
	// passed on.
	std::optional<FactsPlan> facts;
	FactsIds ids;
	JsonValue described;
	try {
		facts.emplace(PlanForFacts(context, sql));
		// No row policies: a get's rowFiltered is left out of the hash the writer compares, and nothing else of the
		// writer reads it.
		described = DescribePlanFacts(context, *facts, policies, {}, &ids);
	} catch (std::exception &error) {
		if (!IsPlanFailure(error)) {
			throw;
		}
		// Not every failure is drift (a catalog connection can fail too): the type only, never the text.
		std::cerr << "[qod-node] qod_plan_write: the re-plan failed ("
		          << Exception::ExceptionTypeToString(ErrorData(error).Type()) << "), refused as plan_drift"
		          << std::endl;
		Refuse("plan_drift");
	}
	auto refusal = described.Get("refusal", JsonValue::Kind::STRING).string;
	if (!refusal.empty()) {
		Refuse(refusal);
	}
	if (described.Get("hash", JsonValue::Kind::STRING).string != hash) {
		Refuse("plan_drift");
	}
	try {
		return RenderStages(context, *facts, ids, graph, run, snapshot);
	} catch (StageRefusal &refusal_error) {
		throw InvalidInputException(refusal_error.what());
	} catch (std::exception &error) {
		// The writer names its own refusals. Any other error of DuckDB's (the exporter's, the parser's over a
		// rendered relation) would carry a text, and a position ProcessError applies to this call's text: the type
		// only, as for a failed re-plan.
		if (!IsPlanFailure(error)) {
			throw;
		}
		std::cerr << "[qod-node] qod_plan_write: rendering failed ("
		          << Exception::ExceptionTypeToString(ErrorData(error).Type()) << "), refused as unrenderable"
		          << std::endl;
		Refuse("unrenderable");
	}
}

unique_ptr<FunctionData> PlanWriteBind(ClientContext &context, TableFunctionBindInput &input,
                                       vector<LogicalType> &return_types, vector<Identifier> &names) {
	auto &authz = *input.info->Cast<PlanWriteInfo>().authz;
	Installed installed;
	if (!InQuackSession(context) || !SessionSnapshot(context, authz.Now(), installed) || !installed.principal.system) {
		throw PermissionException(kPlanWriteRefused);
	}
	if (input.inputs.empty() || input.inputs[0].IsNull()) {
		Refuse("bad spec", "none");
	}
	auto data = make_uniq<PlanWriteData>();
	data->spec = StringValue::Get(input.inputs[0]);
	data->tasks = Write(context, data->spec);
	return_types = {LogicalType::BIGINT, LogicalType::BIGINT, LogicalType::VARCHAR};
	names = {Identifier("stage"), Identifier("task"), Identifier("sql")};
	return std::move(data);
}

unique_ptr<GlobalTableFunctionState> PlanWriteInit(ClientContext &context, TableFunctionInitInput &input) {
	return make_uniq<PlanWriteState>();
}

void PlanWriteScan(ClientContext &context, TableFunctionInput &input, DataChunk &output) {
	auto &data = input.bind_data->Cast<PlanWriteData>();
	auto &state = input.global_state->Cast<PlanWriteState>();
	idx_t row = 0;
	while (state.next < data.tasks.size() && row < STANDARD_VECTOR_SIZE) {
		auto &task = data.tasks[state.next++];
		output.data[0].Append(Value::BIGINT(task.stage));
		output.data[1].Append(Value::BIGINT(task.task));
		output.data[2].Append(Value(task.sql));
		row++;
	}
	output.CheckCardinality(row);
}

} // namespace

void RegisterPlanWrite(ExtensionLoader &loader, std::shared_ptr<NodeAuthz> authz) {
	TableFunction write(kPlanWriteFunction, {LogicalType::VARCHAR}, PlanWriteScan, PlanWriteBind, PlanWriteInit);
	write.function_info = make_shared_ptr<PlanWriteInfo>(std::move(authz));
	loader.RegisterFunction(write);
}

} // namespace qod
