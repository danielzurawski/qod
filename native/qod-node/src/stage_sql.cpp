#include "stage_sql.hpp"

#include "handle.hpp"
#include "shared_scans.hpp"
#include "stage_functions.hpp"

#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/catalog_entry/table_catalog_entry.hpp"
#include "duckdb/common/enum_util.hpp"
#include "duckdb/common/error_data.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/types.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/parser/expression/conjunction_expression.hpp"
#include "duckdb/parser/expression/constant_expression.hpp"
#include "duckdb/parser/parser.hpp"
#include "duckdb/parser/query_node/select_node.hpp"
#include "duckdb/parser/statement/select_statement.hpp"
#include "duckdb/parser/tableref/at_clause.hpp"
#include "duckdb/parser/tableref/basetableref.hpp"
#include "duckdb/parser/tableref/joinref.hpp"
#include "duckdb/parser/tableref/subqueryref.hpp"
#include "duckdb/planner/binder.hpp"
#include "duckdb/planner/bound_expression_sql_exporter.hpp"
#include "duckdb/planner/expression/bound_aggregate_expression.hpp"
#include "duckdb/planner/expression/bound_cast_expression.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckdb/planner/logical_plan_sql_exporter.hpp"
#include "duckdb/planner/operator/logical_aggregate.hpp"
#include "duckdb/planner/operator/logical_cteref.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/planner/operator/logical_limit.hpp"
#include "duckdb/planner/operator/logical_materialized_cte.hpp"
#include "duckdb/planner/operator/logical_top_n.hpp"

#include <algorithm>
#include <map>
#include <set>

namespace qod {

using namespace duckdb;

namespace {

// The reader admits a stage of up to kMaxStagePartitions tasks and a hash exchange of as many partitions (one per
// task of its readers), the partition count a task's directive (handle.hpp) takes, so that no graph the reader
// admits makes a directive a worker refuses.

// ---- the stage graph ----------------------------------------------------------------------------------

[[noreturn]] void Bad(const std::string &why) {
	throw std::invalid_argument("bad stage graph: " + why);
}

int64_t Int(const JsonValue &object, const std::string &key) {
	return object.Get(key, JsonValue::Kind::INTEGER).integer;
}

//! The graph is the manager's own output, read strictly: an object holds no member this reader does not know.
void Members(const JsonValue &json, std::initializer_list<const char *> names, const std::string &what) {
	if (json.kind != JsonValue::Kind::OBJECT) {
		Bad(what);
	}
	for (auto &member : json.object) {
		auto known = std::find_if(names.begin(), names.end(),
		                          [&](const char *name) { return member.first == name; }) != names.end();
		if (!known) {
			Bad("an unknown member of " + what);
		}
	}
}

//! A member the format allows to be null: it must be there all the same (the manager writes an absent value as
//! null), null or of `kind`.
const JsonValue *Nullable(const JsonValue &object, const std::string &key, JsonValue::Kind kind) {
	if (!object.object.count(key)) {
		Bad("\"" + key + "\" is missing");
	}
	return object.GetOptional(key, kind);
}

std::optional<std::string> NullableText(const JsonValue &object, const std::string &key) {
	auto found = Nullable(object, key, JsonValue::Kind::STRING);
	return found ? std::optional<std::string>(found->string) : std::nullopt;
}

//! A cut's ranges as the planner writes them (StageGraph.rangesOk): the first open below and holding the NULLs,
//! the last open above, each starting where the one before ends, none but the first holding the NULLs.
void CheckRanges(const std::vector<CutRange> &ranges) {
	if (ranges.front().lo) {
		Bad("a cut's first range bounded below");
	}
	if (ranges.back().hi) {
		Bad("a cut's last range bounded above");
	}
	for (size_t i = 0; i + 1 < ranges.size(); i++) {
		if (!ranges[i].hi || ranges[i].hi != ranges[i + 1].lo) {
			Bad("a cut's ranges not contiguous");
		}
	}
	for (size_t i = 0; i < ranges.size(); i++) {
		if (ranges[i].nulls != (i == 0)) {
			Bad("a cut's NULLs not on its first range alone");
		}
	}
}

GraphStage ReadStage(const JsonValue &json) {
	Members(json, {"id", "inputs", "ops", "outputs", "reads", "root", "tasks"}, "a stage");
	GraphStage stage;
	stage.id = Int(json, "id");
	stage.root = Int(json, "root");
	stage.tasks = Int(json, "tasks");
	if (stage.tasks < 1 || stage.tasks > kMaxStagePartitions) {
		Bad("a stage's tasks");
	}
	for (auto &op : json.Get("ops", JsonValue::Kind::ARRAY).array) {
		Members(op, {"mode", "op"}, "an operator");
		if (Int(op, "op") < 0) {
			Bad("an operator id");
		}
		auto &mode = op.Get("mode", JsonValue::Kind::STRING).string;
		auto parsed = mode == "whole" ? StageOpMode::WHOLE
		              : mode == "partial" ? StageOpMode::PARTIAL
		              : mode == "final"   ? StageOpMode::FINAL
		                                  : (Bad("an operator's mode"), StageOpMode::WHOLE);
		if (!stage.ops.emplace(Int(op, "op"), parsed).second) {
			Bad("an operator twice in one stage");
		}
	}
	if (!stage.ops.count(stage.root)) {
		Bad("a stage's root among its operators");
	}
	std::set<int64_t> read_ops;
	for (auto &read : json.Get("reads", JsonValue::Kind::ARRAY).array) {
		Members(read, {"cut", "keep", "op"}, "a read");
		StageRead out;
		out.op = Int(read, "op");
		if (!stage.ops.count(out.op)) {
			Bad("a read outside its stage");
		}
		if (!read_ops.insert(out.op).second) {
			Bad("a read twice");
		}
		if (auto cut = Nullable(read, "cut", JsonValue::Kind::OBJECT)) {
			Members(*cut, {"column", "ranges", "type"}, "a cut");
			StageCut c;
			c.column = cut->Get("column", JsonValue::Kind::STRING).string;
			c.type = cut->Get("type", JsonValue::Kind::STRING).string;
			for (auto &range : cut->Get("ranges", JsonValue::Kind::ARRAY).array) {
				Members(range, {"hi", "lo", "nulls"}, "a cut's range");
				c.ranges.push_back({NullableText(range, "lo"), NullableText(range, "hi"),
				                    range.Get("nulls", JsonValue::Kind::BOOLEAN).boolean});
			}
			if (static_cast<int64_t>(c.ranges.size()) != stage.tasks) {
				Bad("a cut with one range per task");
			}
			CheckRanges(c.ranges);
			out.cut = std::move(c);
		}
		auto &keeps = read.Get("keep", JsonValue::Kind::ARRAY).array;
		if (static_cast<int64_t>(keeps.size()) > kMaxStageReadKeeps) {
			Bad("a read with too many keeps");
		}
		for (auto &keep : keeps) {
			Members(keep, {"column", "hi", "lo", "type"}, "a read's keep");
			StageKeep k {keep.Get("column", JsonValue::Kind::STRING).string,
			             keep.Get("type", JsonValue::Kind::STRING).string, NullableText(keep, "lo"),
			             NullableText(keep, "hi")};
			if (k.lo.has_value() != k.hi.has_value()) {
				Bad("a keep with one bound");
			}
			out.keep.push_back(std::move(k));
		}
		stage.reads.push_back(std::move(out));
	}
	std::set<std::pair<int64_t, int64_t>> slots;
	for (auto &input : json.Get("inputs", JsonValue::Kind::ARRAY).array) {
		Members(input, {"exchange", "op", "slot"}, "an input");
		StageInput out {Int(input, "exchange"), Int(input, "op"), Int(input, "slot")};
		if (!stage.ops.count(out.op) || out.slot < 0) {
			Bad("an input outside its stage");
		}
		if (!slots.insert({out.op, out.slot}).second) {
			Bad("an input slot twice");
		}
		stage.inputs.push_back(out);
	}
	for (auto &output : json.Get("outputs", JsonValue::Kind::ARRAY).array) {
		if (output.kind != JsonValue::Kind::INTEGER) {
			Bad("an output");
		}
		if (std::find(stage.outputs.begin(), stage.outputs.end(), output.integer) != stage.outputs.end()) {
			Bad("an output twice");
		}
		stage.outputs.push_back(output.integer);
	}
	return stage;
}

//! The shares a graph runs shared: share ids below kMaxShareGroups, strictly increasing (sorted, each once). The
//! member must be there, an array, even when empty.
std::vector<int64_t> ReadShared(const JsonValue &json) {
	auto found = json.object.find("shared");
	if (found == json.object.end() || found->second.kind != JsonValue::Kind::ARRAY) {
		Bad("shared");
	}
	std::vector<int64_t> shared;
	for (auto &id : found->second.array) {
		if (id.kind != JsonValue::Kind::INTEGER || id.integer < 0 ||
		    id.integer >= static_cast<int64_t>(kMaxShareGroups) || (!shared.empty() && id.integer <= shared.back())) {
			Bad("shared");
		}
		shared.push_back(id.integer);
	}
	return shared;
}

GraphExchange ReadExchange(const JsonValue &json) {
	Members(json, {"cut", "from", "id", "keys", "kind", "partitions", "readers"}, "an exchange");
	GraphExchange exchange;
	exchange.id = Int(json, "id");
	auto &kind = json.Get("kind", JsonValue::Kind::STRING).string;
	exchange.kind = kind == "hash"        ? ExchangeKind::HASH
	                : kind == "range"     ? ExchangeKind::RANGE
	                : kind == "broadcast" ? ExchangeKind::BROADCAST
	                : kind == "gather"    ? ExchangeKind::GATHER
	                                      : (Bad("an exchange's kind"), ExchangeKind::GATHER);
	exchange.from = Int(json, "from");
	for (auto &key : json.Get("keys", JsonValue::Kind::ARRAY).array) {
		Members(key, {"col", "type"}, "an exchange key");
		if (Int(key, "col") < 0) {
			Bad("an exchange key's column");
		}
		// A key may repeat: a join on `a.x = b.y AND a.x = b.z` hashes a on [x, x] and b on [y, z] (Search.join's
		// hashedBoth), and matching rows hash alike.
		exchange.keys.push_back({Int(key, "col"), key.Get("type", JsonValue::Kind::STRING).string});
	}
	exchange.partitions = Int(json, "partitions");
	for (auto &reader : json.Get("readers", JsonValue::Kind::ARRAY).array) {
		if (reader.kind != JsonValue::Kind::INTEGER) {
			Bad("a reader");
		}
		if (std::find(exchange.readers.begin(), exchange.readers.end(), reader.integer) != exchange.readers.end()) {
			Bad("a reader twice");
		}
		exchange.readers.push_back(reader.integer);
	}
	if (auto cut = Nullable(json, "cut", JsonValue::Kind::OBJECT)) {
		Members(*cut, {"ranges", "type"}, "an exchange's cut");
		StageCut c;
		c.type = cut->Get("type", JsonValue::Kind::STRING).string;
		for (auto &range : cut->Get("ranges", JsonValue::Kind::ARRAY).array) {
			Members(range, {"hi", "lo", "nulls"}, "a cut's range");
			c.ranges.push_back({NullableText(range, "lo"), NullableText(range, "hi"),
			                    range.Get("nulls", JsonValue::Kind::BOOLEAN).boolean});
		}
		if (c.ranges.empty()) {
			Bad("a range exchange's ranges");
		}
		CheckRanges(c.ranges);
		exchange.cut = std::move(c);
	}
	return exchange;
}

// ---- rendering ----------------------------------------------------------------------------------------

std::string Ident(const std::string &name) {
	std::string out = "\"";
	for (auto c : name) {
		out += c;
		if (c == '"') {
			out += '"';
		}
	}
	return out + "\"";
}

std::string Literal(const std::string &text) {
	std::string out = "'";
	for (auto c : text) {
		out += c;
		if (c == '\'') {
			out += '\'';
		}
	}
	return out + "'";
}

//! The bounds of `range` of a cut of type `type` over `column` (SQL text), without its NULLs: lo <= column < hi, an
//! absent bound open; empty when the range is open at both ends. A cut read keeps the rows it holds; a range exchange
//! sends the rows it holds to the range's task, so a value goes where the cut read of the same family holds it.
std::string RangeBounds(const std::string &column, const std::string &type, const CutRange &range) {
	std::vector<std::string> bounds;
	if (range.lo) {
		bounds.push_back(column + " >= CAST(" + Literal(*range.lo) + " AS " + type + ")");
	}
	if (range.hi) {
		bounds.push_back(column + " < CAST(" + Literal(*range.hi) + " AS " + type + ")");
	}
	if (bounds.empty()) {
		return "";
	}
	return "(" + bounds[0] + (bounds.size() > 1 ? " AND " + bounds[1] : "") + ")";
}

std::string Col(int64_t id) {
	return "c" + std::to_string(id);
}

//! A built-in function or operator, qualified as the exporter qualifies them, so that no macro can shadow it.
std::string Builtin(const std::string &name) {
	return "\"system\".main." + Ident(name);
}

std::string IssueDetail(const vector<LogicalPlanVerificationIssue> &issues) {
	if (issues.empty()) {
		return "export";
	}
	auto &issue = issues[0];
	auto out = StringUtil::Lower(EnumUtil::ToString(issue.code));
	if (issue.construct) {
		auto &construct = *issue.construct;
		if (construct.logical_operator) {
			out += " " + EnumUtil::ToString(*construct.logical_operator);
		} else if (construct.expression) {
			out += " " + EnumUtil::ToString(*construct.expression);
		} else if (construct.identifier &&
		           construct.type == LogicalPlanVerificationConstructType::EXPORT_FEATURE) {
			out += " " + *construct.identifier;
		}
	}
	return out;
}

template <class T>
T Exported(LogicalPlanVerificationResult<T> result) {
	if (result.HasError()) {
		throw StageRefusal("unrenderable", IssueDetail(result.GetIssues()));
	}
	return std::move(result.GetValue());
}

//! The columns a statement answers, bound without running it.
struct Bound {
	vector<LogicalType> types;
	vector<Identifier> names;
};

Bound BindSql(ClientContext &context, const std::string &sql) {
	Bound out;
	try {
		Parser parser(context);
		parser.ParseQuery(sql);
		if (parser.statements.size() != 1) {
			throw StageRefusal("unrenderable", "statement count");
		}
		auto binder = Binder::CreateBinder(context);
		auto bound = binder->Bind(*parser.statements[0]);
		out.types = bound.types;
		out.names = bound.names;
	} catch (StageRefusal &) {
		throw;
	} catch (std::exception &error) {
		// Only an interrupt, a fatal error or running out of memory is not the statement's. An internal error from the
		// binder is a refusal here: this binder is called outside any ClientContext transaction wrapper, so catching it
		// keeps it from reaching ApplyInvalidationPolicy, which in DuckDB 2.0.1 would invalidate the transaction for it
		// (only a fatal error invalidates the database).
		ErrorData data(error);
		auto type = data.Type();
		if (!dynamic_cast<Exception *>(&error) || type == ExceptionType::INTERRUPT || type == ExceptionType::FATAL ||
		    type == ExceptionType::OUT_OF_MEMORY) {
			throw;
		}
		throw StageRefusal("unrenderable", "a task statement does not bind");
	}
	return out;
}

unique_ptr<QueryNode> ParseSelect(ClientContext &context, const std::string &sql) {
	Parser parser(context);
	parser.ParseQuery(sql);
	if (parser.statements.size() != 1 || parser.statements[0]->type != StatementType::SELECT_STATEMENT) {
		throw StageRefusal("unrenderable", "relation");
	}
	return std::move(parser.statements[0]->Cast<SelectStatement>().node);
}

//! The innermost SELECT reading a base table, and that table, inside `node`.
bool FindTable(QueryNode &node, SelectNode *&select, BaseTableRef *&table);

bool FindTableRef(TableRef &ref, SelectNode *owner, SelectNode *&select, BaseTableRef *&table) {
	switch (ref.type) {
	case TableReferenceType::BASE_TABLE:
		select = owner;
		table = &ref.Cast<BaseTableRef>();
		return true;
	case TableReferenceType::SUBQUERY:
		return FindTable(*ref.Cast<SubqueryRef>().subquery->node, select, table);
	case TableReferenceType::JOIN: {
		auto &join = ref.Cast<JoinRef>();
		return FindTableRef(*join.left, owner, select, table) || FindTableRef(*join.right, owner, select, table);
	}
	default:
		return false;
	}
}

bool FindTable(QueryNode &node, SelectNode *&select, BaseTableRef *&table) {
	if (node.type != QueryNodeType::SELECT_NODE) {
		return false;
	}
	auto &owner = node.Cast<SelectNode>();
	return owner.from_table && FindTableRef(*owner.from_table, &owner, select, table);
}

//! The columns of a stage's rows, as the exchanges it feeds carry them.
struct Schema {
	std::vector<std::string> names;
	vector<LogicalType> types;
};

class Renderer {
public:
	Renderer(ClientContext &context, FactsPlan &facts, const FactsIds &ids, const StageGraph &graph, std::string run,
	         std::optional<int64_t> snapshot)
	    : context_(context), facts_(facts), ids_(ids), graph_(graph), run_(std::move(run)), snapshot_(snapshot) {
		for (size_t i = 0; i < ids_.operators.size(); i++) {
			id_of_[ids_.operators[i]] = static_cast<int64_t>(i);
		}
	}

	std::vector<StageTask> Render() {
		std::vector<StageTask> tasks;
		StageCheck check(context_);
		for (auto &stage : graph_.stages) {
			stage_ = &stage;
			reached_reads_.clear();
			reached_inputs_.clear();
			CheckReads();
			auto final_stage = stage.id == graph_.final_stage;
			if (final_stage) {
				CheckFinalRoot();
			}
			for (int64_t task = 0; task < stage.tasks; task++) {
				task_ = task;
				auto body = RenderBody(final_stage);
				if (task == 0) {
					CheckReached();
				}
				std::string sql;
				if (final_stage) {
					sql = body;
					CheckFinal(BindSql(context_, sql));
				} else {
					if (task == 0) {
						LearnSchema(body);
					}
					sql = Send(body);
					BindSql(context_, sql);
				}
				tasks.push_back({stage.id, task, std::move(sql)});
			}
		}
		return tasks;
	}

private:
	[[noreturn]] static void BadGraph(const std::string &rule) {
		throw StageRefusal("bad stage graph", rule);
	}

	//! The operator a stage that runs `op` is rooted at: a materialized_cte is in no stage, so its body.
	static const LogicalOperator &StageRootAt(const LogicalOperator &op) {
		auto at = &op;
		while (at->type == LogicalOperatorType::LOGICAL_MATERIALIZED_CTE) {
			at = at->children[1].get();
		}
		return *at;
	}

	//! The final stage runs the plan's root (Assembly.graph: the root's plan is the last stage). Rooted lower, the
	//! operators above would be in no stage, and one that keeps its child's columns (a DISTINCT, a filter, a limit,
	//! an order) would be missing from an answer of the statement's own names and types.
	void CheckFinalRoot() const {
		auto found = id_of_.find(&StageRootAt(*facts_.plan));
		if (found == id_of_.end() || found->second != stage_->root) {
			BadGraph("a final stage not rooted at the plan's root");
		}
	}

	//! A stage reads only gets.
	void CheckReads() const {
		for (auto &read : stage_->reads) {
			if (Op(read.op).type != LogicalOperatorType::LOGICAL_GET) {
				BadGraph("a read of an operator that is not a get");
			}
		}
	}

	//! Every read and input the stage lists is one its first task's statement reached (each task reaches the same
	//! ones).
	void CheckReached() const {
		for (auto &read : stage_->reads) {
			if (!reached_reads_.count(read.op)) {
				BadGraph("a read the stage does not reach");
			}
		}
		for (auto &input : stage_->inputs) {
			if (!reached_inputs_.count({input.op, input.slot})) {
				BadGraph("an input the stage does not reach");
			}
		}
	}

	LogicalOperator &Op(int64_t id) const {
		if (id < 0 || id >= static_cast<int64_t>(ids_.operators.size())) {
			throw StageRefusal("unrenderable", "an operator id outside the plan");
		}
		return *ids_.operators[static_cast<size_t>(id)];
	}

	int64_t IdOf(LogicalOperator &op) const {
		auto found = id_of_.find(&op);
		if (found == id_of_.end()) {
			throw StageRefusal("unrenderable", "an operator without facts");
		}
		return found->second;
	}

	int64_t ColumnId(const ColumnBinding &binding) const {
		auto found = ids_.columns.find({binding.table_index.index, binding.column_index.GetIndex()});
		if (found == ids_.columns.end()) {
			throw StageRefusal("unrenderable", "a column without facts");
		}
		return found->second;
	}

	vector<Identifier> NamesOf(LogicalOperator &op) const {
		vector<Identifier> names;
		for (auto &binding : op.GetColumnBindings()) {
			names.emplace_back(Col(ColumnId(binding)));
		}
		return names;
	}

	const StageInput *InputAt(int64_t op, int64_t slot) const {
		for (auto &input : stage_->inputs) {
			if (input.op == op && input.slot == slot) {
				return &input;
			}
		}
		return nullptr;
	}

	const StageRead *ReadOf(int64_t op) const {
		for (auto &read : stage_->reads) {
			if (read.op == op) {
				return &read;
			}
		}
		return nullptr;
	}

	std::optional<StageOpMode> ModeOf(int64_t op) const {
		auto found = stage_->ops.find(op);
		return found == stage_->ops.end() ? std::nullopt : std::optional<StageOpMode>(found->second);
	}

	//! The relation `op`'s rows come from when it is an edge of the stage, else nothing.
	std::optional<LogicalPlanSQLExportRelation> Edge(LogicalOperator &op) {
		if (op.type == LogicalOperatorType::LOGICAL_MATERIALIZED_CTE) {
			// In no stage: its definition feeds exchanges from a stage of its own, its body runs here.
			auto body = Exported(LogicalPlanSQLExporter::ExportWithSources(
			    context_, *op.children[1], Replacements(*op.children[1]), LogicalPlanSQLExportOptions()));
			return std::move(body);
		}
		auto id = IdOf(op);
		auto mode = ModeOf(id);
		if (!mode) {
			throw StageRefusal("unrenderable", "an operator outside its stage");
		}
		if (*mode == StageOpMode::WHOLE && op.type == LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY &&
		    Rolled(op.Cast<LogicalAggregate>()) && stage_->tasks > 1 && task_ == 0) {
			CheckWholeRolled(op);
		}
		if (*mode == StageOpMode::FINAL && op.type == LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY) {
			return FinalAggregate(op.Cast<LogicalAggregate>(), id);
		}
		if (*mode == StageOpMode::WHOLE && op.type == LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY &&
		    HoldsExactAverage(op.Cast<LogicalAggregate>())) {
			return WholeAggregate(op.Cast<LogicalAggregate>());
		}
		if (op.type == LogicalOperatorType::LOGICAL_CTE_REF) {
			auto input = InputAt(id, 0);
			if (!input) {
				throw StageRefusal("unrenderable", "a cte_ref without its input");
			}
			return Input(*input, op);
		}
		if (op.type == LogicalOperatorType::LOGICAL_GET) {
			// The planner reads every get it places (a whole read or a cut): one with no read would be planned as
			// nothing, so its rows' distribution is unknown.
			auto read = ReadOf(id);
			if (!read) {
				BadGraph("a get the stage does not read");
			}
			return Leaf(op.Cast<LogicalGet>(), *read);
		}
		return std::nullopt;
	}

	void Collect(LogicalOperator &op, vector<LogicalPlanSQLExportReplacement> &out) {
		if (auto edge = Edge(op)) {
			out.push_back({op, std::move(*edge)});
			return;
		}
		auto id = IdOf(op);
		for (idx_t slot = 0; slot < op.children.size(); slot++) {
			auto &child = *op.children[slot];
			if (auto input = InputAt(id, static_cast<int64_t>(slot))) {
				out.push_back({child, Input(*input, child)});
			} else {
				Collect(child, out);
			}
		}
	}

	vector<LogicalPlanSQLExportReplacement> Replacements(LogicalOperator &root) {
		vector<LogicalPlanSQLExportReplacement> out;
		Collect(root, out);
		return out;
	}

	//! `root` with its stage's edges replaced, its columns named `names`.
	std::string Export(LogicalOperator &root, vector<Identifier> names) {
		LogicalPlanSQLExportOptions options;
		options.output_names = std::move(names);
		auto relation =
		    Exported(LogicalPlanSQLExporter::ExportWithSources(context_, root, Replacements(root), options));
		return relation.query->ToString();
	}

	LogicalPlanSQLExportRelation Relation(const std::string &sql, LogicalOperator &op) {
		LogicalPlanSQLExportRelation relation;
		relation.query = ParseSelect(context_, sql);
		auto bindings = op.GetColumnBindings();
		for (idx_t i = 0; i < bindings.size(); i++) {
			relation.fields.push_back({bindings[i], op.types[i]});
		}
		return relation;
	}

	const GraphExchange &ExchangeOf(const StageInput &input) const {
		return graph_.exchanges[static_cast<size_t>(input.exchange)];
	}

	//! qod_input of the task's partition of `input`'s exchange, declared with the producer's columns.
	std::string InputCall(const StageInput &input, const Schema &schema) const {
		auto &exchange = ExchangeOf(input);
		auto partition = Partitioned(exchange.kind) ? task_ : 0;
		std::string columns;
		for (size_t i = 0; i < schema.names.size(); i++) {
			columns += (i ? ", " : "") + Ident(schema.names[i]) + " " + schema.types[i].ToString();
		}
		return Builtin("qod_input") + "(" + Literal(run_) + ", " + std::to_string(input.exchange) + ", " +
		       std::to_string(partition) + ", CAST(NULL AS STRUCT(" + columns + ")))";
	}

	const Schema &SchemaOf(const StageInput &input) const {
		auto found = schemas_.find(input.exchange);
		if (found == schemas_.end()) {
			throw StageRefusal("unrenderable", "an exchange read before it is written");
		}
		return found->second;
	}

	//! The definition of the CTE `ref` reads: a materialized CTE's child 0, or a share's cover.
	LogicalOperator &Definition(const LogicalCTERef &ref) const {
		auto found = ids_.cte_definitions.find(ref.cte_index.index);
		if (found == ids_.cte_definitions.end() || !found->second) {
			throw StageRefusal("unrenderable", "a cte_ref without its definition");
		}
		return *found->second;
	}

	//! The operator a stage whose rows `input` carries is rooted at (Assembly.rootOf): the final half's own
	//! partial half for an operator run as a final; a cte_ref's definition (a CteRead); otherwise the child the
	//! input replaces (a Move). A materialized_cte is in no stage, so a stage under one is rooted at its body.
	void CheckProducer(const StageInput &input) const {
		auto &owner = Op(input.op);
		const LogicalOperator *op = &owner;
		if (ModeOf(input.op) != StageOpMode::FINAL) {
			if (owner.type == LogicalOperatorType::LOGICAL_CTE_REF) {
				op = &Definition(owner.Cast<LogicalCTERef>());
			} else if (input.slot < static_cast<int64_t>(owner.children.size())) {
				op = owner.children[static_cast<size_t>(input.slot)].get();
			} else {
				throw StageRefusal("unrenderable", "an input at a slot its operator lacks");
			}
		}
		auto found = id_of_.find(&StageRootAt(*op));
		if (found == id_of_.end() || found->second != graph_.stages[static_cast<size_t>(ExchangeOf(input).from)].root) {
			BadGraph("an input from a stage rooted elsewhere");
		}
	}

	//! The rows `op` would give, read from the exchange: the producer's columns, positionally, named after
	//! `op`'s columns.
	std::string InputSql(const StageInput &input, LogicalOperator &op) {
		reached_inputs_.insert({input.op, input.slot});
		CheckProducer(input);
		auto &schema = SchemaOf(input);
		if (schema.types.size() != op.types.size()) {
			throw StageRefusal("stage_schema", "an exchange's width");
		}
		for (idx_t i = 0; i < op.types.size(); i++) {
			if (schema.types[i] != op.types[i]) {
				throw StageRefusal("stage_schema", "an exchange's column types");
			}
		}
		std::string names;
		auto bindings = op.GetColumnBindings();
		for (idx_t i = 0; i < bindings.size(); i++) {
			names += (i ? ", " : "") + Ident(Col(ColumnId(bindings[i])));
		}
		return "SELECT * FROM " + InputCall(input, schema) + " AS i(" + names + ")";
	}

	LogicalPlanSQLExportRelation Input(const StageInput &input, LogicalOperator &op) {
		return Relation(InputSql(input, op), op);
	}

	vector<unique_ptr<ParsedExpression>> ParseExpression(const std::string &text) {
		Parser parser(context_);
		return parser.ParseExpressionList(text);
	}

	//! The exporter names a table's columns by position (`AS r0(column0, ...)`, one alias per column of the table the
	//! re-plan bound now), and the task reads the table at the pin. The facts' hash carries names and types but no
	//! position, so DDL since the facts call can keep it and still move a column: a rename, a dropped column, the
	//! table dropped and created again in another order. The table at the pin, `table` as the task names it, must
	//! answer the bound table's columns: as many, and at each position the same name (compared exactly, stricter than
	//! DuckDB's binding) and type. The aliases, the cut column's among them, then read what binding by name at the pin
	//! reads. Else, or when the table at the pin does not bind (it did not exist then), `plan_drift`.
	void CheckPinnedColumns(LogicalGet &get, BaseTableRef &table) {
		auto probe = table.Copy();
		probe->alias = Identifier();
		probe->column_name_alias.clear();
		Bound pinned;
		try {
			pinned = BindSql(context_, "SELECT * FROM " + probe->ToString() + " LIMIT 0");
		} catch (StageRefusal &) {
			throw StageRefusal("plan_drift", "");
		}
		if (pinned.names.size() != get.names.size() || pinned.types.size() != get.returned_types.size()) {
			throw StageRefusal("plan_drift", "");
		}
		for (idx_t i = 0; i < get.names.size(); i++) {
			if (pinned.names[i].GetIdentifierName() != get.names[i].GetIdentifierName() ||
			    pinned.types[i] != get.returned_types[i]) {
				throw StageRefusal("plan_drift", "");
			}
		}
	}

	//! The get alone, its table pinned to the snapshot and, for a cut, read over the task's range only.
	LogicalPlanSQLExportRelation Leaf(LogicalGet &get, const StageRead &read) {
		reached_reads_.insert(read.op);
		if (get.at_clause) {
			throw StageRefusal("caller_time_travel", "");
		}
		auto relation = Exported(LogicalPlanSQLExporter::Export(context_, get));
		SelectNode *select = nullptr;
		BaseTableRef *table = nullptr;
		auto found = FindTable(*relation.query, select, table);
		// A DuckLake table is read at the run's snapshot by every task (the planner distributes only DuckLake gets,
		// and measures them at it): unpinned, each task would read the table as it is when the task runs. The
		// catalog's type is the facts' `kind` of the get. Any other catalog's table has no snapshot to pin.
		auto entry = get.GetTable();
		auto ducklake = entry && entry->ParentCatalog().GetCatalogType() == "ducklake";
		if (ducklake) {
			if (!snapshot_) {
				throw StageRefusal("bad spec", "snapshot");
			}
			if (!found) {
				throw StageRefusal("unrenderable", "a DuckLake read that names no table");
			}
		}
		if (found && snapshot_) {
			auto pin = ParseExpression(std::to_string(*snapshot_));
			table->at_clause = make_uniq<AtClause>(Identifier("VERSION"), std::move(pin[0]));
		}
		if (ducklake && pinned_reads_.insert(read.op).second) {
			CheckPinnedColumns(get, *table);
		}
		if (!read.cut && read.keep.empty()) {
			return relation;
		}
		if (!found || !select) {
			throw StageRefusal("unrenderable", read.cut ? "a cut of a read that names no table"
			                                            : "a keep of a read that names no table");
		}
		// Each keep and the task's range of the cut are ANDed into the read's WHERE: they only drop rows.
		std::vector<std::string> predicates;
		for (auto &keep : read.keep) {
			auto index = ColumnIndex(get, keep.column);
			if (index == get.names.size() || index >= table->column_name_alias.size()) {
				throw StageRefusal("unrenderable", "a keep column the table lacks");
			}
			if (task_ == 0) {
				CheckKeep(keep, get.returned_types[index]);
			}
			if (!keep.lo) {
				predicates.push_back("false");
			} else {
				auto column = Aliased(*table, index);
				predicates.push_back("(" + column + " >= CAST(" + Literal(*keep.lo) + " AS " + keep.type + ") AND " +
				                     column + " <= CAST(" + Literal(*keep.hi) + " AS " + keep.type + "))");
			}
		}
		if (read.cut) {
			auto &cut = *read.cut;
			auto index = ColumnIndex(get, cut.column);
			if (index == get.names.size() || index >= table->column_name_alias.size()) {
				throw StageRefusal("unrenderable", "a cut column the table lacks");
			}
			if (task_ == 0) {
				CheckBounds(cut, get.returned_types[index]);
			}
			auto column = Aliased(*table, index);
			auto &range = cut.ranges[static_cast<size_t>(task_)];
			auto bounds = RangeBounds(column, cut.type, range);
			if (bounds.empty()) {
				if (!range.nulls) {
					predicates.push_back(column + " IS NOT NULL");
				}
			} else {
				predicates.push_back(range.nulls ? "(" + bounds + " OR " + column + " IS NULL)" : bounds);
			}
		}
		for (auto &predicate : predicates) {
			auto parsed = ParseExpression(predicate);
			if (parsed.size() != 1) {
				throw StageRefusal("unrenderable", "a read's range");
			}
			if (select->where_clause) {
				select->where_clause = make_uniq<ConjunctionExpression>(
				    ExpressionType::CONJUNCTION_AND, std::move(select->where_clause), std::move(parsed[0]));
			} else {
				select->where_clause = std::move(parsed[0]);
			}
		}
		return relation;
	}

	//! The position of `name` among the get's columns, compared as DuckDB binds names; the column count when absent.
	static idx_t ColumnIndex(LogicalGet &get, const std::string &name) {
		idx_t index = get.names.size();
		for (idx_t i = 0; i < get.names.size(); i++) {
			if (StringUtil::CIEquals(get.names[i].GetIdentifierName(), name)) {
				index = i;
			}
		}
		return index;
	}

	//! The table's column at `index` as the task's statement names it: the table's alias, then the column's.
	static std::string Aliased(BaseTableRef &table, idx_t index) {
		return Ident(table.alias.GetIdentifierName()) + "." + Ident(table.column_name_alias[index].GetIdentifierName());
	}

	//! A keep is of its column's type, so that its bounds compare as the column's values do, and its bounds are
	//! values of that type with lo <= hi.
	void CheckKeep(const StageKeep &keep, const LogicalType &type) const {
		if (keep.type != type.ToString()) {
			BadGraph("a keep's type other than its column's");
		}
		if (!keep.lo) {
			return;
		}
		auto lo = Value(*keep.lo).TryCastAs(context_, type);
		auto hi = Value(*keep.hi).TryCastAs(context_, type);
		if (!lo || !hi) {
			BadGraph("a keep's bound not of its type");
		}
		if (*hi < *lo) {
			BadGraph("a keep's bounds out of order");
		}
	}

	//! A cut read's cut holds one range per task of its stage, and values CheckCutValues admits.
	void CheckBounds(const StageCut &cut, const LogicalType &type) const {
		if (static_cast<int64_t>(cut.ranges.size()) != stage_->tasks) {
			BadGraph("a cut's ranges");
		}
		CheckCutValues(cut, type);
	}

	//! A cut is of its column's type, so that its bounds order as the column's values compare, and its bounds are
	//! values of that type in order (equal bounds leave a range empty, which is no wrong row).
	void CheckCutValues(const StageCut &cut, const LogicalType &type) const {
		if (cut.type != type.ToString()) {
			BadGraph("a cut's type other than its column's");
		}
		std::vector<Value> bounds;
		for (size_t i = 0; i + 1 < cut.ranges.size(); i++) {
			if (!cut.ranges[i].hi) {
				BadGraph("a cut's bound not of its type");
			}
			auto value = Value(*cut.ranges[i].hi).TryCastAs(context_, type);
			if (!value) {
				BadGraph("a cut's bound not of its type");
			}
			bounds.push_back(*value);
		}
		for (size_t i = 0; i + 1 < bounds.size(); i++) {
			if (bounds[i + 1] < bounds[i]) {
				BadGraph("a cut's bounds out of order");
			}
		}
	}

	//! Whether `call` is the overload of its name that the final half merges (Search.decomposable): count_star with
	//! no argument, count with at most one, sum, min, max, avg, any_value, bool_and and bool_or with exactly one, and
	//! min and max typed as their argument. DuckDB 2.0.1 also registers min(arg, n) and max(arg, n), which answer the n
	//! smallest or largest as a list: a min or max of the partial lists keeps one task's list. A min or max DuckDB
	//! binds through a collation is arg_min or arg_max by name, and is not split.
	static bool Decomposable(const BoundAggregateExpression &call) {
		static const std::set<std::string> unary {"sum", "min", "max", "avg", "any_value", "bool_and", "bool_or"};
		auto name = call.Function().GetName().GetIdentifierName();
		auto &children = call.GetChildren();
		if (name == "count_star") {
			return children.empty();
		}
		if (name == "count") {
			return children.size() <= 1;
		}
		if (!unary.count(name) || children.size() != 1) {
			return false;
		}
		return (name != "min" && name != "max") || call.GetReturnType() == children[0]->GetReturnType();
	}

	//! The column a key reads, unwrapped from a cast (plan facts' KeyColumn); null for any other expression.
	static const Expression *KeyColumn(const Expression &expr) {
		if (expr.GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF) {
			return &expr;
		}
		if (BoundCastExpression::IsCast(expr)) {
			auto &child = BoundCastExpression::Child(expr.Cast<BoundFunctionExpression>());
			if (child.GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF) {
				return &child;
			}
		}
		return nullptr;
	}

	//! The planner splits a count of distinct values only alone (Search.aggregate's countDistinct): no group,
	//! one call, count, distinct, no filter, no order, over one column (cast or not).
	static bool LoneCountDistinct(const LogicalAggregate &aggregate) {
		if (!aggregate.groups.empty() || aggregate.expressions.size() != 1) {
			return false;
		}
		auto &call = aggregate.expressions[0]->Cast<BoundAggregateExpression>();
		auto &children = call.GetChildren();
		return call.Function().GetName().GetIdentifierName() == "count" && call.IsDistinct() && !call.GetFilter() &&
		       !call.GetOrderBys() && children.size() == 1 && KeyColumn(*children[0]);
	}

	//! More than one grouping set, or a GROUPING() call (Search.rolledUp).
	static bool Rolled(const LogicalAggregate &aggregate) {
		return aggregate.grouping_sets.size() > 1 || !aggregate.grouping_functions.empty();
	}

	//! A whole grouping-sets aggregate makes each set from the rows its task holds (Search.rolledUp). In a stage of
	//! more than one task, every task must then hold every row under it: read whole, or from a broadcast or a gather
	//! (the planner's Dist.Replicated). Over rows its tasks split (a cut read, a hash or range exchange's partitions),
	//! each task would answer the coarser sets and the grand total of its own rows only. Both of a whole aggregate's
	//! renderings pass through Edge, which calls this before either.
	void CheckWholeRolled(LogicalOperator &aggregate) const {
		std::function<void(LogicalOperator &)> walk = [&](LogicalOperator &op) {
			if (op.type == LogicalOperatorType::LOGICAL_MATERIALIZED_CTE) {
				// In no stage: its definition feeds exchanges from a stage of its own, its body runs here.
				walk(*op.children[1]);
				return;
			}
			auto id = IdOf(op);
			if (op.type == LogicalOperatorType::LOGICAL_GET) {
				auto read = ReadOf(id);
				if (read && read->cut) {
					BadGraph("a whole grouping-sets aggregate over rows its tasks split");
				}
			}
			// A cte_ref's rows are its input at slot 0.
			auto slots = op.type == LogicalOperatorType::LOGICAL_CTE_REF ? idx_t(1) : op.children.size();
			for (idx_t slot = 0; slot < slots; slot++) {
				if (auto input = InputAt(id, static_cast<int64_t>(slot))) {
					if (Partitioned(ExchangeOf(*input).kind)) {
						BadGraph("a whole grouping-sets aggregate over rows its tasks split");
					}
				} else if (slot < op.children.size()) {
					walk(*op.children[slot]);
				}
			}
		};
		walk(aggregate);
	}

	//! A split grouping-sets aggregate groups its partial half by every group and makes its sets in one final task
	//! (Search.rolledUp): its partials must gather (CheckPartialAggregate, FinalAggregate).
	static void CheckSplittable(const LogicalAggregate &aggregate) {
		auto distinct = false;
		for (auto &expression : aggregate.expressions) {
			auto &call = expression->Cast<BoundAggregateExpression>();
			auto name = call.Function().GetName().GetIdentifierName();
			if (!Decomposable(call) || (call.IsDistinct() && name != "count") || call.GetOrderBys()) {
				throw StageRefusal("unrenderable", "a split aggregate " + name);
			}
			distinct = distinct || call.IsDistinct();
		}
		if (distinct && !LoneCountDistinct(aggregate)) {
			BadGraph("a split count of distinct values not alone");
		}
	}

	//! The exchange a partial half sends into: the one its stage feeds (ReadStageGraph checks there is one).
	const GraphExchange &PartialExchange() const {
		return graph_.exchanges[static_cast<size_t>(stage_->outputs[0])];
	}

	//! Where an aggregate's partial results go, as the planner sends them (Search.aggregate): a count of distinct
	//! values over rows hashed on exactly its value (as keysOf casts it) into one stage, its counts gathered; a
	//! grouping-sets aggregate's gathered only (Search.rolledUp: a coarser set needs every task's rows); any other
	//! partial gathered, or hashed on its groups or some of them, in their order, typed as outputKeys types them.
	void CheckPartialAggregate(LogicalAggregate &aggregate) {
		auto &exchange = PartialExchange();
		if (Rolled(aggregate) && exchange.kind != ExchangeKind::GATHER) {
			BadGraph("a split grouping-sets aggregate that does not gather");
		}
		if (LoneCountDistinct(aggregate)) {
			if (exchange.kind != ExchangeKind::GATHER) {
				BadGraph("a split count of distinct values that does not gather");
			}
			auto &child = *aggregate.children[0];
			auto &argument = *aggregate.expressions[0]->Cast<BoundAggregateExpression>().GetChildren()[0];
			auto &column = KeyColumn(argument)->Cast<BoundColumnRefExpression>();
			auto bindings = child.GetColumnBindings();
			std::optional<std::string> type;
			for (idx_t i = 0; i < bindings.size(); i++) {
				if (bindings[i] == column.Binding()) {
					type = child.types[i].ToString();
				}
			}
			if (&column != &argument) {
				type = BoundCastExpression::TargetType(argument.Cast<BoundFunctionExpression>()).ToString();
			}
			// Only the input hashed right below the aggregate: a child already hashed on the value further down
			// (Search.hashed reusing a placement) is refused, conservatively.
			auto input = InputAt(IdOf(aggregate), 0);
			auto hashed = input && ExchangeOf(*input).kind == ExchangeKind::HASH ? &ExchangeOf(*input) : nullptr;
			if (!type || !hashed || hashed->keys.size() != 1 || hashed->keys[0].col != ColumnId(column.Binding()) ||
			    hashed->keys[0].type != *type) {
				BadGraph("a split count of distinct values over rows not hashed on its value");
			}
			return;
		}
		if (exchange.kind != ExchangeKind::HASH) {
			return;
		}
		// Hashed on its groups or on some of them, in their order, each as its own type: the final regroups by every
		// group, and rows equal on every group are equal on any of them, so each group's partials meet in one task
		// (Search.split hashes them on the groups an operator above partitions on).
		auto matched = !exchange.keys.empty() && exchange.keys.size() <= aggregate.groups.size();
		idx_t next = 0;
		for (idx_t k = 0; matched && k < exchange.keys.size(); k++) {
			auto &key = exchange.keys[k];
			auto found = false;
			while (!found && next < aggregate.groups.size()) {
				found = key.col == ColumnId(ColumnBinding(aggregate.group_index, ProjectionIndex(next))) &&
				        key.type == aggregate.types[next].ToString();
				next++;
			}
			matched = found;
		}
		if (!matched) {
			BadGraph("a partial aggregate hashed on other than its groups");
		}
	}

	//! What renders one aggregate call: its index, the call, its SQL over the child (read as q) and its column's name;
	//! it appends the call's select items to the last argument.
	using CallItems = std::function<void(idx_t, BoundAggregateExpression &, ParsedExpression &, const std::string &,
	                                     std::vector<std::string> &)>;

	//! ` GROUP BY GROUPING SETS (...)` over the select list's first items, by position; no set listed is one set of
	//! every group, as DuckDB reads it.
	static std::string GroupingSetsClause(const LogicalAggregate &aggregate) {
		auto sets = aggregate.grouping_sets;
		if (sets.empty()) {
			GroupingSet every;
			for (idx_t i = 0; i < aggregate.groups.size(); i++) {
				every.insert(ProjectionIndex(i));
			}
			sets.push_back(std::move(every));
		}
		std::string clause = " GROUP BY GROUPING SETS (";
		for (size_t s = 0; s < sets.size(); s++) {
			clause += s ? ", (" : "(";
			size_t n = 0;
			for (auto &position : sets[s]) {
				clause += (n++ ? ", " : "") + std::to_string(position.GetIndex() + 1);
			}
			clause += ")";
		}
		return clause + ")";
	}

	//! `aggregate` as SQL of its own over its child, read as q: the child's rows from the stage's input when it has
	//! one, else the child exported; then each group, then each call's items as `call_items` renders them. With
	//! `sets`, a grouping-sets aggregate (Rolled) adds each GROUPING() call and is grouped by position over its
	//! grouping sets; without, it is grouped by every group alone, as any other aggregate is (a split one's partial
	//! half, whose final half makes the sets).
	std::string AggregateSql(LogicalAggregate &aggregate, const CallItems &call_items, bool sets) {
		auto &child = *aggregate.children[0];
		auto input = InputAt(IdOf(aggregate), 0);
		auto child_sql = input ? InputSql(*input, child) : Export(child, NamesOf(child));
		auto child_bindings = child.GetColumnBindings();
		BoundExpressionSQLExportContext names;
		names.client_context = &context_;
		names.resolve_binding = [&](const ColumnBinding &binding) -> optional<ResolvedSQLColumnReference> {
			for (idx_t i = 0; i < child_bindings.size(); i++) {
				if (child_bindings[i] == binding) {
					return ResolvedSQLColumnReference {{Identifier("q"), Identifier(Col(ColumnId(binding)))},
					                                   child.types[i]};
				}
			}
			return {};
		};
		std::vector<std::string> items;
		std::vector<std::string> group_sql;
		for (idx_t i = 0; i < aggregate.groups.size(); i++) {
			group_sql.push_back(Exported(BoundExpressionSQLExporter::Export(*aggregate.groups[i], names))->ToString());
			auto name = Col(ColumnId(ColumnBinding(aggregate.group_index, ProjectionIndex(i))));
			items.push_back(group_sql.back() + " AS " + Ident(name));
		}
		for (idx_t i = 0; i < aggregate.expressions.size(); i++) {
			auto &call = aggregate.expressions[i]->Cast<BoundAggregateExpression>();
			auto exported = Exported(BoundExpressionSQLExporter::ExportAggregateCallAtPath(
			    call, names, LogicalPlanVerificationPath()));
			auto name = Col(ColumnId(ColumnBinding(aggregate.aggregate_index, ProjectionIndex(i))));
			call_items(i, call, *exported, name, items);
		}
		// The partial half of a split grouping-sets aggregate groups by every group: its final half makes the sets.
		auto rolled = sets && Rolled(aggregate);
		if (rolled && std::set<std::string>(group_sql.begin(), group_sql.end()).size() != group_sql.size()) {
			// GROUPING() names a group by its expression: two equal ones would leave it ambiguous.
			throw StageRefusal("unrenderable", "grouping sets over equal groups");
		}
		if (rolled) {
			for (idx_t i = 0; i < aggregate.grouping_functions.size(); i++) {
				std::string arguments;
				for (auto &position : aggregate.grouping_functions[i]) {
					arguments += (arguments.empty() ? "" : ", ") + group_sql[position.GetIndex()];
				}
				auto name = Col(ColumnId(ColumnBinding(aggregate.groupings_index, ProjectionIndex(i))));
				items.push_back("GROUPING(" + arguments + ") AS " + Ident(name));
			}
		}
		std::string group_by;
		if (rolled) {
			group_by = GroupingSetsClause(aggregate);
		} else {
			for (idx_t i = 0; i < aggregate.groups.size(); i++) {
				group_by += (i ? ", " : " GROUP BY ") + std::to_string(i + 1);
			}
		}
		std::string select;
		for (size_t i = 0; i < items.size(); i++) {
			select += (i ? ", " : "") + items[i];
		}
		return "SELECT " + select + " FROM (" + child_sql + ") AS q" + group_by;
	}

	//! `exported`, an aggregate call's SQL, under the name of another aggregate function: its arguments, DISTINCT,
	//! FILTER and ORDER BY kept.
	static std::string Renamed(ParsedExpression &exported, const std::string &function) {
		auto copy = exported.Copy();
		copy->Cast<FunctionExpression>().SetFunctionName(function);
		return copy->ToString();
	}

	//! An aggregate's partial half: per group (every group of a grouping-sets aggregate, its finest grouping), each
	//! aggregate's partial result (an avg as a sum and a count).
	std::string PartialAggregate(LogicalAggregate &aggregate) {
		CheckSplittable(aggregate);
		if (task_ == 0) {
			CheckPartialAggregate(aggregate);
		}
		return AggregateSql(aggregate, [](idx_t, BoundAggregateExpression &call, ParsedExpression &exported,
		                                  const std::string &name, std::vector<std::string> &items) {
			if (call.Function().GetName().GetIdentifierName() == "avg") {
				items.push_back(Renamed(exported, "sum") + " AS " + Ident(name + "_s"));
				items.push_back(Renamed(exported, "count") + " AS " + Ident(name + "_n"));
			} else {
				items.push_back(exported.ToString() + " AS " + Ident(name));
			}
		}, false);
	}

	//! The physical width of an average's argument when it is an integer or a DECIMAL, which avg.cpp sums exactly (16,
	//! 32, 64 or 128); 0 for any other argument.
	static int ExactAverageBits(const BoundAggregateExpression &call) {
		if (call.Function().GetName().GetIdentifierName() != "avg" || call.GetChildren().size() != 1) {
			return 0;
		}
		auto &argument = call.GetChildren()[0]->GetReturnType();
		if (!argument.IsNumeric()) {
			return 0;
		}
		switch (argument.InternalType()) {
		case PhysicalType::INT16:
			return 16;
		case PhysicalType::INT32:
			return 32;
		case PhysicalType::INT64:
			return 64;
		case PhysicalType::INT128:
			return 128;
		default:
			return 0;
		}
	}

	//! Whether `aggregate` holds a native average of an integer or a DECIMAL: one DuckDB's rewrite, which the facts
	//! run as the node does, left an avg.
	static bool HoldsExactAverage(const LogicalAggregate &aggregate) {
		for (auto &expression : aggregate.expressions) {
			if (ExactAverageBits(expression->Cast<BoundAggregateExpression>())) {
				return true;
			}
		}
		return false;
	}

	//! A whole aggregate holding a native average of an integer or a DECIMAL, written so that the task's node cannot
	//! decide that average again. DuckDB keeps an average native unless it proves its argument holds no NULL, and a
	//! task's SQL, written after the optimizers, can prove what the statement did not (a cut's range on the argument,
	//! a filter derived from a join's key), where DuckDB would rewrite it to SUM(x) / COUNT(x), another double. Each
	//! such average is its exact sum and count finished as avg.cpp finishes them (qod_avg_finalize): its native value.
	LogicalPlanSQLExportRelation WholeAggregate(LogicalAggregate &aggregate) {
		auto sql = AggregateSql(aggregate, [](idx_t, BoundAggregateExpression &call, ParsedExpression &exported,
		                                      const std::string &name, std::vector<std::string> &items) {
			auto bits = ExactAverageBits(call);
			if (bits) {
				items.push_back(Builtin(kAvgFinalizeFunction) + "(" + Renamed(exported, "sum") + ", " +
				                Renamed(exported, "count") + ", " + std::to_string(bits) + ") AS " + Ident(name));
			} else {
				items.push_back(exported.ToString() + " AS " + Ident(name));
			}
		}, true);
		// Relation trusts the columns to be the aggregate's own types: a group or a call DuckDB binds otherwise from
		// this SQL is refused, never passed on mistyped.
		if (BindSql(context_, sql).types != aggregate.types) {
			throw StageRefusal("stage_schema", "a whole aggregate");
		}
		return Relation(sql, aggregate);
	}

	//! An aggregate's final half: its partial results regrouped, cast to the aggregate's own types. A grouping-sets
	//! aggregate's are regrouped over its sets, with its GROUPING() calls over the partial's group columns, in the one
	//! task its partials gather into: the merge is associative, so grouping the merged partials by any set gives that
	//! set's rows.
	LogicalPlanSQLExportRelation FinalAggregate(LogicalAggregate &aggregate, int64_t id) {
		CheckSplittable(aggregate);
		auto input = InputAt(id, 0);
		if (!input) {
			throw StageRefusal("unrenderable", "a final aggregate without its input");
		}
		reached_inputs_.insert({input->op, input->slot});
		auto &schema = SchemaOf(*input);
		auto rolled = Rolled(aggregate);
		if (rolled && ExchangeOf(*input).kind != ExchangeKind::GATHER) {
			BadGraph("a split grouping-sets aggregate that does not gather");
		}
		std::vector<std::string> items;
		std::string group_by;
		for (idx_t i = 0; i < aggregate.groups.size(); i++) {
			auto name = Col(ColumnId(ColumnBinding(aggregate.group_index, ProjectionIndex(i))));
			items.push_back("q." + Ident(name));
			if (!rolled) {
				group_by += (i ? ", " : " GROUP BY ") + std::to_string(i + 1);
			}
		}
		auto groups = aggregate.groups.size();
		for (idx_t i = 0; i < aggregate.expressions.size(); i++) {
			auto &call = aggregate.expressions[i]->Cast<BoundAggregateExpression>();
			auto function = call.Function().GetName().GetIdentifierName();
			auto name = Col(ColumnId(ColumnBinding(aggregate.aggregate_index, ProjectionIndex(i))));
			auto column = "q." + Ident(name);
			auto type = aggregate.types[groups + i];
			std::string item;
			if (function == "count" || function == "count_star") {
				item = "CAST(COALESCE(" + Builtin("sum") + "(" + column + "), 0) AS " +
				       type.ToString() + ")";
			} else if (function == "sum") {
				item = "CAST(" + Builtin("sum") + "(" + column + ") AS " + type.ToString() + ")";
			} else if (function == "avg") {
				if (type.id() != LogicalTypeId::DOUBLE) {
					throw StageRefusal("unrenderable", "a split avg that is not DOUBLE");
				}
				auto sums = Builtin("sum") + "(q." + Ident(name + "_s") + ")";
				auto counts = Builtin("sum") + "(q." + Ident(name + "_n") + ")";
				// Finished as one node finishes it: an integer or a DECIMAL argument's sum is exact, and divided as
				// avg.cpp divides it, by its physical width (qod_avg_finalize); a DOUBLE one's in double.
				auto bits = ExactAverageBits(call);
				if (bits) {
					item = Builtin(kAvgFinalizeFunction) + "(" + sums + ", " + counts + ", " + std::to_string(bits) +
					       ")";
				} else {
					item = Builtin("/") + "(CAST(" + sums + " AS DOUBLE), CAST(" + counts + " AS DOUBLE))";
				}
			} else {
				item = Builtin(function) + "(" + column + ")";
			}
			items.push_back(item);
		}
		if (rolled) {
			for (idx_t i = 0; i < aggregate.grouping_functions.size(); i++) {
				std::string arguments;
				for (auto &position : aggregate.grouping_functions[i]) {
					auto group = Col(ColumnId(ColumnBinding(aggregate.group_index, position)));
					arguments += (arguments.empty() ? "" : ", ") + ("q." + Ident(group));
				}
				auto name = Col(ColumnId(ColumnBinding(aggregate.groupings_index, ProjectionIndex(i))));
				items.push_back("GROUPING(" + arguments + ") AS " + Ident(name));
			}
			group_by = GroupingSetsClause(aggregate);
		}
		std::string select;
		for (size_t i = 0; i < items.size(); i++) {
			select += (i ? ", " : "") + items[i];
		}
		return Relation("SELECT " + select + " FROM " + InputCall(*input, schema) + " AS q" + group_by, aggregate);
	}

	//! While it lives, a top-n or a limit keeps limit + offset rows from offset 0: its partial half.
	struct Widened {
		Widened(LogicalOperator &op) : op_(op) {
			if (op.type == LogicalOperatorType::LOGICAL_TOP_N) {
				auto &top = op.Cast<LogicalTopN>();
				limit_ = top.limit;
				offset_ = top.offset;
				top.limit = top.limit + top.offset;
				top.offset = 0;
				return;
			}
			auto &limit = op.Cast<LogicalLimit>();
			if (limit.limit_val.Type() != LimitNodeType::CONSTANT_VALUE ||
			    (limit.offset_val.Type() != LimitNodeType::UNSET &&
			     limit.offset_val.Type() != LimitNodeType::CONSTANT_VALUE)) {
				throw StageRefusal("unrenderable", "a split limit that is not constant");
			}
			auto offset =
			    limit.offset_val.Type() == LimitNodeType::CONSTANT_VALUE ? limit.offset_val.GetConstantValue() : 0;
			saved_limit_ = std::move(limit.limit_val);
			saved_offset_ = std::move(limit.offset_val);
			limit.limit_val = BoundLimitNode::ConstantValue(static_cast<int64_t>(saved_limit_.GetConstantValue() + offset));
			limit.offset_val = BoundLimitNode();
		}
		~Widened() {
			if (op_.type == LogicalOperatorType::LOGICAL_TOP_N) {
				auto &top = op_.Cast<LogicalTopN>();
				top.limit = limit_;
				top.offset = offset_;
				return;
			}
			auto &limit = op_.Cast<LogicalLimit>();
			limit.limit_val = std::move(saved_limit_);
			limit.offset_val = std::move(saved_offset_);
		}
		LogicalOperator &op_;
		idx_t limit_ = 0;
		idx_t offset_ = 0;
		BoundLimitNode saved_limit_;
		BoundLimitNode saved_offset_;
	};

	std::string RenderBody(bool final_stage) {
		auto &root = Op(stage_->root);
		auto mode = stage_->ops.at(stage_->root);
		if (mode == StageOpMode::PARTIAL) {
			if (root.type == LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY) {
				return PartialAggregate(root.Cast<LogicalAggregate>());
			}
			if (root.type == LogicalOperatorType::LOGICAL_TOP_N || root.type == LogicalOperatorType::LOGICAL_LIMIT) {
				// Search.splitInTwo gathers the kept rows: hashed, each final task would keep its own first rows.
				if (PartialExchange().kind != ExchangeKind::GATHER) {
					BadGraph("a partial top-n or limit that does not gather");
				}
				Widened widened(root);
				return Export(root, NamesOf(root));
			}
			throw StageRefusal("unrenderable", "a partial " + EnumUtil::ToString(root.type));
		}
		return Export(root, final_stage ? facts_.names : NamesOf(root));
	}

	//! The columns the stage passes on: bound from its first task, checked against the plan's unless the root
	//! is an aggregate's partial half, whose partial results the plan does not type.
	void LearnSchema(const std::string &body) {
		auto bound = BindSql(context_, body);
		auto &root = Op(stage_->root);
		auto partial_aggregate = stage_->ops.at(stage_->root) == StageOpMode::PARTIAL &&
		                         root.type == LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY;
		if (!partial_aggregate && bound.types != root.types) {
			throw StageRefusal("stage_schema", "stage " + std::to_string(stage_->id));
		}
		Schema schema;
		for (auto &name : bound.names) {
			schema.names.push_back(name.GetIdentifierName());
		}
		schema.types = bound.types;
		for (auto exchange : stage_->outputs) {
			schemas_[exchange] = schema;
		}
		body_schema_ = schema;
	}

	void CheckFinal(const Bound &bound) {
		if (bound.types != facts_.types || bound.names.size() != facts_.names.size()) {
			throw StageRefusal("stage_schema", "the final stage");
		}
		for (idx_t i = 0; i < bound.names.size(); i++) {
			if (bound.names[i].GetIdentifierName() != facts_.names[i].GetIdentifierName()) {
				throw StageRefusal("stage_schema", "the final stage");
			}
		}
	}

	//! The producer task: the stage's rows and one partition column per exchange, through qod_exchange_send.
	std::string Send(const std::string &body) {
		std::string partitions;
		std::string exchanges;
		for (size_t i = 0; i < stage_->outputs.size(); i++) {
			auto &exchange = graph_.exchanges[static_cast<size_t>(stage_->outputs[i])];
			std::string partition = "CAST(0 AS BIGINT)";
			auto key_of = [&](const ExchangeKey &key) {
				auto name = Col(key.col);
				if (std::find(body_schema_.names.begin(), body_schema_.names.end(), name) == body_schema_.names.end()) {
					throw StageRefusal("unrenderable", "an exchange key outside its stage's columns");
				}
				return "CAST(q." + Ident(name) + " AS " + key.type + ")";
			};
			if (exchange.kind == ExchangeKind::HASH) {
				std::string keys;
				for (size_t k = 0; k < exchange.keys.size(); k++) {
					keys += (k ? ", " : "") + key_of(exchange.keys[k]);
				}
				partition = "CAST(" + Builtin("%") + "(" + Builtin("hash") + "(" + keys + "), CAST(" +
				            std::to_string(exchange.partitions) + " AS UBIGINT)) AS BIGINT)";
			} else if (exchange.kind == ExchangeKind::RANGE) {
				auto &cut = *exchange.cut;
				if (task_ == 0) {
					CheckCutValues(cut, TransformStringToLogicalType(cut.type, context_));
				}
				// NULL keys go to task 0, whose range alone holds the NULLs; the ranges cover the type with open ends,
				// so every other key matches one WHEN, and a CASE with no match would answer NULL, which
				// qod_exchange_send refuses.
				auto key = key_of(exchange.keys[0]);
				partition = "CASE WHEN " + key + " IS NULL THEN CAST(0 AS BIGINT)";
				for (size_t r = 0; r < cut.ranges.size(); r++) {
					auto bounds = RangeBounds(key, cut.type, cut.ranges[r]);
					partition += " WHEN " + (bounds.empty() ? std::string("TRUE") : bounds) + " THEN CAST(" +
					             std::to_string(r) + " AS BIGINT)";
				}
				partition += " END";
			}
			partitions += ", " + partition + " AS " + Ident("qod_partition_" + std::to_string(exchange.id));
			exchanges += (i ? ", " : "") + std::to_string(exchange.id);
		}
		return "SELECT \"exchange\", \"partition\", CAST(" + Builtin("sum") + "(\"rows\") AS BIGINT) AS \"rows\", CAST(" +
		       Builtin("sum") + "(\"bytes\") AS BIGINT) AS \"bytes\", CAST(" + Builtin("sum") +
		       "(\"wire\") AS BIGINT) AS \"wire\" FROM " + Builtin("qod_exchange_send") + "((SELECT q.*" + partitions +
		       " FROM (" + body + ") AS q), " + Literal(run_) + ", [" + exchanges + "]) GROUP BY 1, 2 ORDER BY 1, 2";
	}

	ClientContext &context_;
	FactsPlan &facts_;
	const FactsIds &ids_;
	const StageGraph &graph_;
	std::string run_;
	std::optional<int64_t> snapshot_;
	std::map<const LogicalOperator *, int64_t> id_of_;
	std::map<int64_t, Schema> schemas_;
	const GraphStage *stage_ = nullptr;
	int64_t task_ = 0;
	Schema body_schema_;
	//! What the stage's first task reached of its reads (by get) and inputs (by operator and slot).
	std::set<int64_t> reached_reads_;
	std::set<std::pair<int64_t, int64_t>> reached_inputs_;
	//! The DuckLake reads (by get) whose columns at the pin were checked (CheckPinnedColumns).
	std::set<int64_t> pinned_reads_;
};

} // namespace

StageGraph ReadStageGraph(const JsonValue &json) {
	StageGraph graph;
	try {
		Members(json, {"exchanges", "final", "shared", "stages", "v"}, "the graph");
		if (Int(json, "v") != kStageGraphVersion) {
			Bad("version");
		}
		graph.shared = ReadShared(json);
		for (auto &stage : json.Get("stages", JsonValue::Kind::ARRAY).array) {
			graph.stages.push_back(ReadStage(stage));
		}
		for (auto &exchange : json.Get("exchanges", JsonValue::Kind::ARRAY).array) {
			graph.exchanges.push_back(ReadExchange(exchange));
		}
		graph.final_stage = Int(json, "final");
	} catch (std::invalid_argument &error) {
		auto text = std::string(error.what());
		throw std::invalid_argument(text.rfind("bad stage graph", 0) == 0 ? text : "bad stage graph: " + text);
	}
	auto stages = static_cast<int64_t>(graph.stages.size());
	auto exchanges = static_cast<int64_t>(graph.exchanges.size());
	if (stages > kMaxStageGraphStages) {
		Bad("too many stages");
	}
	// An exchange's id is its place in the list (checked below), and a task's directive takes no id past
	// kMaxStageExchangeId.
	if (exchanges > kMaxStageExchangeId + 1) {
		Bad("too many exchanges");
	}
	if (stages < 2 || graph.final_stage != stages - 1) {
		Bad("the final stage last");
	}
	for (int64_t i = 0; i < stages; i++) {
		if (graph.stages[static_cast<size_t>(i)].id != i) {
			Bad("stage ids in order");
		}
	}
	auto &final_stage = graph.stages.back();
	if (final_stage.tasks != 1 || !final_stage.outputs.empty()) {
		Bad("a final stage of one task feeding nothing");
	}
	for (int64_t e = 0; e < exchanges; e++) {
		auto &exchange = graph.exchanges[static_cast<size_t>(e)];
		if (exchange.id != e || exchange.from < 0 || exchange.from >= stages || exchange.readers.empty()) {
			Bad("an exchange's ids");
		}
		if (exchange.partitions < 1 || exchange.partitions > kMaxStagePartitions ||
		    (!Partitioned(exchange.kind) && exchange.partitions != 1)) {
			Bad("an exchange's partitions");
		}
		if (exchange.kind == ExchangeKind::HASH && exchange.keys.empty()) {
			Bad("a hash exchange's keys");
		}
		if (exchange.kind == ExchangeKind::RANGE && exchange.keys.size() != 1) {
			Bad("a range exchange's keys");
		}
		if (!Partitioned(exchange.kind) && !exchange.keys.empty()) {
			Bad("keys on an exchange that does not hash");
		}
		if (exchange.kind == ExchangeKind::RANGE && !exchange.cut) {
			Bad("a range exchange's cut");
		}
		if (exchange.kind == ExchangeKind::RANGE &&
		    static_cast<int64_t>(exchange.cut->ranges.size()) != exchange.partitions) {
			Bad("a range exchange's ranges");
		}
		if (exchange.kind != ExchangeKind::RANGE && exchange.cut) {
			Bad("a cut on an exchange that does not range");
		}
		auto &from = graph.stages[static_cast<size_t>(exchange.from)].outputs;
		if (std::find(from.begin(), from.end(), e) == from.end()) {
			Bad("an exchange its producer does not feed");
		}
		for (auto reader : exchange.readers) {
			if (reader <= exchange.from || reader >= stages) {
				Bad("a reader after its producer");
			}
			auto tasks = graph.stages[static_cast<size_t>(reader)].tasks;
			if ((Partitioned(exchange.kind) && tasks != exchange.partitions) ||
			    (exchange.kind == ExchangeKind::GATHER && tasks != 1)) {
				Bad("a reader's tasks");
			}
		}
	}
	for (auto &stage : graph.stages) {
		int64_t fed = 0;
		for (auto output : stage.outputs) {
			if (output < 0 || output >= exchanges || graph.exchanges[static_cast<size_t>(output)].from != stage.id) {
				Bad("an output");
			}
			fed += graph.exchanges[static_cast<size_t>(output)].partitions;
		}
		// qod_exchange_send answers one row per exchange and partition in one chunk, and refuses more.
		if (fed > kMaxSendPartitions) {
			Bad("a stage feeding too many partitions");
		}
		// Each task's directive lists one send per exchange its stage feeds and one read per exchange it reads (the
		// partition it reads of each), and takes at most kMaxStageDirectiveEntries of each (handle.hpp).
		std::set<int64_t> read;
		for (auto &input : stage.inputs) {
			read.insert(input.exchange);
		}
		if (static_cast<int64_t>(stage.outputs.size()) > kMaxStageDirectiveEntries ||
		    static_cast<int64_t>(read.size()) > kMaxStageDirectiveEntries) {
			Bad("a stage with too many exchanges");
		}
		for (auto &input : stage.inputs) {
			if (input.exchange < 0 || input.exchange >= exchanges) {
				Bad("an input's exchange");
			}
			auto &readers = graph.exchanges[static_cast<size_t>(input.exchange)].readers;
			if (std::find(readers.begin(), readers.end(), stage.id) == readers.end()) {
				Bad("an input of an exchange the stage does not read");
			}
		}
	}
	// Every stage an exchange lists as a reader reads it (StageGraph.check: "lists a reader that does not read it").
	for (auto &exchange : graph.exchanges) {
		for (auto reader : exchange.readers) {
			auto &inputs = graph.stages[static_cast<size_t>(reader)].inputs;
			if (std::none_of(inputs.begin(), inputs.end(),
			                 [&](const StageInput &input) { return input.exchange == exchange.id; })) {
				Bad("a reader that does not read its exchange");
			}
		}
	}
	// An operator split in two: its partial half is the root of the stage that sends it; its final half reads exactly
	// that exchange, at the operator's own input; nothing else reads the partial results.
	auto partial_sent = [&](int64_t exchange) -> std::optional<int64_t> {
		auto &from = graph.stages[static_cast<size_t>(graph.exchanges[static_cast<size_t>(exchange)].from)];
		if (from.ops.at(from.root) == StageOpMode::PARTIAL) {
			return from.root;
		}
		return std::nullopt;
	};
	for (auto &stage : graph.stages) {
		for (auto &op : stage.ops) {
			if (op.second == StageOpMode::PARTIAL && op.first != stage.root) {
				Bad("a partial operator below its stage's root");
			}
			if (op.second == StageOpMode::FINAL) {
				auto input = std::find_if(stage.inputs.begin(), stage.inputs.end(), [&](const StageInput &in) {
					return in.op == op.first && in.slot == 0;
				});
				if (input == stage.inputs.end() || partial_sent(input->exchange) != op.first) {
					Bad("a final operator that does not read its partial's exchange");
				}
			}
		}
		for (auto &input : stage.inputs) {
			auto partial = partial_sent(input.exchange);
			if (partial && (input.op != *partial || input.slot != 0 || stage.ops.at(input.op) != StageOpMode::FINAL)) {
				Bad("a partial's exchange read other than by its final");
			}
		}
	}
	// Each operator runs once whole, or as a partial and a final in a later stage (StageGraph.check): an operator
	// run twice would answer its rows twice.
	std::map<int64_t, std::vector<std::pair<StageOpMode, int64_t>>> uses;
	for (auto &stage : graph.stages) {
		for (auto &op : stage.ops) {
			uses[op.first].push_back({op.second, stage.id});
		}
	}
	for (auto &use : uses) {
		auto &list = use.second;
		auto once = list.size() == 1 && list[0].first == StageOpMode::WHOLE;
		auto split = list.size() == 2 && list[0].first == StageOpMode::PARTIAL && list[1].first == StageOpMode::FINAL;
		if (!once && !split) {
			Bad("an operator that is neither whole in one stage nor a partial and a later final");
		}
	}
	// A partial half sends into one exchange, gathered or hashed (Search.aggregate's split and countDistinct,
	// Search.splitInTwo), from rows its tasks split between them: a cut read, or a hash exchange's partitions (the
	// planner's Dist.Spread comes only from those). Over rows every task holds (whole reads and broadcasts), its
	// final would count them once per task.
	// The same holds of any stage: a stage of several tasks over rows every task holds would send, or answer, each
	// row once per task (Search.tasksOf gives more than one task only to a Dist.Spread).
	for (auto &stage : graph.stages) {
		auto partial = stage.ops.at(stage.root) == StageOpMode::PARTIAL;
		if (partial) {
			if (stage.outputs.size() != 1) {
				// No graph that passes the rules above is known to reach this (a second output's reader is refused
				// "a partial's exchange read other than by its final"). Kept as the guard of outputs[0] below.
				Bad("a partial stage that does not feed one exchange");
			}
			auto kind = graph.exchanges[static_cast<size_t>(stage.outputs[0])].kind;
			if (kind == ExchangeKind::BROADCAST || kind == ExchangeKind::RANGE) {
				Bad("a partial's exchange that neither gathers nor hashes");
			}
		}
		auto cut = std::any_of(stage.reads.begin(), stage.reads.end(),
		                       [](const StageRead &read) { return read.cut.has_value(); });
		auto split_input = std::any_of(stage.inputs.begin(), stage.inputs.end(), [&](const StageInput &input) {
			return Partitioned(graph.exchanges[static_cast<size_t>(input.exchange)].kind);
		});
		if (stage.tasks > 1 && !cut && !split_input) {
			Bad(partial ? "a partial over rows every task holds" : "a stage of several tasks over rows every task holds");
		}
	}
	return graph;
}

//! A type an exchange key or a cut names is written into the task statements (`CAST(... AS <type>)`). It is read
//! as DuckDB reads a column's type (one column, no default, no generated expression, no collation) and the
//! statement carries the parsed type's own text, never the graph's, so that nothing but a type reaches it and a
//! spelling DuckDB writes otherwise (`TIMESTAMPTZ` as `TIMESTAMP WITH TIME ZONE`) still reads. Empty when the text
//! is not exactly one type.
std::optional<std::string> NormalizedType(ClientContext &context, const std::string &text) {
	try {
		Parser parser(context);
		auto columns = parser.ParseColumnList("dummy " + text);
		if (columns.LogicalColumnCount() != 1) {
			return std::nullopt;
		}
		auto &column = columns.GetColumn(LogicalIndex(0));
		if (column.HasDefaultValue() || column.Generated()) {
			return std::nullopt;
		}
		auto type = TransformStringToLogicalType(text, context);
		auto written = type.ToString();
		if (StringUtil::Contains(StringUtil::Upper(text), "COLLATE") ||
		    StringUtil::Contains(StringUtil::Upper(written), "COLLATE") ||
		    TransformStringToLogicalType(written, context) != type) {
			return std::nullopt;
		}
		return written;
	} catch (std::exception &) {
		return std::nullopt;
	}
}

std::vector<StageTask> RenderStages(ClientContext &context, FactsPlan &facts, const FactsIds &ids,
                                    const StageGraph &graph, const std::string &run, std::optional<int64_t> snapshot) {
	// The writer works on a copy whose key and cut types are the parsed types' own text.
	StageGraph normalized = graph;
	for (auto &exchange : normalized.exchanges) {
		for (auto &key : exchange.keys) {
			auto type = NormalizedType(context, key.type);
			if (!type) {
				throw StageRefusal("bad stage graph", "an exchange key's type");
			}
			key.type = *type;
		}
		if (exchange.cut) {
			auto type = NormalizedType(context, exchange.cut->type);
			if (!type) {
				throw StageRefusal("bad stage graph", "a range exchange's type");
			}
			exchange.cut->type = *type;
			if (exchange.keys[0].type != *type) {
				throw StageRefusal("bad stage graph", "a range exchange's key not of its cut's type");
			}
		}
	}
	for (auto &stage : normalized.stages) {
		for (auto &read : stage.reads) {
			if (read.cut) {
				auto type = NormalizedType(context, read.cut->type);
				if (!type) {
					throw StageRefusal("bad stage graph", "a cut's type");
				}
				read.cut->type = *type;
			}
			for (auto &keep : read.keep) {
				auto type = NormalizedType(context, keep.type);
				if (!type) {
					throw StageRefusal("bad stage graph", "a keep's type");
				}
				keep.type = *type;
			}
		}
	}
	if (!facts.plan) {
		throw StageRefusal("unrenderable", "no plan");
	}
	// The shares the graph takes, spliced in before anything reads the plan: each consumer runs through its
	// compensation, whose cte_ref reads the cover from its own stage.
	ApplyShares(facts, ids, normalized.shared);
	return Renderer(context, facts, ids, normalized, run, snapshot).Render();
}

} // namespace qod
