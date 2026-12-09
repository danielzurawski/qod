#pragma once

// Stage SQL (the distributed SELECT engine, plan 3): the statement of every task of a stage graph, rendered
// over the plan the facts call described (plan_facts.hpp), so that its operator and column ids name what the
// graph names. DuckDB's own plan SQL exporter (LogicalPlanSQLExporter::ExportWithSources) writes each stage;
// qod-node supplies the relations at the stage's edges:
//   - a get the stage reads (`reads`): the get exported alone, its table read AT (VERSION => <pin>) and, for a
//     cut, only its task's range of the cut column; with keeps, only the rows inside each keep's key range
//     (`col >= CAST(lo AS type) AND col <= CAST(hi AS type)`, or `false` for a keep with no bound), ANDed with the
//     cut's range;
//   - an exchange input at child `slot` of operator `op`: system.main.qod_input('<run>', <exchange>,
//     <partition>, CAST(NULL AS STRUCT(<the producer's columns>))), the partition the task's number for a hash
//     or range exchange, 0 for a broadcast or a gather; a cte_ref is replaced by the input it reads;
//   - an aggregate's final half: the partial results regrouped (count summed, sum summed, min of the minima,
//     ..., avg as the sum of the sums over the sum of the counts);
//   - a materialized_cte, which is in no stage: its body.
// A shared scan (shared_scans.hpp) the graph names in `shared` is applied first: each of its consumers in the plan is
// replaced by its compensation, which reads the cover through a cte_ref; the cover is a CTE definition, rendered once,
// in a stage of its own, and every compensation's cte_ref is an exchange input, as any CTE's.
// A stage root run as a partial: an aggregate's partial results per group, or a top-n or limit that keeps
// limit + offset rows. A producer task is SELECT exchange, partition, rows, bytes, wire over
// system.main.qod_exchange_send((<stage> plus one partition column per exchange), '<run>', [<exchanges>]); a
// hash exchange's partition is hash(CAST(<key> AS <type>), ...) % <partitions>; a range exchange's partition is a
// CASE over its cut's ranges, NULL keys in partition 0. Every column a stage passes on is named c<column id>. The
// final stage answers the planning call's names and types.
//
// The writer binds every task (StageCheck), and refuses `stage_schema` when a stage's columns differ from the
// plan's, or the final stage's names and types from the planning call's.

#include "plan_facts.hpp"

#include "duckdb.hpp"

#include <cstdint>
#include <map>
#include <optional>
#include <stdexcept>
#include <string>
#include <vector>

namespace qod {

//! The stage graph format this writer reads (plan 2's StageGraph.Version). v3 adds `shared`.
constexpr int64_t kStageGraphVersion = 3;
//! The most keeps one read holds (StageGraph.MaxKeeps), as many as a planning asks key ranges.
constexpr int64_t kMaxStageReadKeeps = 8;
//! The most stages a graph may hold: with at most kMaxStagePartitions tasks each, a writer call renders at most
//! 65536 statements.
constexpr int64_t kMaxStageGraphStages = 256;

enum class StageOpMode { WHOLE, PARTIAL, FINAL };
enum class ExchangeKind { HASH, RANGE, BROADCAST, GATHER };

//! A hash or range exchange: partition p goes to task p of each reader, every reader running one task per partition.
inline bool Partitioned(ExchangeKind kind) {
	return kind == ExchangeKind::HASH || kind == ExchangeKind::RANGE;
}

//! One task's range of a cut: lo <= column < hi, an absent bound open, plus the NULLs when `nulls`.
struct CutRange {
	std::optional<std::string> lo;
	std::optional<std::string> hi;
	bool nulls = false;
};

struct StageCut {
	std::string column;
	std::string type;
	std::vector<CutRange> ranges;
};

//! A key range every task of a read keeps: lo <= column <= hi, or no row at all when both bounds are absent.
struct StageKeep {
	std::string column;
	std::string type;
	std::optional<std::string> lo;
	std::optional<std::string> hi;
};

struct StageRead {
	int64_t op = 0;
	std::optional<StageCut> cut;
	std::vector<StageKeep> keep;
};

struct StageInput {
	int64_t exchange = 0;
	int64_t op = 0;
	int64_t slot = 0;
};

struct GraphStage {
	int64_t id = 0;
	int64_t root = 0;
	int64_t tasks = 0;
	std::map<int64_t, StageOpMode> ops;
	std::vector<StageRead> reads;
	std::vector<StageInput> inputs;
	std::vector<int64_t> outputs;
};

struct ExchangeKey {
	int64_t col = 0;
	std::string type;
};

struct GraphExchange {
	int64_t id = 0;
	ExchangeKind kind = ExchangeKind::GATHER;
	int64_t from = 0;
	std::vector<ExchangeKey> keys;
	int64_t partitions = 1;
	std::vector<int64_t> readers;
	//! A range exchange's cut (its `column` empty): task i of each reader receives the rows whose key lies in range i.
	std::optional<StageCut> cut;
};

struct StageGraph {
	std::vector<GraphStage> stages;
	std::vector<GraphExchange> exchanges;
	int64_t final_stage = 0;
	//! The shares the plan runs shared (facts `shares[i].id`), sorted, each once.
	std::vector<int64_t> shared;
};

//! Reads a stage graph (format version 3) strictly, as the manager's own output: every object holds exactly its
//! members, of their kinds (a member the format allows to be null must be there all the same), ids and counts in their
//! ranges (`shared`: share ids below kMaxShareGroups, strictly increasing), nothing listed twice but an exchange key (a
//! join on `a.x = b.y AND a.x = b.z` hashes a on [x, x]). Then checks what rendering relies on, as plan 2's planner
//! writes it: ids in order, stages in graph order with the final one last (one task, no outputs), each input on an
//! exchange the stage reads, every stage an exchange lists as a reader reading it, a hash or range exchange's readers
//! running one task per partition, keys only on a hash or range exchange, a range exchange's one key, its cut with one
//! range per partition (as a cut read's ranges), and a cut on no other exchange, a cut's ranges one per task covering
//! the column once in task order (the first open below and alone holding the NULLs, the last open above, each starting
//! where the one before ends), a read's keeps with both bounds or none, at most kMaxStageReadKeeps, each operator run
//! once whole or split in two (its partial half the root of the stage that sends it, its final half in a later stage
//! reading exactly that exchange at the operator's input, nothing else reading it), each partial half sending into one
//! exchange, gathered or hashed, every stage of more than one task running over rows its tasks split between them (a
//! cut read or a hash or range input), no more exchanges than a directive's ids name (kMaxStageExchangeId + 1), no
//! stage feeding more partitions than one qod_exchange_send takes (kMaxSendPartitions) and no stage feeding or reading
//! more exchanges than its tasks' directives list (kMaxStageDirectiveEntries each).
//! Throws std::invalid_argument("bad stage graph: <rule>").
StageGraph ReadStageGraph(const JsonValue &graph);

//! A writer refusal: `code` is unrenderable, stage_schema, bad stage graph, bad spec (a DuckLake read with no
//! snapshot), caller_time_travel or plan_drift (a DuckLake table whose columns at the snapshot are not the bound
//! table's, with no detail); the detail names an operator type, an expression class, an exporter issue or a member,
//! never the statement's text.
class StageRefusal : public std::runtime_error {
public:
	StageRefusal(const std::string &code, const std::string &detail)
	    : std::runtime_error("QoD: " + code + (detail.empty() ? "" : ": " + detail)), code_(code) {
	}
	const std::string &Code() const {
		return code_;
	}

private:
	std::string code_;
};

struct StageTask {
	int64_t stage = 0;
	int64_t task = 0;
	std::string sql;
};

//! Every task's statement, stage by stage in graph order, each bound and checked. `facts` is the plan DescribePlanFacts
//! described into `ids`; `snapshot` pins every table read; with none a DuckLake table's read is refused `bad spec:
//! snapshot` (each task would read its own current snapshot) and any other catalog's table is read as the session reads
//! it. A DuckLake table is read by position at the snapshot, so it is refused `plan_drift` unless the table at the
//! snapshot binds and holds the bound table's columns in order, each of the same name (compared exactly) and type.
//! Refuses `bad stage graph` first for an exchange key's, a cut's or a keep's type that DuckDB does not read as exactly
//! one type (no second column, default, generated expression or collation); each is written into the task statements,
//! which carry the parsed type's own text, never the graph's (`TIMESTAMPTZ` reads, and is written `TIMESTAMP WITH TIME
//! ZONE`). Then the shares the graph names in `shared` are spliced into `facts.plan` (ApplyShares, so `facts` serves no
//! other rendering), refused `bad stage graph: shared` for one the facts do not offer: the plan rendered is the
//! statement with those consumers run through their compensations, each cover a CTE definition
//! (FactsIds::cte_definitions). Then, over the plan, for what the graph alone cannot show: a final stage not rooted at
//! the plan's root, a read of an operator that is not a get, a get the stage reaches but does not read, a read or an
//! input the stage does not reach, an input whose producer stage is not rooted at the operator it replaces (for a
//! cte_ref, its CTE's definition; for a final half, the operator itself), a cut or a keep of another type than its
//! column's or with bounds not of that type or out of order, and a partial half the planner would not send so: a count
//! of distinct values split but not alone, not over rows hashed right below it on exactly its value, or not gathered;
//! another partial aggregate hashed on other than exactly its groups; a partial top-n or limit not gathered. Needs an
//! active transaction on `context`. Throws StageRefusal.
std::vector<StageTask> RenderStages(duckdb::ClientContext &context, FactsPlan &facts, const FactsIds &ids,
                                    const StageGraph &graph, const std::string &run,
                                    std::optional<int64_t> snapshot);

} // namespace qod
