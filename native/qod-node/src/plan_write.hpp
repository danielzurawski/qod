#pragma once

// qod_plan_write (the distributed SELECT engine, plan 3): the manager's call, as the system principal after the
// pool's USE, that turns a run's stage graph into the statement of every task. Its one argument is the spec:
//   {"v": 1, "sql": "<the caller's statement>", "snapshot": <DuckLake snapshot id>|null,
//    "clock": {"start": <micros>, "timeZone": "<name>", "calendar": "<name>"}, "hash": "<the facts' hash>",
//    "columnPolicies": [{"catalog", "schema", "table", "column"}...], "graph": <stage graph v3>, "run": "<32 hex>"}
// The spec's top-level members come in ascending byte order of their names (what circe's sorted printer writes):
// every refusal of the call is quoted with the head of its text, and the statement is written late, so it never is.
// It plans the statement again under the facts' clock (ClockPin) and the caller's masked columns, refuses
// `plan_drift` when the facts it gets hash otherwise than `hash`, or when a DuckLake table read at `snapshot` does
// not hold the re-planned table's columns in order by name and type (the task reads it by position, and the hash
// has no position), renders every task (stage_sql.hpp) and answers one row per task: (stage BIGINT, task BIGINT,
// sql VARCHAR), stage by stage in graph order. Every other principal, superusers included, is refused. Refusals read
// "QoD: <code>[: <detail>]": plan_drift, a facts refusal code, bad stage graph, unrenderable, stage_schema,
// caller_time_travel; none quotes the statement. A null `snapshot` over a DuckLake table is refused
// `bad spec: snapshot`: each task would read its own current snapshot. An error of DuckDB's own while rendering
// answers `unrenderable` with no detail.

#include "authz.hpp"

#include "duckdb.hpp"
#include "duckdb/main/extension/extension_loader.hpp"

#include <memory>

namespace qod {

constexpr const char *kPlanWriteFunction = "qod_plan_write";
constexpr const char *kPlanWriteRefused = "QoD: function qod_plan_write is internal";
//! The spec version qod_plan_write reads.
constexpr int64_t kPlanWriteSpecVersion = 1;

void RegisterPlanWrite(duckdb::ExtensionLoader &loader, std::shared_ptr<NodeAuthz> authz);

} // namespace qod
