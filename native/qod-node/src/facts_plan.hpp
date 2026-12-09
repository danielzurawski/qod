#pragma once

// The caller's statement planned again for its plan facts (plan facts v2, the distributed SELECT engine's
// plan 1): parsed and bound with a fresh binder, so none of the node's planner hooks runs and the plan holds
// no policy boundary, decorrelated as DuckDB's planner does, then optimized by an allowlist of DuckDB's own
// optimizers called directly, in RunBuiltInOptimizers' order. Only rewrites that hold for any data and leave a
// plan SQL can express are run: statistics never change an answer here (the two
// optimizers that read estimates only choose an order).

#include "duckdb.hpp"
#include "duckdb/common/enums/optimizer_type.hpp"
#include "duckdb/planner/binder.hpp"
#include "duckdb/planner/logical_operator.hpp"
#include "duckdb/transaction/meta_transaction.hpp"

#include <functional>
#include <stdexcept>
#include <string>
#include <vector>

namespace qod {

//! A CONSISTENT_WITHIN_QUERY call over constants (current_date, now(), ...) as the facts call evaluated it:
//! the value every stage renders, so that each task sees the planning call's.
struct TimeValue {
	std::string function;
	std::vector<std::string> args;
	std::string type;
	std::string value;
};

//! What every clock read of a statement folds from: the transaction's start, which now(), current_date,
//! localtimestamp and their kin read, and the session's TimeZone and Calendar, which ICU's time zone and calendar
//! functions and casts read. The facts carry it as `clock`; plan 3's writer binds the statement again under it
//! (ClockPin), so every clock read, in the caller's text or in a view, macro or default, folds to the constants
//! the facts call folded and the hash holds.
struct FactsClock {
	//! MetaTransaction::start_timestamp, microseconds since the epoch.
	int64_t start = 0;
	//! The session's TimeZone and Calendar, "" when no loaded extension declares the setting (no ICU).
	std::string time_zone;
	std::string calendar;
};

//! The clock of `context`'s current transaction and session. Needs an active transaction.
FactsClock ClockOf(duckdb::ClientContext &context);

//! For as long as it lives, `context`'s current transaction starts at `clock.start` and its session reads
//! `clock.time_zone` and `clock.calendar`: a statement bound under it folds every clock read to what a facts
//! call answering `clock` folded. A zone or a calendar goes through the setting's own check, as SET does (an
//! unknown one throws, and the pin then leaves nothing changed); an empty one, a setting no loaded extension
//! declares, and one whose checked value the session already reads are left as they are, so a clock equal to the
//! session's own sets nothing the row and column policy binders would refuse as a session's override. A setting
//! that carries an ExtensionOptionInfo (an OnSet hook SET would run) is refused with an InvalidInputException
//! naming it, as the pin cannot do what SET does. All three are put back when the pin ends, a throw from the bind
//! included, and a declared setting the pin left as it was too, so that a SET run under the pin is undone.
//!
//! Precondition: an active transaction when the pin is made, meant to last the pin's whole life. If that
//! transaction ends while the pin lives, the pin does not touch it again: its start is put back only while the
//! context's active transaction is the same MetaTransaction (same address) and still starts at the pinned
//! instant; the settings, which belong to the session, are put back whatever became of it.
class ClockPin {
public:
	ClockPin(duckdb::ClientContext &context, const FactsClock &clock);
	~ClockPin();

	//! From here on the pin puts nothing back, and its end touches neither the session nor the transaction: for an
	//! owner destroyed with its context, whose settings and transaction may already be gone.
	void Release();

	ClockPin(const ClockPin &) = delete;
	ClockPin &operator=(const ClockPin &) = delete;

private:
	struct Saved {
		duckdb::idx_t index;
		bool was_set;
		duckdb::Value value;
	};

	void Set(const char *name, const std::string &text);
	void Restore();

	duckdb::ClientContext &context_;
	//! The transaction the pin was made in, compared by address only: it may have ended.
	duckdb::MetaTransaction *transaction_;
	duckdb::timestamp_t start_;
	duckdb::timestamp_t pinned_;
	std::vector<Saved> saved_;
	bool released_ = false;
};

//! A setting DuckDB 2.0.1 reads when it parses, binds, plans or runs a statement, whose value changes the rows (or
//! the columns' types) the statement answers and which a stage task's SQL does not spell out: the task's statement
//! reads each at `value`, DuckDB's own default, whatever the worker's session or its node's GLOBAL value says
//! (SettingsPin), and the facts refuse a statement planned while one differs from it (SessionSettingRefusal). The
//! list is closed, audited against the 2.0.1 sources; a DuckDB bump must audit it again (plan_facts_test pins each
//! default). What is left out, and why, is in the comment over StageSettings() in facts_plan.cpp.
struct StageSetting {
	const char *name;
	//! DuckDB's default, as current_setting() prints it, compared ignoring case.
	const char *value;
	//! The setting holds a BOOLEAN; else a VARCHAR.
	bool boolean;
	//! The parser reads it, before a statement begins (ClientContext::GetParserOptions), so no pin made at a
	//! statement's start reaches it: a stage task runs only while it is at `value`. The check reads the value when
	//! the handle is installed and again when the statement begins, not when the parser read it. Two windows are
	//! left, residuals that both need a superuser and a connection the manager uses again under another handle: a
	//! SET GLOBAL and a RESET GLOBAL between a statement's parse and its begin, and a SQL PREPARE parsed under a
	//! plain handle with another value, then executed under a stage handle.
	bool parsed;
	//! Declared by an extension: where none declares it, nothing reads it and it is left alone.
	bool extension;
};

//! The closed list, `default_collation` first.
const std::vector<StageSetting> &StageSettings();

//! "session_setting" when `context` reads a listed setting at another value than its default, the session's own or
//! the node's GLOBAL one (ClientContext::TryGetCurrentSetting: the session, then GLOBAL, then the default), or when
//! its session parses with a dialect or a grammar extension (ParserRefusal), else "".
//! `default_collation` is not judged here: a statement that reads a string under one is `collated_column`.
std::string SessionSettingRefusal(duckdb::ClientContext &context);

//! A listed setting SettingsPin could not hold at its default.
class StageSettingError : public std::runtime_error {
public:
	StageSettingError(const std::string &setting, const std::string &why)
	    : std::runtime_error("QoD: the stage setting " + setting + " cannot be set: " + why), setting(setting) {
	}
	std::string setting;
};

//! For as long as it lives, `context`'s session reads every listed setting at its default: each one a statement's
//! bind, plan or run reads is set for the session when the session reads another value (one it reads already is left
//! unset, as ClockPin leaves a clock setting, so that the policy binders see no setting the session did not choose),
//! and given back when the pin ends (the session's own value, or none, so that the node's GLOBAL one applies again).
//! So a SET or a RESET of a pinned setting that a stage statement itself runs is undone when that statement ends. A
//! setting the parser reads cannot be set in time: the pin throws when the session reads it at another value, or
//! parses with a dialect (`current_dialect`) or a grammar extension (`active_grammar_extensions`). Throws
//! StageSettingError, leaving nothing changed, for a setting it cannot hold.
class SettingsPin {
public:
	explicit SettingsPin(duckdb::ClientContext &context);
	~SettingsPin();

	//! From here on the pin's end leaves the session alone (ClockPin::Release).
	void Release();

	SettingsPin(const SettingsPin &) = delete;
	SettingsPin &operator=(const SettingsPin &) = delete;

private:
	struct Saved {
		duckdb::idx_t index;
		bool was_set;
		duckdb::Value value;
	};

	void Restore();

	duckdb::ClientContext &context_;
	std::vector<Saved> saved_;
	bool released_ = false;
};

//! A group of similar blocks of a plan (shared_scans.hpp).
struct ShareGroup;

//! One group of similar blocks shared through one covering subexpression (shared scans, Phase 3): the cover and,
//! for each block of plan A, its compensation, both in plan B (FactsPlan::shared_plan).
struct SharePlan {
	struct Consumer {
		//! The block in `FactsPlan::plan` (plan A).
		duckdb::LogicalOperator *op = nullptr;
		//! Its compensation, in `FactsPlan::shared_plan`: answers `op`'s columns, in order and of its types.
		duckdb::LogicalOperator *replacement = nullptr;
		//! Where each column of the compensation as built (its block's columns in the order they had before
		//! BUILD_SIDE_PROBE_SIDE) is among `op`'s final columns, which PlanShares put it in: each position once.
		std::vector<duckdb::idx_t> places;
	};
	//! The materialized CTE plan B defines the cover as; every compensation reads it through a CTE reference of it.
	duckdb::TableIndex cte_index;
	//! The covering subexpression (the CTE's definition), in `FactsPlan::shared_plan`.
	duckdb::LogicalOperator *cover = nullptr;
	//! In the group's block order (post-order of plan A).
	std::vector<Consumer> consumers;
};

struct FactsPlan {
	//! Empty, or why the statement has no facts: not_a_lone_select, parameters, session_setting,
	//! statement_text_function, volatile_function, session_dependent_function, eliminable_join (an expression that
	//! may raise on a join side that nothing reads, or in that join's conditions, which the node's JoinElimination
	//! may remove with the side, or a column of the kept side those conditions read that is not a table column).
	std::string refusal;
	//! The clock the statement was bound under, set on every answer.
	FactsClock clock;
	//! The binder that bound `plan`: kept as long as the plan.
	duckdb::shared_ptr<duckdb::Binder> binder;
	//! The binder that bound `shared_plan`, a child of `binder` (their table indexes never collide). ApplyShares
	//! moves plan B's compensations into `plan`, so it is declared before `plan`: it outlives both plans.
	duckdb::shared_ptr<duckdb::Binder> shared_binder;
	//! Non-null exactly when `refusal` is empty; its operator types are resolved. Once ApplyShares ran, it owns the
	//! taken shares' compensations (plan B's operators) in place of their blocks.
	duckdb::unique_ptr<duckdb::LogicalOperator> plan;
	//! Whether the bound plan, before any optimizer, holds a grouped average of an exact type (an integer or a
	//! DECIMAL). DuckDB may rewrite one to SUM / COUNT, whose double differs, on whether its argument can be NULL,
	//! which a policy boundary hides on the node: AnswerPlanFacts refuses it under a policy covering a table read.
	bool grouped_exact_average = false;
	duckdb::vector<duckdb::Identifier> names;
	duckdb::vector<duckdb::LogicalType> types;
	std::vector<TimeValue> time_values;
	//! The shares plan B offers, in rank order (FindShareGroups'): empty when plan A offers no group or plan B could
	//! build none.
	std::vector<SharePlan> shares;
	//! Plan B rewritten: a chain of materialized CTEs, one per cover built, over the statement, every block of a cover
	//! replaced by its compensation. Owns every cover and compensation, those of covers dropped after the passes too
	//! (which `shares` does not list), but the compensations ApplyShares moved into `plan`, whose slots here it left
	//! empty; null when `shares` is empty.
	duckdb::unique_ptr<duckdb::LogicalOperator> shared_plan;
	//! The blocks ApplyShares spliced out of `plan`, kept because FactsIds still names them.
	std::vector<duckdb::unique_ptr<duckdb::LogicalOperator>> detached;
};

enum class FactsOptimizer { INCLUDED, EXCLUDED, UNKNOWN };

//! Whether OptimizeForFacts runs `type`: UNKNOWN for a member this build does not know, so a DuckDB bump that
//! adds an optimizer fails facts_plan_test until it is classified here.
FactsOptimizer FactsOptimizerHandling(duckdb::OptimizerType type);

//! `plan` (bound and decorrelated) through the allowlisted optimizers, in DuckDB 2.0.1's order. `at_join_elimination`
//! sees the plan where the node runs JOIN_ELIMINATION, which the facts leave out: after JOIN_ORDER, before
//! UNUSED_COLUMNS. `at_shares` sees (and may replace) the plan right after it: where the shared scans' groups are
//! found (plan A) and their covers built (plan B). `before_build_side` sees the plan right before
//! BUILD_SIDE_PROBE_SIDE, the one pass after `at_shares` that moves an operator's columns (it swaps a join's children,
//! each column keeping its binding): where plan A's blocks record their column order (RecordBlockOrders).
duckdb::unique_ptr<duckdb::LogicalOperator>
OptimizeForFacts(duckdb::Binder &binder, duckdb::ClientContext &context, duckdb::unique_ptr<duckdb::LogicalOperator> plan,
                 const std::function<void(duckdb::LogicalOperator &)> &at_join_elimination,
                 const std::function<void(duckdb::unique_ptr<duckdb::LogicalOperator> &)> &at_shares,
                 const std::function<void(duckdb::LogicalOperator &)> &before_build_side);

//! `sql` planned again for its facts on `context`, inside its current transaction. A statement that is not one
//! SELECT, or holds a parameter or a function that keeps it on one node, is answered with a refusal and no plan.
//! Throws what binding throws.
FactsPlan PlanForFacts(duckdb::ClientContext &context, const std::string &sql);

} // namespace qod
