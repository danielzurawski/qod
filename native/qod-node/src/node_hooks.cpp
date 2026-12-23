#include "node_hooks.hpp"
#include "protected_scan.hpp"

#include "authz_stats.hpp"
#include "credentials.hpp"
#include "crypto.hpp"
#include "describer.hpp"
#include "json.hpp"
#include "json_writer.hpp"
#include "locations.hpp"
#include "row_policies.hpp"
#include "screen_rules.hpp"
#ifdef QOD_NODE_ENGINE
// The distributed engine's: a build without it (QOD_NODE_ENGINE off, every Windows build) has none of it.
#include "facts_plan.hpp"
#include "plan_facts.hpp"
#include "plan_write.hpp"
#include "stage_functions.hpp"
#endif

#include "duckdb/catalog/catalog_entry_retriever.hpp"
#include "duckdb/catalog/catalog_transaction.hpp"
#include "duckdb/common/error_data.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/function/scalar_function.hpp"
#include "duckdb/function/table_function.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/client_context_state.hpp"
#include "duckdb/main/config.hpp"
#include "duckdb/main/extension/extension_loader.hpp"
#include "duckdb/main/prepared_statement_data.hpp"
#include "duckdb/main/profiler/profiling_node.hpp"
#include "duckdb/main/secret/secret.hpp"
#include "duckdb/main/secret/secret_manager.hpp"
#include "duckdb/optimizer/optimizer_extension.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckdb/planner/expression/bound_subquery_expression.hpp"
#include "duckdb/planner/expression_iterator.hpp"
#include "duckdb/planner/logical_operator_visitor.hpp"
#include "duckdb/common/types/column/column_data_collection.hpp"
#include "duckdb/planner/operator/logical_copy_to_file.hpp"
#include "duckdb/planner/operator/logical_column_data_get.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/planner/operator/logical_prepare.hpp"
#include "duckdb/planner/planner_extension.hpp"

#include <algorithm>
#include <array>
#include <atomic>
#include <iostream>
#include <iterator>
#include <map>
#include <mutex>
#include <optional>
#include <utility>

namespace qod {
namespace {

using namespace duckdb;

//! This connection's user credential secrets (in connection storage, named kUserSecretPrefix and the
//! first 8 digits of their id), each with the SHA-256 of everything it holds: a client ROLLBACK can
//! restore an earlier secret under a name the current set also uses, so the names alone do not tell.
std::map<std::string, std::string> UserSecretPrints(SecretManager &manager, CatalogTransaction transaction) {
	std::map<std::string, std::string> prints;
	for (auto &entry : manager.AllSecrets(transaction)) {
		auto &name = entry.secret->GetName().GetIdentifierName();
		if (entry.storage_mode == SecretManager::CONNECTION_STORAGE_NAME && name.rfind(kUserSecretPrefix, 0) == 0) {
			prints[name] = Hex(Sha256(entry.secret->ToString(SecretDisplayType::UNREDACTED)));
		}
	}
	return prints;
}

//! The s3 secret of `credential`, with every key an s3 secret takes: httpfs fills a missing key from
//! the settings, a session's included (S3AuthResolver::ReadConfig, httpfs 77392a7), so none is left
//! for a session's SET to supply.
unique_ptr<const BaseSecret> UserSecret(const UserCredential &credential) {
	auto secret = make_uniq<KeyValueSecret>(vector<string> {credential.scope}, Identifier("s3"), Identifier("config"),
	                                        Identifier(UserSecretName(credential.id)));
	secret->redact_keys = {"secret", "session_token"};
	auto &keys = secret->secret_map;
	keys["key_id"] = Value(credential.key_id);
	keys["secret"] = Value(credential.secret);
	keys["session_token"] = Value(credential.session_token);
	keys["region"] = Value(credential.region);
	keys["endpoint"] = Value(credential.endpoint);
	keys["url_style"] = Value(credential.url_style);
	keys["use_ssl"] = Value::BOOLEAN(credential.use_ssl);
	keys["kms_key_id"] = Value("");
	keys["url_compatibility_mode"] = Value::BOOLEAN(false);
	keys["requester_pays"] = Value::BOOLEAN(false);
	return std::move(secret);
}

//! The principal installed on one connection by its qod_session calls. It stays for the
//! connection's life: a later handle may only refresh it (RefreshRefusal).
class SessionState : public ClientContextState {
public:
	static constexpr const char *kKey = "qod_node_session";

	//! Gives no pin's settings back. The state goes with its ClientContext's registered_state, which is declared
	//! before config and transaction and so outlives them (client_context.hpp); a context that ends normally ended
	//! its query first (Destroy, then QueryEnd, which drops the pins), but on an exception unwind ~ClientContext skips
	//! Destroy, and a pin still held would restore into members already destroyed.
	~SessionState() override {
#ifdef QOD_NODE_ENGINE
		if (settings_pin_) {
			settings_pin_->Release();
		}
		if (clock_pin_) {
			clock_pin_->Release();
		}
#endif
	}

	//! Installs or refreshes `handle` (already verified for this node). Throws PermissionException
	//! when it may not install here, or was used before.
	void Install(NodeAuthz &authz, const Handle &handle, const std::string &text) {
		std::lock_guard<std::mutex> guard(lock_);
		// The same CALL bound again (DuckDB rebinds a prepared statement when the catalog changed).
		if (installed_ && current_.nonce == handle.nonce) {
			return;
		}
		auto refusal = RefreshRefusal(installed_ ? &current_ : nullptr, handle);
		if (!refusal.empty()) {
			throw PermissionException(kHandleRefused + refusal);
		}
		if (!authz.Consume(handle)) {
			throw PermissionException(kHandleRefused + std::string("it was already used"));
		}
		current_ = Installed {handle.principal,
		                      handle.policy_version,
		                      handle.exp,
		                      handle.nonce,
		                      handle.ctx,
		                      text,
		                      handle.replica,
		                      handle.path,
		                      handle.read_only,
		                      handle.row_policies,
		                      handle.column_policies,
		                      handle.task,
		                      handle.stage,
		                      handle.version};
		installed_ = true;
		authz_ = &authz;
	}

	//! Called first by every qod_session bind: until this prelude succeeds whole (Install, then
	//! SyncCredentials), no statement runs on the connection, whatever principal and secrets an earlier
	//! prelude left. A refused handle, a refused install or a failed sync all leave it so.
	void BeginPrelude() {
		std::lock_guard<std::mutex> guard(lock_);
		ready_ = false;
	}

	//! True when a principal is installed, its handle has not expired at `now_ms`, and the last prelude
	//! succeeded whole (BeginPrelude).
	bool CurrentAt(int64_t now_ms) {
		std::lock_guard<std::mutex> guard(lock_);
		return installed_ && current_.exp > now_ms && ready_;
	}

	//! A copy of the installed principal and the handle that last installed or refreshed it, while
	//! that handle is current at `now_ms` and the last prelude succeeded whole (the plan verdicts'
	//! decide calls, Task 10).
	bool Snapshot(int64_t now_ms, Installed &out) {
		std::lock_guard<std::mutex> guard(lock_);
		if (!installed_ || current_.exp <= now_ms || !ready_) {
			return false;
		}
		out = current_;
		return true;
	}

	//! Makes the connection's user credential secrets the set `handle.creds` names (decision 23): none
	//! for the manager itself or an empty digest (any present are dropped), else the set the handle's
	//! replica serves for the handle `text`, from the node's cache when it holds it, as connection
	//! secrets (scoped to the connection, transactional). Installs nothing while the secrets present are
	//! exactly the ones last made for that digest. Only a sync that succeeds makes the connection ready
	//! again (BeginPrelude). It compares what is present rather than trusting a
	//! flag: a client ROLLBACK undoes the secrets made in its transaction and restores the ones it
	//! dropped. On a failure (a refused or unavailable fetch, kUnavailableCreds included, an answer for
	//! another digest, an install that fails) the prelude is refused (the manager drops the link and
	//! retries, as for any refused handle), nothing is recorded as installed, and no statement runs on
	//! the connection (CurrentAt) until a prelude syncs them: none runs under secrets installed before.
	void SyncCredentials(ClientContext &context, NodeAuthz &authz, const Handle &handle, const string &text) {
		std::lock_guard<std::mutex> guard(lock_);
		auto wanted = handle.principal.system ? string() : handle.creds;
		auto &manager = SecretManager::Get(context);
		auto present = UserSecretPrints(manager, CatalogTransaction::GetSystemCatalogTransaction(context));
		if (synced_ && wanted == creds_ && present == secret_prints_) {
			ready_ = true;
			return;
		}
		synced_ = false;
		creds_.clear();
		secret_prints_.clear();
		scopes_.clear();
		CredentialSet set;
		if (!wanted.empty()) {
			auto fetched = authz.Credentials().Fetch(handle.replica, text, handle.principal.id, wanted);
			if (fetched.status != CredentialFetch::Status::Ok) {
				throw PermissionException(fetched.Message());
			}
			set = std::move(fetched.set);
		}
		std::vector<std::string> scopes;
		std::map<std::string, std::string> installed;
		try {
			auto transaction = CatalogTransaction::GetSystemCatalogTransaction(context);
			for (auto &entry : present) {
				manager.DropSecretByName(transaction, Identifier(entry.first), OnEntryNotFound::RETURN_NULL,
				                         SecretPersistType::TEMPORARY,
				                         Identifier(SecretManager::CONNECTION_STORAGE_NAME));
			}
			for (auto &credential : set.credentials) {
				manager.RegisterSecret(transaction, UserSecret(credential), OnCreateConflict::REPLACE_ON_CONFLICT,
				                       SecretPersistType::TEMPORARY, SecretManager::CONNECTION_STORAGE_NAME);
				scopes.push_back(credential.scope);
			}
			installed = UserSecretPrints(manager, transaction);
		} catch (std::exception &error) {
			throw PermissionException("qod-node: S3 credentials refused: they could not be installed: " +
			                          ErrorData(error).RawMessage());
		}
		if (installed.size() != set.credentials.size()) {
			throw PermissionException("qod-node: S3 credentials refused: they could not be installed");
		}
		secret_prints_ = std::move(installed);
		scopes_ = std::move(scopes);
		creds_ = wanted;
		synced_ = true;
		ready_ = true;
	}

	//! The scopes of the user credential secrets last installed; none after a failed sync.
	std::vector<std::string> CredentialScopes() {
		std::lock_guard<std::mutex> guard(lock_);
		return ready_ ? scopes_ : std::vector<std::string>();
	}

	//! The statement's SQL while a query runs on this connection, for decision 19; nullopt otherwise:
	//! GetCurrentQuery dereferences the active query unchecked, and ClientContext::BindStatement
	//! plans without one.
	std::optional<std::string> StatementText(ClientContext &context) {
		std::lock_guard<std::mutex> guard(lock_);
		if (!query_active_) {
			return std::nullopt;
		}
		return context.GetCurrentQuery();
	}

	//! The verdict the current statement runs under; kept with the prepared statement a PREPARE
	//! registers, for OnRebindPreparedStatement.
	void Admit(const Admitted &admitted, LogicalOperator &plan) {
		std::lock_guard<std::mutex> guard(lock_);
		pending_ = admitted;
		if (plan.type != LogicalOperatorType::LOGICAL_PREPARE) {
			return;
		}
		auto &prepare = plan.Cast<LogicalPrepare>();
		if (!prepare.prepared || prepare.children.empty()) {
			return;
		}
		for (auto it = prepared_.begin(); it != prepared_.end();) {
			it = it->second.statement.expired() ? prepared_.erase(it) : std::next(it);
		}
		prepared_[prepare.prepared.get()] = Stored {weak_ptr<PreparedStatementData>(prepare.prepared), admitted};
	}

	//! The manager's prelude: the handle's own install step.
	void AdmitPrelude() {
		std::lock_guard<std::mutex> guard(lock_);
		pending_ = Admitted {"",
		                     current_.principal.id,
		                     current_.policy_version,
		                     current_.ctx,
		                     kNeverExpires,
		                     current_.read_only,
		                     current_.row_policies,
		                     current_.column_policies,
		                     current_.task,
		                     current_.stage,
		                     current_.handle_version};
	}

	//! True when the current statement already runs under a verdict for the plan `fingerprint`
	//! describes, taken for this session and still valid.
	bool Covers(const std::string &fingerprint) {
		std::lock_guard<std::mutex> guard(lock_);
		return authz_ && pending_ && pending_->fingerprint == fingerprint &&
		       !RebindRequired(&*pending_, current_, authz_->Now());
	}

	// ---- ClientContextState
	//! True arms OnFinalizePrepare: DuckDB calls it only when a state can request a rebind
	//! (duckdb: src/main/client_context.cpp, CreatePreparedStatement).
	bool CanRequestRebind() override {
		return true;
	}

	//! The plan a facts call answers with (AnswerInstead): pre_optimize leaves it alone once (TakeAnswer),
	//! since it reads nothing and the statement it replaced was already decided.
	void RecordAnswer(const LogicalOperator *answer) {
		std::lock_guard<std::mutex> guard(lock_);
		answer_ = answer;
	}

	//! Whether `plan` is the answer RecordAnswer recorded, which the first match consumes. Only a childless
	//! LogicalColumnDataGet, which reads nothing, passes: a plan that took the freed answer's address, or an
	//! answer an extension gave children, is checked like any other.
	bool TakeAnswer(const LogicalOperator *plan) {
		std::lock_guard<std::mutex> guard(lock_);
		if (!plan || plan != answer_) {
			return false;
		}
		answer_ = nullptr;
		return plan->type == LogicalOperatorType::LOGICAL_CHUNK_GET && plan->children.empty();
	}

	//! A stage task's statement runs under its directive's clock (StageClock), from its start to its end: every
	//! task of a run reads now() and its kin at the facts call's instant, and binds casts and hashes under its
	//! TimeZone and Calendar, so that two workers put one key in one partition; it reads every setting of
	//! StageSettings() at DuckDB's default, the default collation's none included (SettingsPin), whatever the
	//! session's or the node's GLOBAL value. The session's own settings are back once the statement ends. A pin that
	//! cannot be made leaves the connection unready: the statement is refused like one with no principal, until a
	//! prelude succeeds again.
	void QueryBegin(ClientContext &context) override {
		std::lock_guard<std::mutex> guard(lock_);
		query_active_ = true;
		pending_.reset();
		answer_ = nullptr;
#ifdef QOD_NODE_ENGINE
		settings_pin_.reset();
		clock_pin_.reset();
		if (installed_ && ready_ && authz_ && current_.task == "stage" && current_.exp > authz_->Now()) {
			try {
				clock_pin_ = std::make_unique<ClockPin>(context, StageFactsClock(current_.stage.clock));
				settings_pin_ = std::make_unique<SettingsPin>(context);
			} catch (std::exception &) {
				settings_pin_.reset();
				clock_pin_.reset();
				ready_ = false;
			}
		}
#endif
	}

	void QueryEnd(ClientContext &context, optional_ptr<ErrorData> error) override {
		std::lock_guard<std::mutex> guard(lock_);
		query_active_ = false;
		pending_.reset();
		answer_ = nullptr;
#ifdef QOD_NODE_ENGINE
		settings_pin_.reset();
		clock_pin_.reset();
#endif
	}

#ifdef QOD_NODE_ENGINE
	static FactsClock StageFactsClock(const StageClock &clock) {
		FactsClock out;
		out.start = clock.start;
		out.time_zone = clock.time_zone;
		out.calendar = clock.calendar;
		return out;
	}
#endif

	//! A statement that failed to bind, for a principal that is neither superuser nor system: the
	//! call-name walk's refusal replaces the binder's error, which can quote the value of a call DuckDB
	//! folded while binding (CONTRACT Addendum 4 item 32). DuckDB rethrows its own error otherwise
	//! (ClientContext::CreatePreparedStatement).
	RebindQueryInfo OnPlanningError(ClientContext &context, SQLStatement &statement, ErrorData &error) override {
		bool judged;
		NodeAuthz *authz;
		{
			std::lock_guard<std::mutex> guard(lock_);
			judged = installed_ && !current_.principal.superuser && !current_.principal.system;
			authz = authz_;
		}
		if (judged) {
			try {
				JudgeFailedStatement(context, statement);
			} catch (PermissionException &) {
				// Decision 26: a refusal the node made alone. A refusal Enforce threw is a planning error
				// too, already counted there: one that replaces it is not counted again.
				if (authz && error.Type() != ExceptionType::PERMISSION) {
					authz->Stats().local_refusals++;
				}
				throw;
			}
		}
		return RebindQueryInfo::DO_NOT_REBIND;
	}

	RebindQueryInfo OnFinalizePrepare(ClientContext &context, PreparedStatementData &prepared_statement,
	                                  PreparedStatementMode mode) override {
		std::lock_guard<std::mutex> guard(lock_);
		// The statement is planned: its answer, if it had one, is freed with its logical plan, and a prepare
		// runs no QueryBegin that would forget it.
		answer_ = nullptr;
		auto privileged = installed_ && (current_.principal.superuser || current_.principal.system);
		// A verdict for this session, still valid: not one left by another principal, policy version or
		// context, nor one that expired.
		auto now = authz_ ? authz_->Now() : 0;
		auto has_verdict = pending_.has_value() && authz_ && !RebindRequired(&*pending_, current_, now);
		auto refusal = FinalizeRefusal(installed_, privileged, has_verdict);
		auto expired = !refusal.empty() && installed_ && authz_ && pending_.has_value() &&
		               ExpiredInPlanning(&*pending_, current_, now);
		pending_.reset();
		if (expired) {
			// The verdict ran out while the statement was planned: DuckDB binds it once more
			// (ClientContext::CreatePreparedStatement), and post_bind decides it again. That second
			// pass is not finalized through here: post_bind and pre_optimize enforce it.
			return RebindQueryInfo::ATTEMPT_TO_REBIND;
		}
		if (!refusal.empty()) {
			throw PermissionException(refusal);
		}
		return RebindQueryInfo::DO_NOT_REBIND;
	}

	RebindQueryInfo OnRebindPreparedStatement(ClientContext &context, BindPreparedStatementCallbackInfo &info,
	                                          RebindQueryInfo current_rebind) override {
		std::lock_guard<std::mutex> guard(lock_);
		const Admitted *stored = nullptr;
		auto found = prepared_.find(&info.prepared_statement);
		if (found != prepared_.end() && found->second.statement.lock().get() == &info.prepared_statement) {
			stored = &found->second.admitted;
		}
		if (!installed_ || !authz_ || RebindRequired(stored, current_, authz_->Now())) {
			return RebindQueryInfo::ATTEMPT_TO_REBIND;
		}
		// A bound mask or row predicate reads the session's settings when it runs (a timestamp's text
		// follows TimeZone), and nothing in DuckDB ties a rebind to a SET: 2.0.1 rebinds the
		// statements the engine tests prepare for its own reasons, which may change. While the session
		// holds policies and a setting the policy binders refuse, bind it again, so that they decide
		// under the settings it would run with.
		if ((!current_.row_policies.empty() || !current_.column_policies.empty()) &&
		    PolicySettingsOverridden(context)) {
			return RebindQueryInfo::ATTEMPT_TO_REBIND;
		}
		return RebindQueryInfo::DO_NOT_REBIND;
	}

private:
	struct Stored {
		weak_ptr<PreparedStatementData> statement;
		Admitted admitted;
	};

	std::mutex lock_;
	bool installed_ = false;
	Installed current_;
	//! The node's checks (its clock), set at the first install; outlives the connection.
	NodeAuthz *authz_ = nullptr;
	bool query_active_ = false;
	//! The current statement's facts-call answer, if it is one (RecordAnswer).
	const LogicalOperator *answer_ = nullptr;
	std::optional<Admitted> pending_;
#ifdef QOD_NODE_ENGINE
	//! The clock of the stage task statement running now (QueryBegin), none otherwise.
	std::unique_ptr<ClockPin> clock_pin_;
	//! The default settings of the stage task statement running now (QueryBegin), none otherwise.
	std::unique_ptr<SettingsPin> settings_pin_;
#endif
	std::map<const PreparedStatementData *, Stored> prepared_;
	//! The digest the user credential secrets were last made from, their prints (UserSecretPrints)
	//! and their scopes.
	string creds_;
	std::map<std::string, std::string> secret_prints_;
	std::vector<std::string> scopes_;
	//! creds_, secret_prints_ and scopes_ describe the secrets the last successful sync installed; false
	//! from a failed sync to the next one that succeeds.
	bool synced_ = true;
	//! The last prelude succeeded whole: set false by BeginPrelude, true only by a successful sync.
	bool ready_ = false;
};

struct AuthzTableInfo : public TableFunctionInfo {
	explicit AuthzTableInfo(std::shared_ptr<NodeAuthz> authz_p) : authz(std::move(authz_p)) {
	}
	std::shared_ptr<NodeAuthz> authz;
};

struct AuthzScalarInfo : public ScalarFunctionInfo {
	explicit AuthzScalarInfo(std::shared_ptr<NodeAuthz> authz_p) : authz(std::move(authz_p)) {
	}
	std::shared_ptr<NodeAuthz> authz;
};

//! What the planner and optimizer hooks share: the identity checks and the decision callback.
struct Gate {
	std::shared_ptr<NodeAuthz> authz;
	PlanDecider decider;
};

struct GatePlannerInfo : public PlannerExtensionInfo {
	explicit GatePlannerInfo(std::shared_ptr<Gate> gate_p) : gate(std::move(gate_p)) {
	}
	std::shared_ptr<Gate> gate;
};

struct GateOptimizerInfo : public OptimizerExtensionInfo {
	explicit GateOptimizerInfo(std::shared_ptr<Gate> gate_p) : gate(std::move(gate_p)) {
	}
	std::shared_ptr<Gate> gate;
};

bool IsQuackSession(ClientContext &context) {
	return context.registered_state->Get<ClientContextState>(kQuackSessionKey) != nullptr;
}

// ---- qod_session ---------------------------------------------------------------------------------

struct SessionScanState : public GlobalTableFunctionState {
	bool done = false;
};

//! Installs at bind, so the statement's own post_bind already finds its principal.
unique_ptr<FunctionData> SessionBind(ClientContext &context, TableFunctionBindInput &input,
                                     vector<LogicalType> &return_types, vector<Identifier> &names) {
	auto &authz = *input.info->Cast<AuthzTableInfo>().authz;
	// First: whatever fails below, no statement runs on this connection until a prelude succeeds whole.
	context.registered_state->GetOrCreate<SessionState>(SessionState::kKey)->BeginPrelude();
	if (input.inputs.size() != 1 || input.inputs[0].IsNull()) {
		throw PermissionException("qod-node: qod_session takes one session handle");
	}
	auto text = input.inputs[0].GetValue<string>();
	Handle handle;
	try {
		handle = authz.Verify(text);
	} catch (std::invalid_argument &error) {
		throw PermissionException(kHandleRefused + std::string(error.what()));
	}
	auto session = context.registered_state->GetOrCreate<SessionState>(SessionState::kKey);
	try {
		auto policies = authz.Policies().Fetch(handle, text);
		handle.row_policies = std::move(policies.rows);
		handle.column_policies = std::move(policies.columns);
	} catch (std::exception &) {
		throw PermissionException("QoD: policy snapshot unavailable; retry" +
								  UnavailableMarker(authz.NodeKey(), handle.nonce));
	}
#ifdef QOD_NODE_ENGINE
	if (handle.task == "stage") {
		// The clock every statement of the task will run under (SessionState::QueryBegin): refused here when its
		// zone or calendar cannot be set, so that no statement of the task runs under the session's own.
		try {
			ClockPin check(context, SessionState::StageFactsClock(handle.stage.clock));
		} catch (std::exception &) {
			throw PermissionException(kHandleRefused + std::string("its stage clock cannot be set"));
		}
		// The settings every statement of the task reads at their defaults (StageSettings), refused here likewise:
		// one the node cannot set, or one the parser reads that the session or the node holds at another value.
		try {
			SettingsPin check(context);
		} catch (StageSettingError &error) {
			throw PermissionException(kHandleRefused +
			                          std::string(error.setting == "default_collation"
			                                          ? "its stage collation cannot be set"
			                                          : "its stage settings cannot be set"));
		} catch (std::exception &) {
			throw PermissionException(kHandleRefused + std::string("its stage settings cannot be set"));
		}
	}
#else
	// A build without the distributed engine (every Windows build) answers no facts call and runs no stage task.
	// The manager sends neither to a node that serves no exchange; such a handle is refused here, so that no
	// statement runs under it as an ordinary one.
	if (!handle.task.empty()) {
		throw PermissionException(kHandleRefused +
		                          std::string("its task needs the distributed engine, which this node was built without"));
	}
#endif
	session->Install(authz, handle, text);
	// Decision 16: no replacement scan for a user session, whatever the spelling (FROM 'x.parquet',
	// FROM "s3://b/x"); such a user reads a file through a reader function, which the parse screen
	// judges. No SQL setting reaches this field, and a refresh keeps the same principal.
	context.config.use_replacement_scans = handle.principal.superuser || handle.principal.system;
	// Decision 23: the principal's own S3 credentials, as this connection's secrets; the screen judges
	// the connection's s3:// locations against their scopes.
	session->SyncCredentials(context, authz, handle, text);
	authz.RecordCredentialScopes(handle.nonce, session->CredentialScopes(), handle.exp);
	// The session default path the manager expects (CONTRACT Addendum 4 item 22), signed with the
	// handle: secure views are judged against it, never against a path a statement set.
	ExpectSessionPath(context, handle.path);
	return_types.push_back(LogicalType::BOOLEAN);
	names.emplace_back("installed");
	return make_uniq<TableFunctionData>();
}

unique_ptr<GlobalTableFunctionState> SessionInit(ClientContext &context, TableFunctionInitInput &input) {
	return make_uniq<SessionScanState>();
}

void SessionScan(ClientContext &context, TableFunctionInput &input, DataChunk &output) {
	auto &state = input.global_state->Cast<SessionScanState>();
	if (state.done) {
		return;
	}
	state.done = true;
	output.data[0].Append(Value::BOOLEAN(true));
	output.CheckCardinality(1);
}

// ---- qod_authz_stats -----------------------------------------------------------------------------

//! The refusal of qod_authz_stats() to every principal but the system's (decision 26).
constexpr const char *kStatsRefused = "QoD: function qod_authz_stats is superuser-only";

//! qod_authz_stats()'s registration: the node's authorization and its exchange, whose holdings it reports.
struct StatsTableInfo : public AuthzTableInfo {
	StatsTableInfo(std::shared_ptr<NodeAuthz> authz_p, std::shared_ptr<ExchangeNode> exchange_p)
	    : AuthzTableInfo(std::move(authz_p)), exchange(std::move(exchange_p)) {
	}
	std::shared_ptr<ExchangeNode> exchange;
};

struct StatsBindData : public TableFunctionData {
	StatsBindData(std::shared_ptr<NodeAuthz> authz_p, std::shared_ptr<ExchangeNode> exchange_p)
	    : authz(std::move(authz_p)), exchange(std::move(exchange_p)) {
	}
	std::shared_ptr<NodeAuthz> authz;
	std::shared_ptr<ExchangeNode> exchange;

	unique_ptr<FunctionData> Copy() const override {
		return make_uniq<StatsBindData>(authz, exchange);
	}
	bool Equals(const FunctionData &other) const override {
		auto &that = other.Cast<StatsBindData>();
		return authz == that.authz && exchange == that.exchange;
	}
};

struct StatsScanState : public GlobalTableFunctionState {
	std::vector<int64_t> values;
	bool done = false;
};

//! The manager's health probe reads the node's counters with it, as the system principal: refused on
//! any other connection, an internal one or a superuser's included (only the manager's own read is
//! needed, and a superuser has no business with another tenant's traffic counts).
unique_ptr<FunctionData> StatsBind(ClientContext &context, TableFunctionBindInput &input,
                                   vector<LogicalType> &return_types, vector<Identifier> &names) {
	auto &info = input.info->Cast<StatsTableInfo>();
	auto authz = info.authz;
	auto session = context.registered_state->Get<SessionState>(SessionState::kKey);
	Installed installed;
	if (!IsQuackSession(context) || !session || !session->Snapshot(authz->Now(), installed) ||
	    !installed.principal.system) {
		throw PermissionException(kStatsRefused);
	}
	for (auto &column : AuthzStatsColumns()) {
		return_types.push_back(LogicalType::BIGINT);
		names.emplace_back(column);
	}
	return make_uniq<StatsBindData>(std::move(authz), info.exchange);
}

//! Read when the statement runs, not at bind: a prepared statement executed again reads them again.
unique_ptr<GlobalTableFunctionState> StatsInit(ClientContext &context, TableFunctionInitInput &input) {
	auto state = make_uniq<StatsScanState>();
	auto &bound = input.bind_data->Cast<StatsBindData>();
	auto &authz = *bound.authz;
	AuthzStatsSizes sizes;
	sizes.verdict_cache_size = static_cast<int64_t>(authz.Decider().Cache().Size());
	sizes.credential_sets_size = static_cast<int64_t>(authz.Credentials().CachedSets());
	// The exchange store's holdings. A build without the engine (Windows) holds no store: both read 0, and the
	// manager's probe reads every column on every node.
#ifdef QOD_NODE_ENGINE
	auto held = bound.exchange->Store().Holding();
	sizes.exchange_runs = held.runs;
	sizes.exchange_partitions = held.partitions;
#endif
	state->values = AuthzStatsValues(authz.Stats(), sizes);
	return std::move(state);
}

void StatsScan(ClientContext &context, TableFunctionInput &input, DataChunk &output) {
	auto &state = input.global_state->Cast<StatsScanState>();
	if (state.done) {
		return;
	}
	state.done = true;
	for (idx_t column = 0; column < state.values.size(); column++) {
		output.data[column].Append(Value::BIGINT(state.values[column]));
	}
	output.CheckCardinality(1);
}

//! The scopes of this node's own S3 secrets: outside connection storage, of the types httpfs reads for
//! an s3:// URL (S3SecretConfig::SecretTypes, httpfs 77392a7). DuckDB signs a URL with one of them
//! over a user's when it scores higher (decision 23, ShadowingScope), so each scope comes with its
//! storage's tie-break offset; a secret with no scope matches every path, as an empty one. Every secret
//! present is listed, whether or not its type's extension is loaded yet: a temporary secret keeps its
//! type name, and a persistent one is deserialized here, which autoloads its type or throws (the caller
//! refuses). Connection storage is the screen connection's own, never a user's, and so is the
//! transaction storage this reads; a user's are only its qod_uc_* secrets (users may not create any,
//! and DuckDB creates no transaction secret from SQL).
std::vector<NodeSecretScope> NodeS3SecretScopes(ClientContext &context) {
	std::vector<NodeSecretScope> scopes;
	auto &manager = SecretManager::Get(context);
	for (auto &entry : manager.AllSecrets(CatalogTransaction::GetSystemCatalogTransaction(context))) {
		auto type = StringUtil::Lower(entry.secret->GetType().GetIdentifierName());
		if (entry.storage_mode == SecretManager::CONNECTION_STORAGE_NAME ||
		    (type != "s3" && type != "r2" && type != "gcs" && type != "aws")) {
			continue;
		}
		auto offset = SecretStorageOffset(entry.storage_mode);
		if (entry.secret->GetScope().empty()) {
			scopes.push_back(NodeSecretScope {"", offset});
		}
		for (auto &scope : entry.secret->GetScope()) {
			scopes.push_back(NodeSecretScope {scope, offset});
		}
	}
	return scopes;
}

std::string RefusalMessage(const DecideResult &decided, const NodeAuthz &authz, const std::string &nonce);

//! `refusal`, counted as one the node made alone (decision 26: AuthzStats::local_refusals).
std::string LocalRefusal(NodeAuthz &authz, std::string refusal) {
	authz.Stats().local_refusals++;
	return refusal;
}

//! The parse screen's content rules for a statement on a connection whose principal is current
//! (`recorded`): a catalog name QoD keeps for itself (ReservedCatalogNamed), refused to every principal but
//! the manager itself; then nothing more for a superuser or the manager; else ScreenStatement, then, when the
//! statement names locations, a refusal of any s3:// one a node secret would sign over the user's own
//! (decision 23), then a screen verdict from the replica that minted the connection's handle
//! (never cached: a new database can claim a folder at any time). Empty to admit, else the refusal.
std::string ScreenContent(ClientContext &context, NodeAuthz &authz, const Installed &recorded, const string &sql) {
	if (!recorded.principal.system) {
		auto reserved = ReservedCatalogRefusal({ReservedCatalogNamed(sql)}, false);
		if (!reserved.empty()) {
			return LocalRefusal(authz, reserved);
		}
	}
	if (recorded.principal.superuser || recorded.principal.system) {
		return "";
	}
	auto outcome = ScreenStatement(context, sql);
	if (!outcome.refusal.empty()) {
		return LocalRefusal(authz, outcome.refusal);
	}
	if (outcome.facts.locations.empty()) {
		return "";
	}
	auto user_scopes = authz.CredentialScopes(recorded.nonce);
	std::vector<NodeSecretScope> node_scopes;
	try {
		node_scopes = NodeS3SecretScopes(context);
	} catch (std::exception &error) {
		// The cause can name the node's secret directory: the node's log has it, the client does not.
		std::cerr << "[qod-node] listing the node's S3 secrets failed: " << ErrorData(error).RawMessage() << std::endl;
		return LocalRefusal(
		    authz, "QoD: this node's own S3 secrets cannot be listed, so the statement's locations cannot be checked");
	}
	for (auto &location : outcome.facts.locations) {
		if (ShadowingScope(location.resolved, user_scopes, node_scopes)) {
			return LocalRefusal(authz, "QoD: " + location.given +
			                               " would be signed with this node's own S3 keys, not with an S3 credential "
			                               "of yours");
		}
	}
	DecideCall call;
	call.replica = recorded.replica;
	call.handle = recorded.handle;
	call.kind = "screen";
	call.description = ScreenDescription(outcome.facts.locations);
	call.principal = recorded.principal;
	call.policy_version = recorded.policy_version;
	call.ctx = recorded.ctx;
	call.handle_version = recorded.handle_version;
	auto decided = authz.Decider().Decide(call);
	if (decided.status == DecideResult::Status::Allow) {
		return "";
	}
	return RefusalMessage(decided, authz, recorded.nonce);
}

// ---- qod_screen ----------------------------------------------------------------------------------

void ScreenFunction(DataChunk &args, ExpressionState &state, Vector &result) {
	// quack runs it on a connection of its own, never on a client's: called from a session, it could
	// only be someone probing it.
	if (IsQuackSession(state.GetContext())) {
		throw PermissionException("qod-node: qod_screen is quack's authorization callback");
	}
	auto &function = state.expr.Cast<BoundFunctionExpression>().Function();
	auto &authz = *function.GetDefinition()->GetExtraFunctionInfo().Cast<AuthzScalarInfo>().authz;
	for (idx_t row = 0; row < args.size(); row++) {
		authz.Stats().screen_calls++;
		auto connection_id = args.GetValue(0, row);
		auto sql = args.GetValue(1, row);
		if (connection_id.IsNull() || sql.IsNull()) {
			throw PermissionException(kNoPrincipal);
		}
		Installed recorded;
		auto text = sql.GetValue<string>();
		auto refusal = authz.Screen(connection_id.GetValue<string>(), text, &recorded);
		if (refusal.empty() && !recorded.handle.empty()) {
			refusal = ScreenContent(state.GetContext(), authz, recorded, text);
		}
		if (!refusal.empty()) {
			throw PermissionException(refusal);
		}
		result.SetValue(row, Value::BOOLEAN(true));
	}
}

// ---- scan metrics ---------------------------------------------------------------------------------

//! A scan's metrics entry that names where its data is: a multi-file scan's `Filename(s)` (every data file
//! EXPLAIN ANALYZE and the profiler list, the operator's bucket for a managed database), or any entry
//! whose value is a URL. A scan reports them at run time (get_metrics), so no setting suppresses them.
bool NamesLocation(const std::string &key, const std::string &value) {
	auto lowered = StringUtil::Lower(key);
	return lowered.find("filename") != std::string::npos || lowered.find("file name") != std::string::npos ||
	       lowered.find("path") != std::string::npos || value.find("://") != std::string::npos;
}

void DropLocations(OperatorMetrics &metrics) {
	InsertionOrderPreservingMap<string> kept;
	auto dropped = false;
	for (auto &entry : metrics.GetExtraInfo()) {
		if (NamesLocation(entry.first, entry.second)) {
			dropped = true;
		} else {
			kept.insert(entry.first, entry.second);
		}
	}
	if (dropped) {
		metrics.SetExtraInfo(std::move(kept));
	}
}

//! get_metrics takes no state of its own, so each scan function's is wrapped by one of a fixed set of
//! trampolines, the slot holding the function it wraps: the original's metrics, then DropLocations.
constexpr size_t kMetricsSlots = 64;

std::array<std::atomic<table_function_get_metrics_t>, kMetricsSlots> &MetricsOriginals() {
	static std::array<std::atomic<table_function_get_metrics_t>, kMetricsSlots> originals {};
	return originals;
}

template <size_t N>
void MetricsWithoutLocations(TableFunctionGetMetricsInput &input) {
	auto original = MetricsOriginals()[N].load(std::memory_order_acquire);
	if (original) {
		original(input);
	}
	DropLocations(input.operator_metrics);
}

template <size_t... N>
std::array<table_function_get_metrics_t, sizeof...(N)> MetricsTrampolines(std::index_sequence<N...>) {
	return {{&MetricsWithoutLocations<N>...}};
}

//! The get_metrics that reports what `original` does, without the entries of NamesLocation. Null when no
//! slot is left: the scan then reports no metrics of its own, never its files.
table_function_get_metrics_t WithoutLocations(table_function_get_metrics_t original) {
	static const auto trampolines = MetricsTrampolines(std::make_index_sequence<kMetricsSlots>());
	static std::mutex mutex;
	static std::map<table_function_get_metrics_t, table_function_get_metrics_t> wrapped;
	if (!original || std::find(trampolines.begin(), trampolines.end(), original) != trampolines.end()) {
		return original;
	}
	std::lock_guard<std::mutex> guard(mutex);
	auto found = wrapped.find(original);
	if (found != wrapped.end()) {
		return found->second;
	}
	if (wrapped.size() == kMetricsSlots) {
		return nullptr;
	}
	auto slot = wrapped.size();
	MetricsOriginals()[slot].store(original, std::memory_order_release);
	wrapped[original] = trampolines[slot];
	return trampolines[slot];
}

//! Every scan of `op` reports its metrics without the files it read: for a principal who is not a
//! superuser, EXPLAIN ANALYZE (or any profile) keeps its rows, times and counts, never a data file path.
void HideScanLocations(LogicalOperator &op) {
	if (op.type == LogicalOperatorType::LOGICAL_GET) {
		auto &get = op.Cast<LogicalGet>();
		get.function.get_metrics = WithoutLocations(get.function.get_metrics);
	}
	std::function<void(Expression &)> subqueries = [&](Expression &expr) {
		if (expr.GetExpressionClass() == ExpressionClass::BOUND_SUBQUERY) {
			auto &subquery = expr.Cast<BoundSubqueryExpression>().SubqueryMutable();
			if (subquery.plan) {
				HideScanLocations(*subquery.plan);
			}
		}
		ExpressionIterator::EnumerateChildren(expr, subqueries);
	};
	LogicalOperatorVisitor::EnumerateExpressions(op, [&](unique_ptr<Expression> *child) {
		if (*child) {
			subqueries(**child);
		}
	});
	for (auto &child : op.children) {
		if (child) {
			HideScanLocations(*child);
		}
	}
}

//! Whether `context` runs a statement for a principal who may read where data is stored: a superuser or
//! the system principal. False when the session holds no current principal (fail closed).
bool ReadsLocations(ClientContext &context, NodeAuthz &authz) {
	Installed installed;
	return SessionSnapshot(context, authz.Now(), installed) &&
	       (installed.principal.superuser || installed.principal.system);
}

// ---- post_bind, pre_optimize -----------------------------------------------------------------------

//! The manager's prelude as DuckDB binds it: CALL qod_session(...) is a projection of that one scan.
//! Prepared through the C++ API (Connection::Prepare, which DuckDB 2.0 runs as a PREPARE under a
//! generated name) it is that projection under a PREPARE, and executed again under an EXECUTE that
//! rebound it: no verdict is stored with it (Admit is never called), so every EXECUTE rebinds it and
//! qod_session verifies its handle again. quack runs a client's text as is, so on a node only the bare
//! form arrives.
bool IsPrelude(LogicalOperator &plan) {
	if ((plan.type == LogicalOperatorType::LOGICAL_PREPARE || plan.type == LogicalOperatorType::LOGICAL_EXECUTE) &&
	    plan.children.size() == 1) {
		return IsPrelude(*plan.children[0]);
	}
	if (plan.type != LogicalOperatorType::LOGICAL_PROJECTION || plan.children.size() != 1) {
		return false;
	}
	for (auto &expr : plan.expressions) {
		if (expr->GetExpressionClass() != ExpressionClass::BOUND_COLUMN_REF) {
			return false;
		}
	}
	auto &child = *plan.children[0];
	return child.type == LogicalOperatorType::LOGICAL_GET && child.children.empty() &&
	       child.Cast<LogicalGet>().function.bind == SessionBind;
}

//! The COPY formats the parse screen trusts by name (screen_rules, kCoreCopyFormats), each with the
//! extension DuckDB's own copy function of that name is registered by (copy_csv.cpp, copy_blob.cpp,
//! parquet_extension.cpp, json_extension.cpp and copy_json.cpp at v2.0.0; empty: the core).
const std::map<std::string, std::string> &CoreCopyOrigins() {
	static const std::map<std::string, std::string> origins = {
	    {"blob", ""},     {"csv", ""},       {"geojson", "json"}, {"geojsonl", "json"},
	    {"json", "json"}, {"jsonl", "json"}, {"ndjson", "json"},  {"parquet", "parquet"}};
	return origins;
}

//! Task 8 M7: the screen admits the COPY options of a core format by its name, so a COPY TO whose
//! copy function carries a core format's name runs only when that function is DuckDB's own: its
//! catalog entry registered by the extension (or the core) that defines it.
void RefuseForeignCopyFunction(ClientContext &context, LogicalOperator &op) {
	if (op.type == LogicalOperatorType::LOGICAL_COPY_TO_FILE) {
		auto name = StringUtil::Lower(op.Cast<LogicalCopyToFile>().function.name.GetIdentifierName());
		auto origin = CoreCopyOrigins().find(name);
		if (origin != CoreCopyOrigins().end()) {
			CatalogEntryRetriever retriever(context);
			auto &catalog = Catalog::GetSystemCatalog(context);
			auto entry = catalog.GetEntry(
			    retriever,
			    EntryLookupInfo(CatalogType::COPY_FUNCTION_ENTRY,
			                    QualifiedName(catalog.GetName(), Identifier::DefaultSchema(), Identifier(name))),
			    OnEntryNotFound::RETURN_NULL);
			if (!entry || StringUtil::Lower(entry->extension_name.GetIdentifierName()) != origin->second) {
				throw PermissionException("QoD: statement uses a COPY format " + name +
				                          " that is not DuckDB's own, which QoD does not support");
			}
		}
	}
	for (auto &child : op.children) {
		RefuseForeignCopyFunction(context, *child);
	}
}

//! A refused decision as the client reads it. Every unavailable one is retryable (a 503, a timeout, a
//! transport failure): it says so, like the credential fetch does, in the words the manager maps to a
//! retryable failure (FlightSqlRouter.NodeAuthzUnavailable), and ends with the marker of `nonce`, the
//! handle the statement runs under (UnavailableMarker): without it the manager books the words as a
//! denial, since a refusal that echoes a user's text could otherwise spell them.
std::string RefusalMessage(const DecideResult &decided, const NodeAuthz &authz, const std::string &nonce) {
	if (decided.status != DecideResult::Status::Unavailable) {
		return decided.Message();
	}
	std::string unavailable = "authorization unavailable";
	auto rest = decided.reason.compare(0, unavailable.size(), unavailable) == 0
	                ? decided.reason.substr(unavailable.size())
	                : ": " + decided.reason;
	return "QoD: " + unavailable + ", retry" + rest + UnavailableMarker(authz.NodeKey(), nonce);
}

//! The verdict on `described` for `installed`: a local allow for a superuser or system principal,
//! else the decider's (from Task 7's cache or the issuing replica). Throws the refusal.
Admitted Decide(Gate &gate, const Installed &installed, const Described &described) {
	Admitted admitted {
	    described.fingerprint, installed.principal.id, installed.policy_version, installed.ctx,
	    kNeverExpires,         installed.read_only,    installed.row_policies,   installed.column_policies,
	    installed.task,        installed.stage,        installed.handle_version};
	if (installed.principal.superuser || installed.principal.system) {
		return admitted;
	}
	DecideCall call;
	call.replica = installed.replica;
	call.handle = installed.handle;
	call.kind = "plan";
	call.description = described.canonical;
	call.principal = installed.principal;
	call.policy_version = installed.policy_version;
	call.ctx = installed.ctx;
	call.handle_version = installed.handle_version;
	auto result = gate.decider(call);
	if (result.status != DecideResult::Status::Allow) {
		throw PermissionException(RefusalMessage(result, *gate.authz, installed.nonce));
	}
	// Capped as the verdict cache caps it (VerdictCache::Put): a far-future expiry (an OPA tenant's
	// decision cache TTL) must not pin a prepared statement's verdict either.
	auto now = gate.authz->Now();
	admitted.expires_at = result.has_verdict ? std::min(result.verdict.expires_at, now + kMaxCachedVerdictMs) : now;
	return admitted;
}

//! Describes `plan` and makes it the statement's: the verdict already held when it covers this plan,
//! else a new one. Throws kNoPrincipal on a quack connection whose principal is not current.
void Enforce(ClientContext &context, Gate &gate, LogicalOperator &plan) {
	auto session = context.registered_state->Get<SessionState>(SessionState::kKey);
	Installed installed;
	if (!session || !session->Snapshot(gate.authz->Now(), installed)) {
		throw PermissionException(kNoPrincipal);
	}
	if (IsPrelude(plan)) {
		session->AdmitPrelude();
		return;
	}
	auto privileged = installed.principal.superuser || installed.principal.system;
	Described described;
	try {
		if (!privileged) {
			VerifyRowPolicies(plan, installed.row_policies);
			VerifyColumnPolicies(plan, installed.column_policies);
		}
		VerifyProtectedScans(plan);
		if (!privileged && !installed.row_policies.empty()) {
			std::function<bool(LogicalOperator &)> protected_scan = [&](LogicalOperator &op) {
				if (dynamic_cast<RowPolicyBoundary *>(&op))
					return true;
				for (auto &child : op.children)
					if (protected_scan(*child))
						return true;
				return false;
			};
			std::function<bool(LogicalOperator &)> exposes = [&](LogicalOperator &op) {
				if (op.type == LogicalOperatorType::LOGICAL_EXPLAIN && protected_scan(op))
					return true;
				for (auto &child : op.children)
					if (exposes(*child))
						return true;
				return false;
			};
			if (exposes(plan)) {
				throw PermissionException("QoD: EXPLAIN of a row-policy table exposes protected estimates");
			}
		}

		auto text = session->StatementText(context);
		if (!text && !privileged) {
			// Item 32 B judges the call names as written: a statement whose text is out of reach is refused.
			throw PermissionException("QoD: statement uses a statement whose text cannot be read, so its calls "
			                          "cannot be judged, which QoD does not support");
		}
		described = Describe(context, plan, installed.principal, text ? &*text : nullptr, &installed.row_policies,
		                     &installed.column_policies);
		// One parse and object walk for both policy kinds, with one schema-DDL rule.
		if (!privileged && (!installed.row_policies.empty() || !installed.column_policies.empty())) {
			auto description = ParseJson(described.canonical);
			for (auto &object : description.Get("objects", JsonValue::Kind::ARRAY).array) {
				auto access = object.Get("access", JsonValue::Kind::STRING).string;
				auto kind = object.Get("kind", JsonValue::Kind::STRING).string;
				// RLS governs table rows, not unrelated catalog objects. CREATE OR REPLACE
				// also describes the old entry's drop, so it remains protected.
				if (access == "read" || access == "create" || (kind != "table" && kind != "schema")) {
					continue;
				}
				auto &catalog = object.Get("catalog", JsonValue::Kind::STRING).string;
				auto &schema = object.Get("schema", JsonValue::Kind::STRING).string;
				auto &name = object.Get("name", JsonValue::Kind::STRING).string;
				auto schema_ddl = object.Get("kind", JsonValue::Kind::STRING).string == "schema" &&
				                  (access == "drop" || access == "alter");
				for (auto &policy : installed.row_policies) {
					if (RowPolicyMatches(policy, catalog, schema, schema_ddl ? policy.table : name)) {
						throw PermissionException("QoD: writes to a row-policy table require write-check policies, "
						                          "which node RLS does not yet support");
					}
				}
				for (auto &policy : installed.column_policies) {
					if (ColumnPolicyMatches(policy, catalog, schema, schema_ddl ? policy.table : name)) {
						throw PermissionException(
						    "QoD: writes to a column-policy table are not supported in native CLS");
					}
				}
			}
		}
		// Decision 24: a read-only catalog refuses every principal's writes, superusers and the manager
		// itself included, before the verdict the statement holds, the node's verdict cache or the replica.
		auto read_only = ReadOnlyRefusal(described.written_catalogs, installed.read_only);
		if (!read_only.empty()) {
			throw PermissionException(read_only);
		}
		// QoD's own catalog names (node protocol 13), which only the manager's own statements (the system
		// principal) use, refused to every other principal before any verdict.
		auto reserved = ReservedCatalogRefusal(described.catalogs, installed.principal.system);
		if (!reserved.empty()) {
			throw PermissionException(reserved);
		}
		if (!privileged) {
			RefuseForeignCopyFunction(context, plan);
		}
	} catch (PermissionException &error) {
		auto reason = std::string(error.what());
		if (reason.find("row-policy") != std::string::npos || reason.find("row policy") != std::string::npos ||
			reason.find("row policies") != std::string::npos)
			gate.authz->Stats().row_policy_refusals++;
		// Decision 26: a refusal the node made alone, before any verdict.
		gate.authz->Stats().local_refusals++;
		throw;
	}
	if (session->Covers(described.fingerprint)) {
		return;
	}
	session->Admit(Decide(gate, installed, described), plan);
}

#ifdef QOD_NODE_ENGINE
//! Replaces `statement` with one row holding `answer` under the column `column`: what a facts call
//! (kPlanFactsColumn, plan_facts.hpp) answers instead of running the statement.
void AnswerInstead(PlannerExtensionInput &input, BoundStatement &statement, const std::string &answer,
                   SessionState &session, const char *column) {
	auto &context = input.context;
	vector<LogicalType> types {LogicalType::VARCHAR};
	auto collection = make_uniq<ColumnDataCollection>(Allocator::Get(context), types);
	DataChunk chunk;
	chunk.Initialize(Allocator::Get(context), types);
	chunk.SetValue(0, 0, Value(answer));
	chunk.SetCardinality(1);
	collection->Append(chunk);
	auto get = make_uniq<LogicalColumnDataGet>(input.binder.GenerateTableIndex(), types, std::move(collection));
	session.RecordAnswer(get.get());
	statement.plan = std::move(get);
	statement.types = types;
	statement.names = {Identifier(column)};
}
#endif

void PostBind(PlannerExtensionInput &input, BoundStatement &statement) {
	auto &context = input.context;
	if (!IsQuackSession(context)) {
		return;
	}
	auto &gate = *static_cast<GatePlannerInfo &>(*input.info).gate;
	if (!statement.plan) {
		auto session = context.registered_state->Get<SessionState>(SessionState::kKey);
		if (!session || !session->CurrentAt(gate.authz->Now())) {
			throw PermissionException(kNoPrincipal);
		}
		return;
	}
	Installed installed;
	auto current = SessionSnapshot(context, gate.authz->Now(), installed);
#ifdef QOD_NODE_ENGINE
	// A facts call (the distributed engine's plan facts v2): the statement is decided below like any other; only
	// then is its text planned again, without the node's policies, and answered in place of its rows.
	auto facts_task = current && installed.task == "facts" && !IsPrelude(*statement.plan);
	std::optional<std::string> facts_text;
	if (facts_task) {
		auto session = context.registered_state->Get<SessionState>(SessionState::kKey);
		facts_text = session ? session->StatementText(context) : std::nullopt;
		if (!facts_text) {
			throw PermissionException("QoD: a facts call needs its statement's text");
		}
	}
#endif
	if (current && !IsPrelude(*statement.plan)) {
		auto privileged = installed.principal.superuser || installed.principal.system;
		// Placement errors happen before Enforce's description/verification boundary. Count
		// them here, and leave later refusals to Enforce so every refusal increments once.
		try {
			if (!privileged) {
				ApplyColumnPolicies(context, input.binder, statement.plan, installed.column_policies);
				ApplyRowPolicies(context, statement.plan, installed.row_policies,
							 [&](const RowPolicy &p, const std::string &cause) {
								 gate.authz->Stats().row_policy_refusals++;
								 std::cerr << "QoD row policy refusal "
										   << CanonicalJson(JsonObject({{"policy", JsonString(p.id)},
																		{"catalog", JsonString(p.catalog)},
																		{"schema", JsonString(p.schema)},
																		{"table", JsonString(p.table)},
																		{"cause", JsonString(cause)}}))
										   << std::endl;
							 });
			}
			// Every principal: a connector's own mandatory scope is sealed even when no policy applies.
			ApplyProtectedScans(context, *statement.plan,
			                    privileged ? std::vector<ColumnPolicy> {} : installed.column_policies);
		} catch (PermissionException &error) {
			// A connector's inexact lowering (ApplyProtectedScans) is a row policy refusal. ApplyRowPolicies'
			// own refusals are counted by its observer above, so only that one text is matched here.
			if (std::string(error.what()).find("connector's candidate limit") != std::string::npos)
				gate.authz->Stats().row_policy_refusals++;
			gate.authz->Stats().local_refusals++;
			throw;
		}
	}
	Enforce(context, gate, *statement.plan);
	if (!ReadsLocations(context, *gate.authz)) {
		HideScanLocations(*statement.plan);
	}
#ifdef QOD_NODE_ENGINE
	if (facts_task) {
		// A privileged principal reads under no policy (above), so its facts mark no column masked and refuse no
		// grouped average for a policy.
		auto privileged = installed.principal.superuser || installed.principal.system;
		AnswerInstead(input, statement,
		              AnswerPlanFacts(context, *facts_text,
		                              privileged ? std::vector<ColumnPolicy> {} : installed.column_policies,
		                              privileged ? std::vector<RowPolicy> {} : installed.row_policies),
		              *context.registered_state->Get<SessionState>(SessionState::kKey), kPlanFactsColumn);
	}
#endif
}

//! Extensions loaded after qod-node may register a post_bind of their own that changes the plan
//! (Iceberg does): the plan the optimizer receives runs only under a verdict for itself.
void PreOptimize(OptimizerExtensionInput &input, unique_ptr<LogicalOperator> &plan) {
	auto &context = input.context;
	if (!plan || !IsQuackSession(context)) {
		return;
	}
	auto session = context.registered_state->Get<SessionState>(SessionState::kKey);
	if (session && session->TakeAnswer(plan.get())) {
		return;
	}
	Enforce(context, *static_cast<GateOptimizerInfo &>(*input.info).gate, *plan);
}

//! After every optimizer: a scan an optimizer created or copied hides its files too.
void PostOptimize(OptimizerExtensionInput &input, unique_ptr<LogicalOperator> &plan) {
	auto &context = input.context;
	if (!plan || !IsQuackSession(context)) {
		return;
	}
	if (!ReadsLocations(context, *static_cast<GateOptimizerInfo &>(*input.info).gate->authz)) {
		HideScanLocations(*plan);
	}
}

} // namespace

bool InQuackSession(ClientContext &context) {
	return IsQuackSession(context);
}

bool SessionSnapshot(ClientContext &context, int64_t now_ms, Installed &out) {
	auto session = context.registered_state->Get<SessionState>(SessionState::kKey);
	return session && session->Snapshot(now_ms, out);
}

std::shared_ptr<ExchangeNode> RegisterNodeAuthz(DatabaseInstance &db, std::shared_ptr<NodeAuthz> authz,
                                               PlanDecider decider) {
	ExtensionLoader loader(db, "qod_node");

	TableFunction session("qod_session", {LogicalType::VARCHAR}, SessionScan, SessionBind, SessionInit);
	session.function_info = make_shared_ptr<AuthzTableInfo>(authz);
	loader.RegisterFunction(session);

	// The distributed engine's exchange over this database's exchange store, which qod_authz_stats reports on; none
	// in a build without the engine (Windows).
	std::shared_ptr<ExchangeNode> exchange;
#ifdef QOD_NODE_ENGINE
	auto clock = [authz]() { return authz->Now(); };
	exchange =
	    std::make_shared<ExchangeNode>(authz->NodeId(), authz->NodeKey(), clock, std::make_shared<ExchangeStore>(db));
#endif

	TableFunction stats("qod_authz_stats", vector<LogicalType>(), StatsScan, StatsBind, StatsInit);
	stats.function_info = make_shared_ptr<StatsTableInfo>(authz, exchange);
	loader.RegisterFunction(stats);

#ifdef QOD_NODE_ENGINE
	// The distributed engine's task relations, exchange calls and writer.
	RegisterStageFunctions(loader, authz, exchange);
	RegisterPlanWrite(loader, authz);
#endif

	ScalarFunction screen("qod_screen", {LogicalType::VARCHAR, LogicalType::VARCHAR}, LogicalType::BOOLEAN,
	                      ScreenFunction, nullptr, nullptr, nullptr, LogicalType(LogicalTypeId::INVALID),
	                      FunctionStability::VOLATILE);
	screen.SetExtraFunctionInfo(make_shared_ptr<AuthzScalarInfo>(authz));
	loader.RegisterFunction(screen);

	auto gate = std::make_shared<Gate>();
	gate->authz = authz;
	if (decider) {
		gate->decider = std::move(decider);
	} else {
		gate->decider = [authz](const DecideCall &call) {
			return authz->Decider().Decide(call);
		};
	}

	PlannerExtension planner;
	planner.post_bind_function = PostBind;
	planner.planner_info = make_shared_ptr<GatePlannerInfo>(gate);
	PlannerExtension::Register(DBConfig::GetConfig(db), planner);

	OptimizerExtension optimizer;
	optimizer.pre_optimize_function = PreOptimize;
	optimizer.optimize_function = PostOptimize;
	optimizer.optimizer_info = make_shared_ptr<GateOptimizerInfo>(gate);
	OptimizerExtension::Register(DBConfig::GetConfig(db), optimizer);
	return exchange;
}

} // namespace qod
