#include "credential_refresh.hpp"

#include "init_runner.hpp"
#include "node_config.hpp"

#include "duckdb/catalog/catalog_transaction.hpp"
#include "duckdb/common/error_data.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/types/timestamp.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/secret/secret_manager.hpp"
#include "duckdb/parser/expression/constant_expression.hpp"
#include "duckdb/parser/statement/set_statement.hpp"

#include <algorithm>
#include <condition_variable>
#include <iostream>
#include <mutex>
#include <stdexcept>

namespace qod {

//! One run of the resolver on a thread of its own. The refresher may stop waiting for it, so the
//! thread shares only this and the Signal with the refresher.
struct CredentialRefresher::Resolution {
	bool answered = false;
	duckdb::unique_ptr<duckdb::KeyValueSecret> fresh;
	std::string error;
	//! Read and written by the refresher's thread only.
	bool reported = false;
	int64_t warning_at_steady_ms = 0;
};

struct CredentialRefresher::Signal {
	std::mutex lock;
	std::condition_variable changed;
	bool stopping = false;
};

namespace {

using namespace duckdb;

constexpr const char *kChainProvider = "credential_chain";
constexpr const char *kRefreshInfo = "refresh_info";
constexpr const char *kExpiration = "expiration_epoch_ms";

//! The expiry of the secret's credentials, none when they name none or only the AWS SDK's "never
//! expires" (kNoExpiryFromMs).
std::optional<int64_t> ExpirationMs(const KeyValueSecret &secret) {
	Value expiration;
	if (!secret.TryGetValue(kExpiration, expiration) || expiration.IsNull()) {
		return std::nullopt;
	}
	auto expiration_ms = expiration.GetValue<int64_t>();
	if (expiration_ms >= kNoExpiryFromMs) {
		return std::nullopt;
	}
	return expiration_ms;
}

//! The value of `key`, "" when the secret has none: compared, never logged.
std::string Text(const KeyValueSecret &secret, const char *key) {
	Value value;
	return secret.TryGetValue(key, value) && !value.IsNull() ? value.ToString() : std::string();
}

bool SameCredentials(const KeyValueSecret &a, const KeyValueSecret &b) {
	for (auto key : {"key_id", "secret", "session_token", kExpiration}) {
		if (Text(a, key) != Text(b, key)) {
			return false;
		}
	}
	return true;
}

std::string Instant(int64_t epoch_ms) {
	return Timestamp::ToString(Timestamp::FromEpochMs(epoch_ms)) + " UTC";
}

enum class SecretState { OURS, DROPPED, REPLACED };

//! Whether `entry` still holds the credentials the refresher expects there.
SecretState StateOf(const SecretEntry *entry, const KeyValueSecret &expected) {
	if (!entry) {
		return SecretState::DROPPED;
	}
	auto secret = dynamic_cast<const KeyValueSecret *>(entry->secret.get());
	return secret && SameCredentials(*secret, expected) ? SecretState::OURS : SecretState::REPLACED;
}

//! The secret `name` of `db` in `storage`, as a copy; nullptr when it is gone.
unique_ptr<KeyValueSecret> Current(DatabaseInstance &db, const ChainSecret &secret) {
	Connection con(db);
	unique_ptr<KeyValueSecret> copy;
	con.context->RunFunctionInTransaction([&] {
		auto entry = SecretManager::Get(*con.context)
		                 .GetSecretByName(CatalogTransaction::GetSystemCatalogTransaction(*con.context),
		                                  secret.name.GetIdentifierName(), secret.storage);
		auto current = entry ? dynamic_cast<const KeyValueSecret *>(entry->secret.get()) : nullptr;
		if (current) {
			copy = make_uniq<KeyValueSecret>(*current);
		}
	});
	return copy;
}

SecretState CurrentState(DatabaseInstance &db, const ChainSecret &secret, const KeyValueSecret &expected) {
	Connection con(db);
	auto state = SecretState::DROPPED;
	con.context->RunFunctionInTransaction([&] {
		auto entry = SecretManager::Get(*con.context)
		                 .GetSecretByName(CatalogTransaction::GetSystemCatalogTransaction(*con.context),
		                                  secret.name.GetIdentifierName(), secret.storage);
		state = StateOf(entry.get(), expected);
	});
	return state;
}

enum class InstallOutcome { INSTALLED, UNCHANGED, DROPPED, REPLACED };

//! Installs the static copy of `fresh` in one transaction with the check that the secret still holds
//! `expected`'s credentials, so a change made meanwhile is never overwritten (a concurrent one fails
//! the transaction).
InstallOutcome InstallIfOurs(DatabaseInstance &db, const ChainSecret &secret, const KeyValueSecret &expected,
                             const KeyValueSecret &fresh) {
	Connection con(db);
	auto outcome = InstallOutcome::DROPPED;
	con.context->RunFunctionInTransaction([&] {
		auto &manager = SecretManager::Get(*con.context);
		auto transaction = CatalogTransaction::GetSystemCatalogTransaction(*con.context);
		auto entry = manager.GetSecretByName(transaction, secret.name.GetIdentifierName(), secret.storage);
		switch (StateOf(entry.get(), expected)) {
		case SecretState::DROPPED:
			outcome = InstallOutcome::DROPPED;
			return;
		case SecretState::REPLACED:
			outcome = InstallOutcome::REPLACED;
			return;
		case SecretState::OURS:
			break;
		}
		if (SameCredentials(expected, fresh)) {
			outcome = InstallOutcome::UNCHANGED;
			return;
		}
		manager.RegisterSecret(transaction, StaticCopy(fresh), OnCreateConflict::REPLACE_ON_CONFLICT,
		                       SecretPersistType::TEMPORARY, secret.storage);
		outcome = InstallOutcome::INSTALLED;
	});
	return outcome;
}

bool UsesDuckDBHTTP(const CredentialNetworkSettings &settings) {
	for (auto &setting : settings) {
		if (setting.first == "aws_network_calls_via_duckdb") {
			return !setting.second.IsNull() && setting.second.GetValue<bool>();
		}
	}
	return false;
}

//! SET semantics run extension callbacks as well as storing the value (e.g. selecting the HTTP
//! implementation). Values remain typed; neither their SQL rendering nor a value-bearing failure
//! is exposed in the node's log. The private database keeps its default, disabled query logging.
void ApplyNetworkSettings(Connection &con, const CredentialNetworkSettings &settings) {
	for (auto &setting : settings) {
		try {
			auto statement = make_uniq<SetVariableStatement>(Identifier(setting.first),
			                                                 ConstantExpression::FromValue(setting.second),
			                                                 SetScope::GLOBAL);
			auto result = con.Query(std::move(statement));
			if (!result->HasError()) {
				continue;
			}
		} catch (std::exception &) {
			// The callback's error can quote the setting's value, including a proxy password.
		}
		throw std::runtime_error("applying credential network setting '" + setting.first + "' failed");
	}
}

unique_ptr<DuckDB> OpenPrivateDatabase(const ExtensionPolicy &policy, const std::string &extension_directory,
                                       const Identifier &type, const CredentialNetworkSettings &network_settings) {
	DBConfig config;
	ApplyExtensionPolicy(config, policy);
	config.SetOptionByName("autoinstall_known_extensions", Value::BOOLEAN(false));
	config.SetOptionByName("threads", Value::BIGINT(1));
	if (!extension_directory.empty()) {
		config.SetOptionByName("extension_directory", Value(extension_directory));
	}
	auto private_db = make_uniq<DuckDB>(nullptr, &config);
	Connection con(*private_db);
	if (StringUtil::Lower(type.GetIdentifierName()) != "aws" || UsesDuckDBHTTP(network_settings)) {
		RunStrict(con, "LOAD httpfs", "loading httpfs");
	}
	RunStrict(con, "LOAD aws", "loading aws");
	// Extension-defined options exist only after LOAD; the AWS HTTP bridge needs GLOBAL values.
	ApplyNetworkSettings(con, network_settings);
	return private_db;
}

unique_ptr<KeyValueSecret> ResolveInPrivateDatabase(const ChainSecret &secret, const ExtensionPolicy &policy,
                                                    const std::string &extension_directory,
                                                    const CredentialNetworkSettings &network_settings) {
	auto private_db = OpenPrivateDatabase(policy, extension_directory, secret.type, network_settings);
	Connection con(*private_db);
	CreateSecretInput input;
	input.type = secret.type;
	input.provider = Identifier(kChainProvider);
	input.storage_type = Identifier(SecretManager::TEMPORARY_STORAGE_NAME);
	input.name = secret.name;
	input.scope = secret.scope;
	input.options = secret.options;
	input.on_conflict = OnCreateConflict::REPLACE_ON_CONFLICT;
	input.persist_type = SecretPersistType::TEMPORARY;
	unique_ptr<KeyValueSecret> fresh;
	con.context->RunFunctionInTransaction([&] {
		auto entry = SecretManager::Get(*con.context).CreateSecret(*con.context, input);
		fresh = make_uniq<KeyValueSecret>(entry->secret->Cast<KeyValueSecret>());
	});
	return fresh;
}

int64_t SinceEpochMs(std::chrono::nanoseconds since_epoch) {
	return std::chrono::duration_cast<std::chrono::milliseconds>(since_epoch).count();
}

} // namespace

std::vector<ChainSecret> FindChainSecrets(DatabaseInstance &db) {
	std::vector<ChainSecret> found;
	std::string persistent;
	Connection con(db);
	con.context->RunFunctionInTransaction([&] {
		auto &manager = SecretManager::Get(*con.context);
		for (auto &entry : manager.AllSecrets(CatalogTransaction::GetSystemCatalogTransaction(*con.context))) {
			auto secret = dynamic_cast<const KeyValueSecret *>(entry.secret.get());
			if (!secret || StringUtil::Lower(secret->GetProvider().GetIdentifierName()) != kChainProvider) {
				continue;
			}
			Value refresh_info;
			if (!secret->TryGetValue(kRefreshInfo, refresh_info) || refresh_info.IsNull() ||
			    refresh_info.type().id() != LogicalTypeId::STRUCT) {
				continue;
			}
			auto &name = secret->GetName().GetIdentifierName();
			if (entry.persist_type != SecretPersistType::TEMPORARY) {
				persistent = name;
				continue;
			}
			ChainSecret chain;
			chain.name = secret->GetName();
			chain.type = secret->GetType();
			chain.scope = secret->GetScope();
			chain.storage = entry.storage_mode;
			auto &children = StructValue::GetChildren(refresh_info);
			for (idx_t i = 0; i < children.size(); i++) {
				auto &key = StructType::GetChildName(refresh_info.type(), i);
				chain.options[key.GetIdentifierName()] = children[i];
			}
			found.push_back(std::move(chain));
		}
	});
	if (!persistent.empty()) {
		throw std::runtime_error("secret '" + persistent +
		                         "' is persistent: qod-node cannot refresh its credentials, create it TEMPORARY");
	}
	return found;
}

bool ExternalAccessEnabled(DatabaseInstance &db) {
	Connection con(db);
	auto result = RunStrict(con, "SELECT current_setting('enable_external_access')", "reading enable_external_access");
	auto chunk = result->FetchRaw();
	return chunk && chunk->size() > 0 && chunk->GetValue(0, 0).GetValue<bool>();
}

unique_ptr<const BaseSecret> StaticCopy(const KeyValueSecret &fresh) {
	auto copy = make_uniq<KeyValueSecret>(fresh);
	copy->secret_map.erase(kRefreshInfo);
	return std::move(copy);
}

RefreshDeadline DeadlineAfterRefresh(std::optional<int64_t> expiration_ms, int64_t now_ms) {
	if (!expiration_ms) {
		return {kRefreshWithoutExpiryMs, std::nullopt};
	}
	auto soonest = std::clamp((*expiration_ms - now_ms) / 2, kRefreshMinimumWaitMs, kRefreshRetryMs);
	auto due = std::max(*expiration_ms - kRefreshBeforeExpiryMs, now_ms + soonest);
	return {due - now_ms, due};
}

RefreshClocks SystemRefreshClocks() {
	return {[] { return SinceEpochMs(std::chrono::system_clock::now().time_since_epoch()); },
	        [] { return SinceEpochMs(std::chrono::steady_clock::now().time_since_epoch()); }};
}

CredentialNetworkSettings CaptureCredentialNetworkSettings(DatabaseInstance &db) {
	CredentialNetworkSettings settings;
	// A fresh connection sees the database's settings without the init connection's session
	// overrides. Its lookup also runs legacy getters: http_proxy lives in DBConfig::options,
	// which DatabaseInstance::TryGetCurrentSetting does not inspect in DuckDB 2.0.1.
	Connection con(db);
	auto capture = [&](const char *name) {
		Value value;
		if (con.context->TryGetCurrentSetting(name, value)) {
			// Empty values and false are significant: they can override environment defaults.
			settings.emplace_back(name, std::move(value));
		}
	};
	for (auto name : {"aws_network_calls_via_duckdb", "http_proxy", "http_proxy_username", "http_proxy_password"}) {
		capture(name);
	}
	if (UsesDuckDBHTTP(settings)) {
		// These are consumed by httpfs only on the opted-in AWS HTTP bridge. The native SDK
		// transport keeps its own configuration. Never clone the node's access restrictions.
		for (auto name : {"httpfs_client_implementation", "httpfs_connection_caching", "http_timeout", "http_retries",
		                  "http_retry_wait_ms", "http_retry_backoff", "http_keep_alive", "ca_cert_file",
		                  "enable_server_cert_verification", "enable_curl_server_cert_verification",
		                  "extra_http_headers"}) {
			capture(name);
		}
	}
	return settings;
}

ChainResolver PrivateDatabaseResolver(const ExtensionPolicy &policy, std::string extension_directory,
                                       CredentialNetworkSettings network_settings) {
	return [policy, extension_directory, network_settings = std::move(network_settings)](const ChainSecret &secret) {
		return ResolveInPrivateDatabase(secret, policy, extension_directory, network_settings);
	};
}

void CheckPrivateDatabase(const ExtensionPolicy &policy, const std::string &extension_directory,
                          const std::vector<ChainSecret> &secrets,
                          const CredentialNetworkSettings &network_settings) {
	for (auto &secret : secrets) {
		OpenPrivateDatabase(policy, extension_directory, secret.type, network_settings);
	}
}

CredentialRefresher::CredentialRefresher(DatabaseInstance &db, std::vector<ChainSecret> secrets,
                                         ChainResolver resolve, RefreshClocks clocks,
                                         std::chrono::milliseconds resolve_wait)
    : db(db), resolve(std::move(resolve)), clocks(std::move(clocks)), resolve_wait(resolve_wait),
      signal(std::make_shared<Signal>()) {
	auto now = this->clocks.wall_ms();
	for (auto &secret : secrets) {
		auto current = Current(db, secret);
		if (!current) {
			continue;
		}
		auto expiration = ExpirationMs(*current);
		auto first = expiration ? RefreshDeadline {std::max<int64_t>(*expiration - kRefreshBeforeExpiryMs - now, 0),
		                                           *expiration - kRefreshBeforeExpiryMs}
		                        : RefreshDeadline {kRefreshWithoutExpiryMs, std::nullopt};
		Tracked entry;
		entry.secret = std::move(secret);
		entry.expected = std::move(current);
		Schedule(entry, first);
		tracked.push_back(std::move(entry));
	}
}

CredentialRefresher::~CredentialRefresher() {
	{
		std::lock_guard<std::mutex> guard(signal->lock);
		signal->stopping = true;
	}
	signal->changed.notify_all();
	if (worker.joinable()) {
		worker.join();
	}
}

bool CredentialRefresher::Stopping() {
	std::lock_guard<std::mutex> guard(signal->lock);
	return signal->stopping;
}

bool CredentialRefresher::Due(const Tracked &entry) {
	return clocks.steady_ms() >= entry.due_steady_ms || (entry.due_wall_ms && clocks.wall_ms() >= *entry.due_wall_ms);
}

void CredentialRefresher::Schedule(Tracked &entry, RefreshDeadline deadline) {
	entry.due_steady_ms = clocks.steady_ms() + deadline.wait_ms;
	entry.due_wall_ms = deadline.wall_ms;
}

void CredentialRefresher::Release(Tracked &entry, const char *what_happened) {
	std::cerr << "[qod-node] secret '" << entry.secret.name.GetIdentifierName() << "' " << what_happened
	          << " after the node started: its credentials are no longer refreshed" << std::endl;
	entry.released = true;
	entry.pending.reset();
}

std::shared_ptr<CredentialRefresher::Resolution> CredentialRefresher::StartResolution(const ChainSecret &secret) {
	auto resolution = std::make_shared<Resolution>();
	resolution->warning_at_steady_ms = clocks.steady_ms() + resolve_wait.count();
	std::thread([resolution, signal = signal, resolve = resolve, secret] {
		unique_ptr<KeyValueSecret> fresh;
		std::string error;
		try {
			fresh = resolve(secret);
		} catch (std::exception &failure) {
			error = ErrorData(failure).RawMessage();
		} catch (...) {
			error = "unknown error";
		}
		{
			std::lock_guard<std::mutex> guard(signal->lock);
			resolution->fresh = std::move(fresh);
			resolution->error = std::move(error);
			resolution->answered = true;
		}
		signal->changed.notify_all();
	}).detach();
	return resolution;
}

bool CredentialRefresher::HasReadyResolutionLocked() const {
	return std::any_of(tracked.begin(), tracked.end(), [](const Tracked &entry) {
		return entry.pending && entry.pending->answered;
	});
}

bool CredentialRefresher::WaitForReady(std::chrono::milliseconds timeout) {
	std::unique_lock<std::mutex> guard(signal->lock);
	signal->changed.wait_for(guard, timeout, [this] { return signal->stopping || HasReadyResolutionLocked(); });
	return !signal->stopping && HasReadyResolutionLocked();
}

bool CredentialRefresher::Answered(Resolution &resolution) {
	std::lock_guard<std::mutex> guard(signal->lock);
	return resolution.answered;
}

bool CredentialRefresher::Apply(Tracked &entry, Resolution &resolution) {
	auto &name = entry.secret.name.GetIdentifierName();
	if (!resolution.error.empty()) {
		throw std::runtime_error(resolution.error);
	}
	if (!resolution.fresh || Text(*resolution.fresh, "key_id").empty()) {
		auto next_try_ms = Text(*entry.expected, "key_id").empty() ? kRefreshWithoutCredentialsMs : kRefreshRetryMs;
		Schedule(entry, {next_try_ms, std::nullopt});
		std::cerr << "[qod-node] cannot refresh the credentials of secret '" << name
		          << "', keeping the current ones: the credential chain handed out no credentials, next try in "
		          << next_try_ms / 60000 << " min" << std::endl;
		return false;
	}
	auto &fresh = *resolution.fresh;
	auto expiration = ExpirationMs(fresh);
	auto now = clocks.wall_ms();
	if (expiration && *expiration <= now) {
		throw std::runtime_error("the credential chain handed out credentials that expired at " +
		                         Instant(*expiration));
	}
	switch (InstallIfOurs(db, entry.secret, *entry.expected, fresh)) {
	case InstallOutcome::DROPPED:
		Release(entry, "was dropped");
		return false;
	case InstallOutcome::REPLACED:
		Release(entry, "was replaced");
		return false;
	case InstallOutcome::UNCHANGED:
		Schedule(entry, DeadlineAfterRefresh(expiration, now));
		return false;
	case InstallOutcome::INSTALLED:
		break;
	}
	entry.expected = std::move(resolution.fresh);
	Schedule(entry, DeadlineAfterRefresh(expiration, now));
	std::cerr << "[qod-node] refreshed the credentials of secret '" << name << "'"
	          << (expiration ? ", valid until " + Instant(*expiration) : std::string()) << std::endl;
	return true;
}

size_t CredentialRefresher::RefreshDue() {
	size_t replaced = 0;
	auto failed = [this](Tracked &entry, std::exception &error) {
		Schedule(entry, {kRefreshRetryMs, std::nullopt});
		std::cerr << "[qod-node] cannot refresh the credentials of secret '"
		          << entry.secret.name.GetIdentifierName()
		          << "', keeping the current ones: " << ErrorData(error).RawMessage() << std::endl;
	};

	// Collect answers first. Only this thread touches the serving database or the schedule.
	for (auto &entry : tracked) {
		if (Stopping()) {
			break;
		}
		try {
			if (!entry.pending || !Answered(*entry.pending)) {
				continue;
			}
			auto resolution = std::move(entry.pending);
			if (Apply(entry, *resolution)) {
				replaced++;
			}
		} catch (std::exception &error) {
			failed(entry, error);
		}
	}

	// Start all due resolutions without waiting for any one provider. One pending attempt per secret
	// bounds the threads even if a credential_process never answers.
	for (auto &entry : tracked) {
		if (Stopping()) {
			break;
		}
		try {
			if (entry.released || entry.pending || !Due(entry)) {
				continue;
			}
			switch (CurrentState(db, entry.secret, *entry.expected)) {
			case SecretState::DROPPED:
				Release(entry, "was dropped");
				continue;
			case SecretState::REPLACED:
				Release(entry, "was replaced");
				continue;
			case SecretState::OURS:
				break;
			}
			entry.pending = StartResolution(entry.secret);
		} catch (std::exception &error) {
			failed(entry, error);
		}
	}

	// A slow attempt remains pending: starting another one would leak a thread on every retry.
	for (auto &entry : tracked) {
		if (Stopping()) {
			break;
		}
		if (entry.pending && !entry.pending->reported && !Answered(*entry.pending) &&
		    clocks.steady_ms() >= entry.pending->warning_at_steady_ms) {
			entry.pending->reported = true;
			std::cerr << "[qod-node] cannot refresh the credentials of secret '"
			          << entry.secret.name.GetIdentifierName()
			          << "', keeping the current ones: the credential chain has not answered within "
			          << resolve_wait.count() << " ms" << std::endl;
		}
	}
	tracked.erase(std::remove_if(tracked.begin(), tracked.end(), [](const Tracked &entry) { return entry.released; }),
	              tracked.end());
	return replaced;
}

int64_t CredentialRefresher::MsUntilNextDue() {
	auto steady = clocks.steady_ms();
	auto wall = clocks.wall_ms();
	auto wait = kRefreshRetryMs;
	for (auto &entry : tracked) {
		if (entry.pending) {
			if (Answered(*entry.pending)) {
				return 0;
			}
			if (!entry.pending->reported) {
				wait = std::min(wait, entry.pending->warning_at_steady_ms - steady);
			}
			continue;
		}
		wait = std::min(wait, entry.due_steady_ms - steady);
		if (entry.due_wall_ms) {
			wait = std::min(wait, *entry.due_wall_ms - wall);
		}
	}
	return std::max<int64_t>(wait, 0);
}

size_t CredentialRefresher::Pending() const {
	return std::count_if(tracked.begin(), tracked.end(), [](const Tracked &entry) { return entry.pending != nullptr; });
}

size_t CredentialRefresher::Tracking() const {
	return tracked.size();
}

void CredentialRefresher::Start() {
	worker = std::thread([this] {
		while (!Stopping()) {
			RefreshDue();
			auto wait = std::chrono::milliseconds(MsUntilNextDue());
			WaitForReady(wait);
		}
	});
}

} // namespace qod
