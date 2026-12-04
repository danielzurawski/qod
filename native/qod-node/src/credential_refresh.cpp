#include "credential_refresh.hpp"

#include "init_runner.hpp"
#include "node_config.hpp"

#include "duckdb/catalog/catalog_transaction.hpp"
#include "duckdb/common/error_data.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/types/timestamp.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/secret/secret_manager.hpp"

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

std::optional<int64_t> ExpirationMs(const KeyValueSecret &secret) {
	Value expiration;
	if (!secret.TryGetValue(kExpiration, expiration) || expiration.IsNull()) {
		return std::nullopt;
	}
	return expiration.GetValue<int64_t>();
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

unique_ptr<DuckDB> OpenPrivateDatabase(const ExtensionPolicy &policy, const std::string &extension_directory,
                                       const Identifier &type) {
	DBConfig config;
	ApplyExtensionPolicy(config, policy);
	config.SetOptionByName("autoinstall_known_extensions", Value::BOOLEAN(false));
	config.SetOptionByName("threads", Value::BIGINT(1));
	if (!extension_directory.empty()) {
		config.SetOptionByName("extension_directory", Value(extension_directory));
	}
	auto private_db = make_uniq<DuckDB>(nullptr, &config);
	Connection con(*private_db);
	if (StringUtil::Lower(type.GetIdentifierName()) != "aws") {
		RunStrict(con, "LOAD httpfs", "loading httpfs");
	}
	RunStrict(con, "LOAD aws", "loading aws");
	return private_db;
}

unique_ptr<KeyValueSecret> ResolveInPrivateDatabase(const ChainSecret &secret, const ExtensionPolicy &policy,
                                                    const std::string &extension_directory) {
	auto private_db = OpenPrivateDatabase(policy, extension_directory, secret.type);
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

ChainResolver PrivateDatabaseResolver(const ExtensionPolicy &policy, std::string extension_directory) {
	return [policy, extension_directory](const ChainSecret &secret) {
		return ResolveInPrivateDatabase(secret, policy, extension_directory);
	};
}

void CheckPrivateDatabase(const ExtensionPolicy &policy, const std::string &extension_directory,
                          const std::vector<ChainSecret> &secrets) {
	for (auto &secret : secrets) {
		OpenPrivateDatabase(policy, extension_directory, secret.type);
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

bool CredentialRefresher::Await(Resolution &resolution) {
	std::unique_lock<std::mutex> guard(signal->lock);
	signal->changed.wait_for(guard, resolve_wait, [&] { return resolution.answered || signal->stopping; });
	return resolution.answered;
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
		auto next_try_ms = Text(*entry.expected, "key_id").empty() ? kRefreshWithoutExpiryMs : kRefreshRetryMs;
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
	for (auto &entry : tracked) {
		if (Stopping()) {
			break;
		}
		try {
			auto answered = entry.pending && Answered(*entry.pending);
			if (!answered && !Due(entry)) {
				continue;
			}
			if (!entry.pending) {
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
				answered = Await(*entry.pending);
			}
			if (!answered) {
				if (Stopping()) {
					break;
				}
				if (!entry.pending->reported) {
					entry.pending->reported = true;
					std::cerr << "[qod-node] cannot refresh the credentials of secret '"
					          << entry.secret.name.GetIdentifierName()
					          << "', keeping the current ones: the credential chain has not answered within "
					          << resolve_wait.count() << " ms" << std::endl;
				}
				Schedule(entry, {kRefreshRetryMs, std::nullopt});
				continue;
			}
			auto resolution = std::move(entry.pending);
			if (Apply(entry, *resolution)) {
				replaced++;
			}
		} catch (std::exception &error) {
			Schedule(entry, {kRefreshRetryMs, std::nullopt});
			std::cerr << "[qod-node] cannot refresh the credentials of secret '"
			          << entry.secret.name.GetIdentifierName()
			          << "', keeping the current ones: " << ErrorData(error).RawMessage() << std::endl;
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
		wait = std::min(wait, entry.due_steady_ms - steady);
		if (entry.due_wall_ms) {
			wait = std::min(wait, *entry.due_wall_ms - wall);
		}
	}
	return std::max(wait, kRefreshMinimumWaitMs);
}

size_t CredentialRefresher::Tracking() const {
	return tracked.size();
}

void CredentialRefresher::Start() {
	worker = std::thread([this] {
		while (!Stopping()) {
			RefreshDue();
			auto wait = std::chrono::milliseconds(MsUntilNextDue());
			std::unique_lock<std::mutex> guard(signal->lock);
			signal->changed.wait_for(guard, wait, [this] { return signal->stopping; });
		}
	});
}

} // namespace qod
