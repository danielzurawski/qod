// Tests for the credential refresh (credential_refresh.hpp), in two parts that CTest runs separately.
//
// `refresher`: the schedule, the static copy and the refresher against a fake credential chain, on
// secrets registered as the init SQL leaves them. Needs no extension and runs on every platform.
//
// `chain`: the release httpfs and aws extensions, with a secret created with PROVIDER credential_chain
// and REFRESH 'auto' from a profile whose credential_process hands out the keys of the current
// rotation, then the node's lock-down (enable_external_access = false). It shows that DuckDB's own
// refresh (replaying refresh_info through the provider) is refused from then on, and that the
// refresher installs the rotated keys anyway, leaves every other secret alone, and keeps a secret's
// keys when its refresh fails. The credential_process is a shell script, a cmd script on Windows.
// Exits 77 (CTest's skip) when httpfs or aws cannot be installed on this host.

#include "credential_refresh.hpp"
#include "duckdb.hpp"
#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/catalog_set.hpp"
#include "duckdb/catalog/catalog_transaction.hpp"
#include "duckdb/common/error_data.hpp"
#include "duckdb/common/types/timestamp.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/secret/secret.hpp"
#include "duckdb/main/secret/secret_manager.hpp"
#include "duckdb/main/secret/secret_storage.hpp"

#include <algorithm>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <limits>
#include <map>
#include <memory>
#include <mutex>
#include <sstream>
#include <string>
#include <thread>

#ifndef _WIN32
#include <unistd.h>
#endif

namespace {

int failures = 0;

void Expect(bool condition, const std::string &what) {
	if (!condition) {
		std::cerr << "FAIL: " << what << std::endl;
		failures++;
	}
}

constexpr int64_t kSecondMs = 1000;
constexpr int64_t kMinuteMs = 60 * kSecondMs;
constexpr int64_t kHourMs = 60 * kMinuteMs;
constexpr int64_t kExpiry = 1764750000000;

//! A copy of the secret `name` in `storage`, or nullptr.
duckdb::unique_ptr<duckdb::KeyValueSecret>
Read(duckdb::DatabaseInstance &db, const std::string &name,
     const std::string &storage = duckdb::SecretManager::TEMPORARY_STORAGE_NAME) {
	duckdb::Connection con(db);
	duckdb::unique_ptr<duckdb::KeyValueSecret> copy;
	con.context->RunFunctionInTransaction([&] {
		auto entry = duckdb::SecretManager::Get(*con.context)
		                 .GetSecretByName(duckdb::CatalogTransaction::GetSystemCatalogTransaction(*con.context), name,
		                                  storage);
		if (entry) {
			copy = duckdb::make_uniq<duckdb::KeyValueSecret>(entry->secret->Cast<duckdb::KeyValueSecret>());
		}
	});
	return copy;
}

//! The value of `key` in `secret` as text, "<missing>" when it has none.
std::string Key(const duckdb::KeyValueSecret &secret, const std::string &key) {
	duckdb::Value value;
	return secret.TryGetValue(duckdb::Identifier(key), value) ? value.ToString() : "<missing>";
}

std::string KeyOf(duckdb::DatabaseInstance &db, const std::string &name, const std::string &key,
                  const std::string &storage = duckdb::SecretManager::TEMPORARY_STORAGE_NAME) {
	auto secret = Read(db, name, storage);
	return secret ? Key(*secret, key) : "<no secret>";
}

//! The name and key id of the secret DuckDB looks up for `url`, or "<none>".
std::string LookedUpSecret(duckdb::DatabaseInstance &db, const std::string &url) {
	duckdb::Connection con(db);
	std::string found = "<none>";
	con.context->RunFunctionInTransaction([&] {
		auto match = duckdb::SecretManager::Get(*con.context)
		                 .LookupSecret(duckdb::CatalogTransaction::GetSystemCatalogTransaction(*con.context), url, "s3");
		if (match.HasMatch()) {
			auto &secret = match.GetSecret().Cast<duckdb::KeyValueSecret>();
			found = secret.GetName().GetIdentifierName() + " " + Key(secret, "key_id");
		}
	});
	return found;
}

void Run(duckdb::Connection &con, const std::string &sql) {
	auto result = con.Query(sql);
	Expect(!result->HasError(), sql + ": " + (result->HasError() ? result->GetError() : ""));
}

void Write(const std::string &path, const std::string &text) {
	std::ofstream out(path, std::ios::trunc);
	out << text;
}

//! A credential_chain secret as the aws extension creates it: the given key id and, when not 0, an
//! expiry, with refresh_info.
duckdb::unique_ptr<duckdb::KeyValueSecret> ChainSecretWith(const std::string &name, const std::string &key_id,
                                                           int64_t expiration_ms) {
	auto secret = duckdb::make_uniq<duckdb::KeyValueSecret>(duckdb::vector<std::string> {"s3://qod-fake/"},
	                                                        duckdb::Identifier("s3"),
	                                                        duckdb::Identifier("credential_chain"),
	                                                        duckdb::Identifier(name));
	secret->redact_keys = {"secret", "session_token"};
	if (!key_id.empty()) {
		secret->secret_map["key_id"] = duckdb::Value(key_id);
		secret->secret_map["secret"] = duckdb::Value("s-" + key_id);
		secret->secret_map["session_token"] = duckdb::Value("t-" + key_id);
	}
	secret->secret_map["region"] = duckdb::Value("eu-central-1");
	if (expiration_ms != 0) {
		secret->secret_map["expiration_epoch_ms"] = duckdb::Value::BIGINT(expiration_ms);
	}
	duckdb::child_list_t<duckdb::Value> options {{"refresh", duckdb::Value("auto")},
	                                             {"region", duckdb::Value("eu-central-1")}};
	secret->secret_map["refresh_info"] = duckdb::Value::STRUCT(options);
	return secret;
}

//! Installs a credential_chain secret in `storage` as the init SQL leaves it, or, over an existing one, as a
//! superuser's CREATE OR REPLACE would.
void RegisterIn(duckdb::DatabaseInstance &db, const std::string &storage, duckdb::SecretPersistType persist_type,
                const std::string &name, const std::string &key_id, int64_t expiration_ms) {
	duckdb::Connection con(db);
	con.context->RunFunctionInTransaction([&] {
		duckdb::SecretManager::Get(*con.context)
		    .RegisterSecret(duckdb::CatalogTransaction::GetSystemCatalogTransaction(*con.context),
		                    ChainSecretWith(name, key_id, expiration_ms), duckdb::OnCreateConflict::REPLACE_ON_CONFLICT,
		                    persist_type, storage);
	});
}

//! Installs a TEMPORARY credential_chain secret as the init SQL leaves it, or, over an existing one, as a
//! superuser's CREATE OR REPLACE would.
void Register(duckdb::DatabaseInstance &db, const std::string &name, const std::string &key_id,
              int64_t expiration_ms) {
	RegisterIn(db, duckdb::SecretManager::TEMPORARY_STORAGE_NAME, duckdb::SecretPersistType::TEMPORARY, name, key_id,
	           expiration_ms);
}

void Drop(duckdb::DatabaseInstance &db, const std::string &name) {
	duckdb::Connection con(db);
	con.context->RunFunctionInTransaction([&] {
		duckdb::SecretManager::Get(*con.context)
		    .DropSecretByName(duckdb::CatalogTransaction::GetSystemCatalogTransaction(*con.context),
		                      duckdb::Identifier(name), duckdb::OnEntryNotFound::THROW_EXCEPTION,
		                      duckdb::SecretPersistType::TEMPORARY,
		                      duckdb::Identifier(duckdb::SecretManager::TEMPORARY_STORAGE_NAME));
	});
}

//! A secret storage of the test's own, temporary or persistent, that keeps its secrets in memory. Its next read
//! of a secret by name fails once the test sets `fail_next_read`, as a failed read transaction would.
class TestSecretStorage : public duckdb::CatalogSetSecretStorage {
public:
	TestSecretStorage(duckdb::DatabaseInstance &db, const std::string &name, int64_t tie_break_offset,
	                  bool persistent_storage)
	    : CatalogSetSecretStorage(db, name, tie_break_offset) {
		secrets = duckdb::make_uniq<duckdb::CatalogSet>(duckdb::Catalog::GetSystemCatalog(db));
		persistent = persistent_storage;
	}

	duckdb::unique_ptr<duckdb::SecretEntry>
	StoreSecret(duckdb::unique_ptr<const duckdb::BaseSecret> secret, duckdb::OnCreateConflict on_conflict,
	            duckdb::optional_ptr<duckdb::CatalogTransaction> transaction = nullptr) override {
		auto result = CatalogSetSecretStorage::StoreSecret(std::move(secret), on_conflict, transaction);
		if (result && on_store) {
			on_store(result->secret->Cast<duckdb::KeyValueSecret>());
		}
		return result;
	}

	duckdb::unique_ptr<duckdb::SecretEntry>
	GetSecretByName(const std::string &name,
	                duckdb::optional_ptr<duckdb::CatalogTransaction> transaction = nullptr) override {
		if (fail_next_read.exchange(false)) {
			throw duckdb::IOException("the secret storage failed a read");
		}
		return CatalogSetSecretStorage::GetSecretByName(name, transaction);
	}

	std::atomic<bool> fail_next_read {false};
	std::function<void(const duckdb::KeyValueSecret &)> on_store;
};

//! Adds a TestSecretStorage to `db`'s secret manager, which owns it from then on.
TestSecretStorage &LoadTestStorage(duckdb::DatabaseInstance &db, const std::string &name, int64_t tie_break_offset,
                                   bool persistent_storage) {
	auto storage = duckdb::make_uniq<TestSecretStorage>(db, name, tie_break_offset, persistent_storage);
	auto &loaded = *storage;
	duckdb::SecretManager::Get(db).LoadSecretStorage(std::move(storage));
	return loaded;
}

//! A wall clock and a steady clock that move only when the test moves them.
struct FakeClocks {
	int64_t wall = kExpiry - 10 * kMinuteMs;
	int64_t steady = 0;

	void Advance(int64_t ms) {
		wall += ms;
		steady += ms;
	}
	qod::RefreshClocks Clocks() {
		return {[this] { return wall; }, [this] { return steady; }};
	}
};

//! What a fake credential chain hands out for one secret.
struct FakeKeys {
	std::string key_id;
	int64_t expiration_ms = 0;
};

//! A credential chain for the refresher checks: hands out `keys[name]`, throws while `failing`.
struct FakeChain {
	std::atomic<int> calls {0};
	bool failing = false;
	std::map<std::string, FakeKeys> keys;
	std::function<void(const qod::ChainSecret &)> while_answering;

	qod::ChainResolver Resolver() {
		return [this](const qod::ChainSecret &secret) {
			calls++;
			if (failing) {
				throw std::runtime_error("the source is down");
			}
			if (while_answering) {
				while_answering(secret);
			}
			const auto &answers = keys;
			auto found = answers.find(secret.name.GetIdentifierName());
			auto answer = found == answers.end() ? FakeKeys {} : found->second;
			return ChainSecretWith(secret.name.GetIdentifierName(), answer.key_id, answer.expiration_ms);
		};
	}
};

//! Drives the nonblocking refresher until all attempts started in this pass have been collected.
//! The fake clock stays fixed until then, and the fixture can safely change its next answers after it.
size_t RefreshAndWait(qod::CredentialRefresher &refresher,
                      std::chrono::milliseconds timeout = std::chrono::seconds(5)) {
	auto until = std::chrono::steady_clock::now() + timeout;
	auto replaced = refresher.RefreshDue();
	while (refresher.Pending() != 0) {
		auto left = std::chrono::duration_cast<std::chrono::milliseconds>(until - std::chrono::steady_clock::now());
		if (left.count() <= 0 || !refresher.WaitForReady(left)) {
			Expect(false, "the credential chain answers before the test's deadline");
			break;
		}
		replaced += refresher.RefreshDue();
	}
	return replaced;
}

void TestSchedule() {
	const int64_t now = kExpiry;
	auto in_two_hours = qod::DeadlineAfterRefresh(now + 2 * kHourMs, now);
	Expect(in_two_hours.wall_ms == now + 2 * kHourMs - qod::kRefreshBeforeExpiryMs &&
	           in_two_hours.wait_ms == 2 * kHourMs - qod::kRefreshBeforeExpiryMs,
	       "credentials expiring in 2 h are refreshed 15 min before they expire");
	auto in_ten_minutes = qod::DeadlineAfterRefresh(now + 10 * kMinuteMs, now);
	Expect(in_ten_minutes.wall_ms == now + qod::kRefreshRetryMs && in_ten_minutes.wait_ms == qod::kRefreshRetryMs,
	       "credentials expiring in 10 min are refreshed again in a minute");
	auto in_45_seconds = qod::DeadlineAfterRefresh(now + 45 * kSecondMs, now);
	Expect(in_45_seconds.wall_ms == now + 22500 && in_45_seconds.wait_ms == 22500,
	       "credentials expiring in 45 s are refreshed again after half their remaining life");
	auto in_one_second = qod::DeadlineAfterRefresh(now + kSecondMs, now);
	Expect(in_one_second.wait_ms == qod::kRefreshMinimumWaitMs,
	       "credentials expiring in 1 s are refreshed again no sooner than a second later");
	auto no_expiry = qod::DeadlineAfterRefresh(std::nullopt, now);
	Expect(!no_expiry.wall_ms && no_expiry.wait_ms == qod::kRefreshWithoutExpiryMs,
	       "credentials without an expiry are refreshed every 4 min");
}

void TestStaticCopy() {
	duckdb::KeyValueSecret fresh(duckdb::vector<std::string> {"s3://qod-a/", "s3://qod-b/"}, duckdb::Identifier("s3"),
	                             duckdb::Identifier("credential_chain"), duckdb::Identifier("qod_ice_t"));
	fresh.redact_keys = {"secret", "session_token"};
	fresh.secret_map["key_id"] = duckdb::Value("AKIAQODCOPY");
	fresh.secret_map["secret"] = duckdb::Value("copy-secret");
	fresh.secret_map["session_token"] = duckdb::Value("copy-token");
	fresh.secret_map["region"] = duckdb::Value("eu-central-1");
	fresh.secret_map["endpoint"] = duckdb::Value("s3.amazonaws.com");
	fresh.secret_map["expiration_epoch_ms"] = duckdb::Value::BIGINT(kExpiry);
	duckdb::child_list_t<duckdb::Value> options {{"refresh", duckdb::Value("auto")}};
	fresh.secret_map["refresh_info"] = duckdb::Value::STRUCT(options);

	auto copy = qod::StaticCopy(fresh);
	auto &kv = copy->Cast<duckdb::KeyValueSecret>();
	Expect(Key(kv, "refresh_info") == "<missing>", "the static copy drops refresh_info");
	for (auto key : {"key_id", "secret", "session_token", "region", "endpoint", "expiration_epoch_ms"}) {
		Expect(Key(kv, key) == Key(fresh, key), std::string("the static copy keeps ") + key);
	}
	Expect(kv.secret_map.size() == fresh.secret_map.size() - 1, "the static copy adds no key");
	Expect(kv.redact_keys == fresh.redact_keys, "the static copy keeps the redaction");
	Expect(kv.GetName().GetIdentifierName() == "qod_ice_t" && kv.GetType().GetIdentifierName() == "s3" &&
	           kv.GetProvider().GetIdentifierName() == "credential_chain" && kv.GetScope() == fresh.GetScope(),
	       "the static copy keeps the name, type, provider and scope");
}

void TestFindChainSecrets() {
	duckdb::DuckDB db(nullptr);
	Register(*db.instance, "qod_fake", "K1", kExpiry);
	Register(*db.instance, "qod_fake_no_expiry", "N1", 0);
	auto secrets = qod::FindChainSecrets(*db.instance);
	Expect(secrets.size() == 2, "both credential_chain secrets with refresh_info are found");
	for (auto &secret : secrets) {
		Expect(secret.options.count("region") == 1 && secret.options.at("region").ToString() == "eu-central-1",
		       "a found secret carries the options of its refresh_info");
		Expect(secret.storage == duckdb::SecretManager::TEMPORARY_STORAGE_NAME, "a found secret names its storage");
		Expect(secret.scope == duckdb::vector<std::string> {"s3://qod-fake/"}, "a found secret carries its scope");
	}
}

void TestPersistentChainSecret() {
	duckdb::DuckDB db(nullptr);
	LoadTestStorage(*db.instance, "qod_persistent", 30, true);
	Register(*db.instance, "qod_fake", "K1", kExpiry);
	RegisterIn(*db.instance, "qod_persistent", duckdb::SecretPersistType::PERSISTENT, "qod_fake_persistent", "P1",
	           kExpiry);
	std::string error;
	try {
		qod::FindChainSecrets(*db.instance);
	} catch (std::exception &failure) {
		error = failure.what();
	}
	Expect(error.find("secret 'qod_fake_persistent' is persistent") != std::string::npos,
	       "a persistent credential_chain secret with refresh_info fails the search, so the node does not start: " +
	           error);
}

//! The refresher's schedule: before the expiry, after failures, with unchanged and rotated keys.
void TestRefreshSchedule() {
	duckdb::DuckDB db(nullptr);
	Register(*db.instance, "qod_fake", "K1", kExpiry);
	FakeClocks clocks;
	clocks.wall = kExpiry - 20 * kMinuteMs;
	FakeChain chain;
	qod::CredentialRefresher refresher(*db.instance, qod::FindChainSecrets(*db.instance), chain.Resolver(),
	                                   clocks.Clocks());

	Expect(RefreshAndWait(refresher) == 0 && chain.calls == 0, "nothing is refreshed 20 min before the expiry");

	clocks.Advance(10 * kMinuteMs);
	chain.failing = true;
	Expect(RefreshAndWait(refresher) == 0 && chain.calls == 1, "a failed refresh replaces nothing");
	Expect(KeyOf(*db.instance, "qod_fake", "key_id") == "K1", "a failed refresh keeps the current keys");

	clocks.Advance(30 * kSecondMs);
	Expect(RefreshAndWait(refresher) == 0 && chain.calls == 1, "a failed refresh is not tried again within a minute");

	clocks.Advance(31 * kSecondMs);
	chain.failing = false;
	chain.keys["qod_fake"] = {"K2", kExpiry + kHourMs};
	Expect(RefreshAndWait(refresher) == 1 && chain.calls == 2, "a failed refresh is tried again after a minute");
	Expect(KeyOf(*db.instance, "qod_fake", "key_id") == "K2", "the retried refresh installs the new keys");
	Expect(KeyOf(*db.instance, "qod_fake", "refresh_info") == "<missing>", "the installed secret has no refresh_info");
	Expect(KeyOf(*db.instance, "qod_fake", "expiration_epoch_ms") == std::to_string(kExpiry + kHourMs),
	       "the installed secret names the new expiry");

	clocks.Advance(kExpiry + kHourMs - 10 * kMinuteMs - clocks.wall);
	Expect(RefreshAndWait(refresher) == 0 && chain.calls == 3, "the source's unchanged keys replace nothing");
	Expect(KeyOf(*db.instance, "qod_fake", "key_id") == "K2", "unchanged keys stay");

	clocks.Advance(30 * kSecondMs);
	Expect(RefreshAndWait(refresher) == 0 && chain.calls == 3,
	       "unchanged keys due for a refresh are not tried again within a minute");
	clocks.Advance(31 * kSecondMs);
	chain.keys["qod_fake"] = {"K3", kExpiry + 2 * kHourMs};
	Expect(RefreshAndWait(refresher) == 1 && chain.calls == 4, "rotated keys replace the secret on the next try");
	Expect(KeyOf(*db.instance, "qod_fake", "key_id") == "K3", "the secret carries the rotated keys");
}

void TestNoCredentialsForSecretWithKeys() {
	duckdb::DuckDB db(nullptr);
	Register(*db.instance, "qod_fake", "K1", kExpiry);
	FakeClocks clocks;
	FakeChain chain;
	chain.keys["qod_fake"] = {"", 0};
	qod::CredentialRefresher refresher(*db.instance, qod::FindChainSecrets(*db.instance), chain.Resolver(),
	                                   clocks.Clocks());

	Expect(RefreshAndWait(refresher) == 0 && chain.calls == 1, "a chain that hands out no credentials replaces nothing");
	Expect(KeyOf(*db.instance, "qod_fake", "key_id") == "K1", "a chain without credentials keeps the current keys");
	clocks.Advance(30 * kSecondMs);
	Expect(RefreshAndWait(refresher) == 0 && chain.calls == 1,
	       "a chain that handed out no credentials is not asked again within a minute");
	clocks.Advance(31 * kSecondMs);
	Expect(RefreshAndWait(refresher) == 0 && chain.calls == 2,
	       "a chain that handed out no credentials for a secret with keys is asked again after a minute");
	chain.keys["qod_fake"] = {"K2", kExpiry + kHourMs};
	clocks.Advance(qod::kRefreshRetryMs + kSecondMs);
	Expect(RefreshAndWait(refresher) == 1 && chain.calls == 3, "the chain's keys replace the secret once it has some");
	Expect(KeyOf(*db.instance, "qod_fake", "key_id") == "K2", "the secret carries the chain's keys before K1 expires");
}

void TestNoCredentialsForSecretWithoutKeys() {
	duckdb::DuckDB db(nullptr);
	Register(*db.instance, "qod_fake", "", 0);
	FakeClocks clocks;
	FakeChain chain;
	chain.keys["qod_fake"] = {"", 0};
	qod::CredentialRefresher refresher(*db.instance, qod::FindChainSecrets(*db.instance), chain.Resolver(),
	                                   clocks.Clocks());

	clocks.Advance(qod::kRefreshWithoutExpiryMs);
	Expect(RefreshAndWait(refresher) == 0 && chain.calls == 1,
	       "a secret without keys is first refreshed after 4 min, and no credentials replace nothing");
	clocks.Advance(qod::kRefreshWithoutExpiryMs + kSecondMs);
	Expect(RefreshAndWait(refresher) == 0 && chain.calls == 1,
	       "a chain that handed out no credentials for a secret without keys is not asked again after 4 min");
	clocks.Advance(qod::kRefreshWithoutCredentialsMs - qod::kRefreshWithoutExpiryMs);
	chain.keys["qod_fake"] = {"K1", kExpiry + kHourMs};
	Expect(RefreshAndWait(refresher) == 1 && chain.calls == 2, "it is asked again after 15 min");
	Expect(KeyOf(*db.instance, "qod_fake", "key_id") == "K1", "the secret carries the chain's first keys");
}

//! Credentials that name no expiry, and those that name only the AWS SDK's "never expires" (what the aws
//! extension stores for an EC2 instance profile's credentials and for static keys), are refreshed every
//! kRefreshWithoutExpiryMs: read as a real expiry, that value would put the first refresh centuries away.
void TestWithoutExpiry() {
	// time_point::max in ms where the system clock counts nanoseconds (Linux), microseconds (macOS) and
	// 100 ns (Windows).
	const int64_t never_ns = std::numeric_limits<int64_t>::max() / 1000000;
	const int64_t never_us = std::numeric_limits<int64_t>::max() / 1000;
	const int64_t never_100ns = std::numeric_limits<int64_t>::max() / 10000;
	Expect(never_ns >= qod::kNoExpiryFromMs, "the SDK's never-expires on Linux reads as no expiry");
	duckdb::DuckDB db(nullptr);
	Register(*db.instance, "qod_no_expiry", "N1", 0);
	Register(*db.instance, "qod_never_ns", "A1", never_ns);
	Register(*db.instance, "qod_never_us", "B1", never_us);
	Register(*db.instance, "qod_never_100ns", "C1", never_100ns);
	FakeClocks clocks;
	FakeChain chain;
	chain.keys["qod_no_expiry"] = {"N1", 0};
	chain.keys["qod_never_ns"] = {"A1", never_ns};
	chain.keys["qod_never_us"] = {"B1", never_us};
	chain.keys["qod_never_100ns"] = {"C1", never_100ns};
	qod::CredentialRefresher refresher(*db.instance, qod::FindChainSecrets(*db.instance), chain.Resolver(),
	                                   clocks.Clocks());

	clocks.Advance(qod::kRefreshWithoutExpiryMs - kSecondMs);
	Expect(RefreshAndWait(refresher) == 0 && chain.calls == 0, "credentials without an expiry are not due before 4 min");
	clocks.Advance(kSecondMs);
	Expect(RefreshAndWait(refresher) == 0 && chain.calls == 4,
	       "credentials without an expiry, or with the SDK's never-expires, are refreshed after 4 min; unchanged "
	       "keys replace nothing");

	clocks.Advance(qod::kRefreshWithoutExpiryMs);
	chain.keys["qod_no_expiry"] = {"N2", 0};
	chain.keys["qod_never_ns"] = {"A2", never_ns};
	chain.keys["qod_never_us"] = {"B2", never_us};
	chain.keys["qod_never_100ns"] = {"C2", never_100ns};
	Expect(RefreshAndWait(refresher) == 4 && chain.calls == 8, "rotated keys are installed 4 min later");
	Expect(KeyOf(*db.instance, "qod_no_expiry", "key_id") == "N2", "the secret without an expiry got the new keys");
	Expect(KeyOf(*db.instance, "qod_never_ns", "key_id") == "A2" &&
	           KeyOf(*db.instance, "qod_never_us", "key_id") == "B2" &&
	           KeyOf(*db.instance, "qod_never_100ns", "key_id") == "C2",
	       "the secrets with the SDK's never-expires got the new keys");
	Expect(KeyOf(*db.instance, "qod_never_ns", "expiration_epoch_ms") == std::to_string(never_ns),
	       "the installed secret keeps the value the aws extension stored");
	Expect(refresher.Tracking() == 4, "every secret is still refreshed");
}

void TestExpiredAnswer() {
	duckdb::DuckDB db(nullptr);
	Register(*db.instance, "qod_fake", "K1", kExpiry);
	FakeClocks clocks;
	FakeChain chain;
	chain.keys["qod_fake"] = {"K2", clocks.wall - kSecondMs};
	qod::CredentialRefresher refresher(*db.instance, qod::FindChainSecrets(*db.instance), chain.Resolver(),
	                                   clocks.Clocks());

	Expect(RefreshAndWait(refresher) == 0 && chain.calls == 1, "credentials that already expired replace nothing");
	Expect(KeyOf(*db.instance, "qod_fake", "key_id") == "K1", "expired credentials keep the current keys");
	clocks.Advance(qod::kRefreshRetryMs + kSecondMs);
	chain.keys["qod_fake"] = {"K2", kExpiry + kHourMs};
	Expect(RefreshAndWait(refresher) == 1 && chain.calls == 2, "the chain is asked again after a minute");
}

void TestShortLived() {
	duckdb::DuckDB db(nullptr);
	Register(*db.instance, "qod_fake", "K1", kExpiry);
	FakeClocks clocks;
	FakeChain chain;
	chain.keys["qod_fake"] = {"K2", clocks.wall + 45 * kSecondMs};
	qod::CredentialRefresher refresher(*db.instance, qod::FindChainSecrets(*db.instance), chain.Resolver(),
	                                   clocks.Clocks());

	Expect(RefreshAndWait(refresher) == 1, "credentials that live 45 s are installed");
	Expect(refresher.MsUntilNextDue() == 22500, "the refresher wakes up again after half their life");
	clocks.Advance(22 * kSecondMs);
	Expect(RefreshAndWait(refresher) == 0 && chain.calls == 1, "they are not refreshed before half their life");
	clocks.Advance(kSecondMs);
	chain.keys["qod_fake"] = {"K3", clocks.wall + kHourMs};
	Expect(RefreshAndWait(refresher) == 1 && chain.calls == 2, "they are refreshed after half their life");
}

void TestClockSteps() {
	duckdb::DuckDB db(nullptr);
	Register(*db.instance, "qod_fake", "K1", kExpiry);
	FakeClocks clocks;
	FakeChain chain;
	chain.failing = true;
	qod::CredentialRefresher refresher(*db.instance, qod::FindChainSecrets(*db.instance), chain.Resolver(),
	                                   clocks.Clocks());

	Expect(RefreshAndWait(refresher) == 0 && chain.calls == 1, "the first try fails");
	clocks.wall -= kHourMs;
	clocks.Advance(qod::kRefreshRetryMs + kSecondMs);
	chain.failing = false;
	chain.keys["qod_fake"] = {"K2", kExpiry + 6 * kHourMs};
	Expect(RefreshAndWait(refresher) == 1 && chain.calls == 2, "a wall clock step back does not delay the retry");

	clocks.wall = kExpiry + 6 * kHourMs - qod::kRefreshBeforeExpiryMs;
	chain.keys["qod_fake"] = {"K3", kExpiry + 12 * kHourMs};
	Expect(RefreshAndWait(refresher) == 1 && chain.calls == 3,
	       "a wall clock step forward past the refresh time refreshes before the steady clock gets there");
}

void TestOwnership() {
	duckdb::DuckDB db(nullptr);
	Register(*db.instance, "qod_gone", "G1", kExpiry);
	Register(*db.instance, "qod_replaced", "R1", kExpiry);
	Register(*db.instance, "qod_replaced_meanwhile", "M1", kExpiry);
	Register(*db.instance, "qod_dropped_meanwhile", "D1", kExpiry);
	FakeClocks clocks;
	clocks.wall = kExpiry - 20 * kMinuteMs;
	FakeChain chain;
	for (auto name : {"qod_gone", "qod_replaced", "qod_replaced_meanwhile", "qod_dropped_meanwhile"}) {
		chain.keys[name] = {std::string(name) + "-fresh", kExpiry + kHourMs};
	}
	chain.while_answering = [&](const qod::ChainSecret &secret) {
		if (secret.name.GetIdentifierName() == "qod_replaced_meanwhile") {
			Register(*db.instance, "qod_replaced_meanwhile", "M9", kExpiry);
		}
		if (secret.name.GetIdentifierName() == "qod_dropped_meanwhile") {
			Drop(*db.instance, "qod_dropped_meanwhile");
		}
	};
	qod::CredentialRefresher refresher(*db.instance, qod::FindChainSecrets(*db.instance), chain.Resolver(),
	                                   clocks.Clocks());
	Expect(refresher.Tracking() == 4, "the refresher tracks the four secrets");

	Drop(*db.instance, "qod_gone");
	Register(*db.instance, "qod_replaced", "R9", kExpiry);
	clocks.Advance(10 * kMinuteMs);
	Expect(RefreshAndWait(refresher) == 0, "neither a dropped nor a replaced secret is refreshed");
	Expect(Read(*db.instance, "qod_gone") == nullptr, "a dropped secret is not created again");
	Expect(KeyOf(*db.instance, "qod_replaced", "key_id") == "R9", "a replaced secret is not overwritten");
	Expect(KeyOf(*db.instance, "qod_replaced_meanwhile", "key_id") == "M9",
	       "a secret replaced while the chain answers is not overwritten");
	Expect(Read(*db.instance, "qod_dropped_meanwhile") == nullptr,
	       "a secret dropped while the chain answers is not created again");
	Expect(chain.calls == 2, "the chain is asked only for the secrets that were still the refresher's");
	Expect(refresher.Tracking() == 0, "the refresher no longer tracks any of them");

	clocks.Advance(kHourMs);
	Expect(RefreshAndWait(refresher) == 0 && chain.calls == 2, "a released secret is not tried again");
}

//! A step of one secret's refresh that throws (here the read of the secret before the chain is asked) keeps its
//! keys and is tried again after a minute. It does not leave the refresh run, so the refresher's thread goes on,
//! and the other secrets are refreshed as before.
void TestFailedStep() {
	duckdb::DuckDB db(nullptr);
	auto &flaky = LoadTestStorage(*db.instance, "qod_flaky", 15, false);
	RegisterIn(*db.instance, "qod_flaky", duckdb::SecretPersistType::TEMPORARY, "qod_fake_flaky", "F1", kExpiry);
	Register(*db.instance, "qod_fake", "K1", kExpiry);
	FakeClocks clocks;
	FakeChain chain;
	chain.keys["qod_fake_flaky"] = {"F2", kExpiry + kHourMs};
	chain.keys["qod_fake"] = {"K2", kExpiry + kHourMs};
	qod::CredentialRefresher refresher(*db.instance, qod::FindChainSecrets(*db.instance), chain.Resolver(),
	                                   clocks.Clocks());
	Expect(refresher.Tracking() == 2, "the refresher tracks the secrets of both storages");

	flaky.fail_next_read = true;
	size_t replaced = 0;
	std::string escaped;
	try {
		replaced = RefreshAndWait(refresher);
	} catch (std::exception &error) {
		escaped = error.what();
	}
	Expect(escaped.empty(), "a failed read of a secret does not leave the refresh run: " + escaped);
	Expect(replaced == 1 && chain.calls == 1, "the other secret is refreshed in the same run");
	Expect(KeyOf(*db.instance, "qod_fake_flaky", "key_id", "qod_flaky") == "F1",
	       "the secret whose read failed keeps its keys");
	Expect(KeyOf(*db.instance, "qod_fake", "key_id") == "K2", "the other secret carries the new keys");

	clocks.Advance(30 * kSecondMs);
	Expect(RefreshAndWait(refresher) == 0 && chain.calls == 1, "a failed step is not tried again within a minute");
	clocks.Advance(31 * kSecondMs);
	Expect(RefreshAndWait(refresher) == 1 && chain.calls == 2, "a failed step is tried again after a minute");
	Expect(KeyOf(*db.instance, "qod_fake_flaky", "key_id", "qod_flaky") == "F2", "the retry installs the new keys");
}

//! A credential chain that answers only when the test opens the gate.
struct Gate {
	std::mutex lock;
	std::condition_variable changed;
	int calls = 0;
	bool open = false;
	bool answered = false;
	bool finished = false;

	template <class Predicate>
	bool WaitFor(Predicate predicate) {
		std::unique_lock<std::mutex> guard(lock);
		return changed.wait_for(guard, std::chrono::seconds(5), predicate);
	}
	void Open() {
		{
			std::lock_guard<std::mutex> guard(lock);
			open = true;
		}
		changed.notify_all();
	}
};

//! The last resolver copy is destroyed after the detached thread has published its answer. This lets
//! the shutdown test observe a late completion without sleeping or keeping a reference to the refresher.
struct ResolverLifetime {
	explicit ResolverLifetime(std::shared_ptr<Gate> gate) : gate(std::move(gate)) {
	}
	~ResolverLifetime() {
		{
			std::lock_guard<std::mutex> guard(gate->lock);
			gate->finished = true;
		}
		gate->changed.notify_all();
	}
	std::shared_ptr<Gate> gate;
};

qod::ChainResolver GatedResolver(std::shared_ptr<Gate> gate, int64_t expiration_ms) {
	auto lifetime = std::make_shared<ResolverLifetime>(gate);
	return [gate, lifetime, expiration_ms](const qod::ChainSecret &secret) {
		std::unique_lock<std::mutex> guard(gate->lock);
		gate->calls++;
		gate->changed.notify_all();
		gate->changed.wait(guard, [&] { return gate->open; });
		auto fresh = ChainSecretWith(secret.name.GetIdentifierName(), "K2", expiration_ms);
		gate->answered = true;
		gate->changed.notify_all();
		return fresh;
	};
}

void TestHungChain() {
	duckdb::DuckDB db(nullptr);
	Register(*db.instance, "qod_slow", "K1", kExpiry);
	FakeClocks clocks;
	auto gate = std::make_shared<Gate>();
	qod::CredentialRefresher refresher(*db.instance, qod::FindChainSecrets(*db.instance),
	                                   GatedResolver(gate, kExpiry + kHourMs), clocks.Clocks(),
	                                   std::chrono::milliseconds(100));

	Expect(refresher.RefreshDue() == 0, "a chain that does not answer replaces nothing");
	Expect(gate->WaitFor([&] { return gate->calls == 1; }), "the pending resolver starts");
	Expect(KeyOf(*db.instance, "qod_slow", "key_id") == "K1", "a chain that does not answer keeps the current keys");
	Expect(refresher.MsUntilNextDue() == 100, "pending work waits for its warning, not its past refresh deadline");
	std::ostringstream warnings;
	auto previous = std::cerr.rdbuf(warnings.rdbuf());
	clocks.Advance(100);
	Expect(refresher.RefreshDue() == 0, "a chain that has still not answered replaces nothing");
	auto first_warning = warnings.str();
	clocks.Advance(qod::kRefreshRetryMs + kSecondMs);
	Expect(refresher.RefreshDue() == 0, "a reported slow chain stays pending");
	std::cerr.rdbuf(previous);
	Expect(first_warning.find("has not answered within 100 ms") != std::string::npos,
	       "a pending attempt is reported at its steady-clock warning deadline");
	Expect(warnings.str() == first_warning, "a slow attempt is reported only once");
	Expect(gate->WaitFor([&] { return gate->calls == 1; }), "a chain that has not answered is not asked again");
	Expect(refresher.Pending() == 1, "a slow secret has only one pending resolution");
	Expect(refresher.MsUntilNextDue() == qod::kRefreshRetryMs,
	       "a reported pending resolution does not cause a busy loop");

	gate->Open();
	Expect(gate->WaitFor([&] { return gate->answered; }), "the chain answers once the gate opens");
	Expect(refresher.WaitForReady(std::chrono::seconds(5)), "the answer is published before the wait times out");
	Expect(refresher.WaitForReady(std::chrono::milliseconds(0)),
	       "an answer published before the wait starts is immediately ready");
	auto replaced = RefreshAndWait(refresher);
	Expect(replaced == 1 && KeyOf(*db.instance, "qod_slow", "key_id") == "K2", "the late answer is installed");
}

void TestLateExpiredAnswer() {
	duckdb::DuckDB db(nullptr);
	Register(*db.instance, "qod_late", "K1", kExpiry);
	FakeClocks clocks;
	auto gate = std::make_shared<Gate>();
	qod::CredentialRefresher refresher(*db.instance, qod::FindChainSecrets(*db.instance),
	                                   GatedResolver(gate, clocks.wall + 5 * kSecondMs), clocks.Clocks());
	Expect(refresher.RefreshDue() == 0, "a delayed resolution is started without blocking");
	Expect(gate->WaitFor([&] { return gate->calls == 1; }), "the delayed resolver starts");
	clocks.Advance(6 * kSecondMs);
	gate->Open();
	Expect(RefreshAndWait(refresher) == 0, "a late answer that has already expired is not installed");
	Expect(KeyOf(*db.instance, "qod_late", "key_id") == "K1", "an expired late answer keeps the current keys");
	Expect(refresher.Pending() == 0 && refresher.MsUntilNextDue() == qod::kRefreshRetryMs,
	       "a completed expired answer schedules one retry after a minute");
}

//! Observe installs from the real controller through the test storage, without reading the controller's
//! thread-owned state. An event is emitted during StoreSecret; joining the controller below also waits for
//! that install's transaction to commit before the final reads.
struct StoreEvents {
	std::mutex lock;
	std::condition_variable changed;
	std::map<std::string, std::pair<std::string, int64_t>> installed;

	void Record(const duckdb::KeyValueSecret &secret) {
		{
			std::lock_guard<std::mutex> guard(lock);
			installed[secret.GetName().GetIdentifierName()] = {Key(secret, "key_id"),
			                                                    qod::SystemRefreshClocks().wall_ms()};
		}
		changed.notify_all();
	}

	bool WaitFor(const std::string &name, const std::string &key) {
		std::unique_lock<std::mutex> guard(lock);
		return changed.wait_for(guard, std::chrono::seconds(5), [&] {
			auto found = installed.find(name);
			return found != installed.end() && found->second.first == key;
		});
	}
};

void TestIndependentRefreshes() {
	duckdb::DuckDB db(nullptr);
	auto &storage = LoadTestStorage(*db.instance, "qod_observed", 15, false);
	auto clocks = qod::SystemRefreshClocks();
	auto now = clocks.wall_ms();
	auto healthy_expiry = now + 45 * kSecondMs;
	RegisterIn(*db.instance, "qod_observed", duckdb::SecretPersistType::TEMPORARY, "a_slow", "S1",
	           now + 10 * kMinuteMs);
	RegisterIn(*db.instance, "qod_observed", duckdb::SecretPersistType::TEMPORARY, "b_healthy", "H1",
	           healthy_expiry);
	auto events = std::make_shared<StoreEvents>();
	storage.on_store = [events](const duckdb::KeyValueSecret &secret) { events->Record(secret); };
	auto gate = std::make_shared<Gate>();
	auto gated = GatedResolver(gate, now + kHourMs);
	qod::ChainResolver resolver = [gated, now](const qod::ChainSecret &secret) {
		if (secret.name.GetIdentifierName() == "a_slow") {
			return gated(secret);
		}
		return ChainSecretWith(secret.name.GetIdentifierName(), "H2", now + kHourMs);
	};
	auto secrets = qod::FindChainSecrets(*db.instance);
	std::sort(secrets.begin(), secrets.end(), [](const qod::ChainSecret &a, const qod::ChainSecret &b) {
		return a.name.GetIdentifierName() < b.name.GetIdentifierName();
	});
	auto refresher = std::make_unique<qod::CredentialRefresher>(*db.instance, std::move(secrets), resolver, clocks);
	refresher->Start();
	Expect(gate->WaitFor([&] { return gate->calls == 1; }), "the first source remains blocked behind its gate");
	Expect(events->WaitFor("b_healthy", "H2"), "the healthy source is installed while the first source is blocked");
	{
		std::lock_guard<std::mutex> guard(gate->lock);
		Expect(!gate->open && gate->calls == 1, "the slow attempt is still the only attempt for its source");
	}
	{
		std::lock_guard<std::mutex> guard(events->lock);
		auto healthy = events->installed.find("b_healthy");
		Expect(healthy != events->installed.end() && healthy->second.second < healthy_expiry,
		       "the healthy secret is refreshed before its credentials expire");
	}
	gate->Open();
	Expect(events->WaitFor("a_slow", "K2"), "a late completion wakes the controller without waiting for its deadline");
	refresher.reset();
	Expect(KeyOf(*db.instance, "b_healthy", "key_id", "qod_observed") == "H2",
	       "the healthy installation committed");
	Expect(KeyOf(*db.instance, "a_slow", "key_id", "qod_observed") == "K2", "the late installation committed");
}

void TestStopDuringResolve() {
	duckdb::DuckDB db(nullptr);
	Register(*db.instance, "qod_stop", "K1", kExpiry);
	FakeClocks clocks;
	auto gate = std::make_shared<Gate>();
	auto refresher = std::make_unique<qod::CredentialRefresher>(
	    *db.instance, qod::FindChainSecrets(*db.instance), GatedResolver(gate, kExpiry + kHourMs), clocks.Clocks());
	refresher->Start();
	Expect(gate->WaitFor([&] { return gate->calls == 1; }), "the started refresher asks the chain");

	auto stop_started = std::chrono::steady_clock::now();
	refresher.reset();
	auto stop_took = std::chrono::steady_clock::now() - stop_started;
	Expect(stop_took < std::chrono::seconds(1), "stopping does not wait for a chain that has not answered");

	gate->Open();
	Expect(gate->WaitFor([&] { return gate->answered; }), "the chain answers after the stop");
	Expect(gate->WaitFor([&] { return gate->finished; }), "the late resolver exits after publishing its answer");
	Expect(KeyOf(*db.instance, "qod_stop", "key_id") == "K1", "an answer after the stop is not installed");
}

//! Whether `extension` installs and loads here. Without the network or the repository it does not
//! install: a missing prerequisite. A load that fails after the install worked is a failure.
enum class Availability { LOADED, NOT_INSTALLABLE, NOT_LOADABLE };

Availability Load(duckdb::Connection &con, const std::string &extension) {
	if (con.Query("INSTALL " + extension)->HasError()) {
		return Availability::NOT_INSTALLABLE;
	}
	return con.Query("LOAD " + extension)->HasError() ? Availability::NOT_LOADABLE : Availability::LOADED;
}

//! credential_process output for rotation `n`, expiring at `expiration_ms`.
std::string ProcessCredentials(int n, int64_t expiration_ms) {
	auto expiration = duckdb::Timestamp::ToString(duckdb::Timestamp::FromEpochMs(expiration_ms / 1000 * 1000));
	expiration[10] = 'T';
	return "{\"Version\": 1, \"AccessKeyId\": \"AKIAQODREFRESH0000" + std::to_string(n) +
	       "\", \"SecretAccessKey\": \"qod-test-secret-" + std::to_string(n) + "\", \"SessionToken\": \"qod-test-token-" +
	       std::to_string(n) + "\", \"Expiration\": \"" + expiration + "Z\"}\n";
}

//! A new empty directory for the chain's files, or "" when none can be made.
std::string MakeTempDirectory() {
#ifdef _WIN32
	std::error_code error;
	auto base = std::filesystem::temp_directory_path(error);
	if (error) {
		return "";
	}
	auto seed = std::chrono::steady_clock::now().time_since_epoch().count();
	for (int attempt = 0; attempt < 100; attempt++) {
		auto candidate = base / ("qod-credential-refresh-" + std::to_string(seed + attempt));
		if (std::filesystem::create_directory(candidate, error)) {
			return candidate.string();
		}
	}
	return "";
#else
	char dir_template[] = "/tmp/qod-credential-refresh-XXXXXX";
	auto dir_name = mkdtemp(dir_template);
	return dir_name ? std::string(dir_name) : std::string();
#endif
}

void SetEnv(const char *name, const std::string &value) {
#ifdef _WIN32
	_putenv_s(name, value.c_str());
#else
	setenv(name, value.c_str(), 1);
#endif
}

void UnsetEnv(const char *name) {
#ifdef _WIN32
	_putenv_s(name, "");
#else
	unsetenv(name);
#endif
}

//! Writes a credential_process to `dir` that prints `<dir>/<n>.json`, `n` being the content of `<dir>/rotation`,
//! and fails when that file does not exist. Returns the process's command line.
std::string WriteCredentialProcess(const std::string &dir) {
#ifdef _WIN32
	auto native = std::filesystem::path(dir).make_preferred().string();
	Write(dir + "/credentials.cmd",
	      "@echo off\nset /p rotation=<\"" + native + "\\rotation\"\ntype \"" + native + "\\%rotation%.json\"\n");
	return "\"" + native + "\\credentials.cmd\"";
#else
	Write(dir + "/credentials.sh", "#!/bin/sh\nexec cat \"" + dir + "/$(cat \"" + dir + "/rotation\").json\"\n");
	return "sh " + dir + "/credentials.sh";
#endif
}

//! The refresh through the real credential_chain provider, under the node's lock-down.
int TestChainUnderLockDown() {
	auto dir = MakeTempDirectory();
	if (dir.empty()) {
		Expect(false, "a temporary directory for the credential_process");
		return 1;
	}
	const int64_t now = duckdb::Timestamp::GetEpochMs(duckdb::Timestamp::GetCurrentTimestamp());
	Write(dir + "/1.json", ProcessCredentials(1, now + kHourMs));
	Write(dir + "/2.json", ProcessCredentials(2, now + 2 * kHourMs));
	Write(dir + "/rotation", "1");
	Write(dir + "/config", "[default]\ncredential_process = " + WriteCredentialProcess(dir) + "\n");
	SetEnv("AWS_CONFIG_FILE", dir + "/config");
	SetEnv("AWS_SHARED_CREDENTIALS_FILE", dir + "/no-credentials");
	SetEnv("AWS_EC2_METADATA_DISABLED", "true");
	for (auto name : {"AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_SESSION_TOKEN", "AWS_PROFILE",
	                  "AWS_DEFAULT_PROFILE", "AWS_CONTAINER_CREDENTIALS_RELATIVE_URI",
	                  "AWS_CONTAINER_CREDENTIALS_FULL_URI", "AWS_WEB_IDENTITY_TOKEN_FILE", "AWS_ROLE_ARN"}) {
		UnsetEnv(name);
	}

	duckdb::DuckDB db(nullptr);
	duckdb::Connection con(db);
	// No persistent secret storage: once external access is off, a lookup that reached the user's own
	// ~/.duckdb/stored_secrets would fail reading it (qod-node sets and loads a directory of its own first).
	Run(con, "SET allow_persistent_secrets = false");
	for (auto extension : {"httpfs", "aws"}) {
		switch (Load(con, extension)) {
		case Availability::NOT_INSTALLABLE:
			std::cout << "SKIP: " << extension << " cannot be installed on this host" << std::endl;
			return 77;
		case Availability::NOT_LOADABLE:
			Expect(false, std::string(extension) + " installs but does not load");
			return 1;
		case Availability::LOADED:
			break;
		}
	}
	auto directory_chunk = con.Query("SELECT current_setting('extension_directory')")->FetchRaw();
	auto directory_setting = directory_chunk ? directory_chunk->GetValue(0, 0) : duckdb::Value();
	auto extension_directory = directory_setting.IsNull() ? std::string() : directory_setting.ToString();

	Run(con, "CREATE SECRET qod_ice_t (TYPE s3, PROVIDER credential_chain, REFRESH 'auto', REGION 'eu-central-1', "
	         "SCOPE 's3://qod-refresh-test/')");
	Run(con, "CREATE SECRET qod_chain_once (TYPE s3, PROVIDER credential_chain, SCOPE 's3://qod-once/')");
	Run(con, "CREATE SECRET qod_static (TYPE s3, KEY_ID 'AKIAQODSTATIC', SECRET 'static', SCOPE 's3://qod-static/')");
	Expect(KeyOf(*db.instance, "qod_ice_t", "key_id") == "AKIAQODREFRESH00001",
	       "the init SQL's secret holds the first rotation's keys");
	Expect(KeyOf(*db.instance, "qod_ice_t", "expiration_epoch_ms") != "<missing>",
	       "the aws extension records the credential_process expiry");

	Expect(qod::ExternalAccessEnabled(*db.instance), "external access is on before the lock-down");
	Run(con, "SET enable_external_access = false");
	Expect(!qod::ExternalAccessEnabled(*db.instance), "external access is off after the lock-down");
	Write(dir + "/rotation", "2");

	auto secrets = qod::FindChainSecrets(*db.instance);
	Expect(secrets.size() == 1 && secrets[0].name.GetIdentifierName() == "qod_ice_t",
	       "only the credential_chain secret with REFRESH 'auto' is found");
	if (secrets.size() != 1) {
		return 1;
	}

	// DuckDB's own refresh, as httpfs and iceberg run it: refused under the lock-down.
	{
		duckdb::CreateSecretInput replay;
		replay.type = secrets[0].type;
		replay.provider = duckdb::Identifier("credential_chain");
		replay.name = secrets[0].name;
		replay.scope = secrets[0].scope;
		replay.options = secrets[0].options;
		replay.storage_type = duckdb::Identifier(secrets[0].storage);
		replay.on_conflict = duckdb::OnCreateConflict::REPLACE_ON_CONFLICT;
		replay.persist_type = duckdb::SecretPersistType::TEMPORARY;
		std::string refused;
		try {
			con.context->RunFunctionInTransaction(
			    [&] { duckdb::SecretManager::Get(*con.context).CreateSecret(*con.context, replay); });
		} catch (std::exception &error) {
			refused = duckdb::ErrorData(error).RawMessage();
		}
		Expect(refused.find("external access") != std::string::npos,
		       "DuckDB's replay of refresh_info is refused once external access is off");
		Expect(KeyOf(*db.instance, "qod_ice_t", "key_id") == "AKIAQODREFRESH00001",
		       "the refused replay leaves the first rotation's keys");
	}

	qod::ExtensionPolicy policy;
	std::string check_error;
	try {
		qod::CheckPrivateDatabase(policy, extension_directory, secrets);
	} catch (std::exception &error) {
		check_error = error.what();
	}
	Expect(check_error.empty(), "the private database loads its extensions: " + check_error);
	check_error.clear();
	try {
		qod::CheckPrivateDatabase(policy, dir + "/no-extensions", secrets);
	} catch (std::exception &error) {
		check_error = error.what();
	}
	Expect(check_error.find("loading") != std::string::npos,
	       "the check fails for an extension directory without the extensions");

	int64_t clock = now + kHourMs - 10 * kMinuteMs;
	qod::CredentialRefresher refresher(*db.instance, secrets, qod::PrivateDatabaseResolver(policy, extension_directory),
	                                   {[&] { return clock; }, [&] { return clock; }});
	Expect(RefreshAndWait(refresher, std::chrono::seconds(30)) == 1,
	       "the refresher replaces the secret 10 min before it expires");
	auto refreshed = Read(*db.instance, "qod_ice_t");
	Expect(refreshed != nullptr, "the refreshed secret exists");
	if (refreshed) {
		Expect(Key(*refreshed, "key_id") == "AKIAQODREFRESH00002", "the refreshed secret holds the rotated key id");
		Expect(Key(*refreshed, "secret") == "qod-test-secret-2", "the refreshed secret holds the rotated secret");
		Expect(Key(*refreshed, "session_token") == "qod-test-token-2",
		       "the refreshed secret holds the rotated session token");
		Expect(Key(*refreshed, "region") == "eu-central-1", "the refreshed secret keeps its region");
		Expect(Key(*refreshed, "refresh_info") == "<missing>", "the refreshed secret has no refresh_info");
		Expect(refreshed->GetScope() == duckdb::vector<std::string> {"s3://qod-refresh-test/"},
		       "the refreshed secret keeps its scope");
		Expect(refreshed->redact_keys.count("secret") == 1 && refreshed->redact_keys.count("session_token") == 1,
		       "the refreshed secret redacts its secret and session token");
	}
	Expect(LookedUpSecret(*db.instance, "s3://qod-refresh-test/sales/data.parquet") ==
	           "qod_ice_t AKIAQODREFRESH00002",
	       "a lookup in the secret's scope finds the rotated keys");
	Expect(KeyOf(*db.instance, "qod_chain_once", "key_id") == "AKIAQODREFRESH00001",
	       "a credential_chain secret without REFRESH 'auto' is left alone");
	Expect(KeyOf(*db.instance, "qod_static", "key_id") == "AKIAQODSTATIC", "a static secret is left alone");

	Expect(RefreshAndWait(refresher) == 0, "the rotated keys are not due again at once");

	Write(dir + "/rotation", "3");
	clock = now + 2 * kHourMs - 10 * kMinuteMs;
	Expect(RefreshAndWait(refresher, std::chrono::seconds(30)) == 0, "a failing credential_process replaces nothing");
	Expect(KeyOf(*db.instance, "qod_ice_t", "key_id") == "AKIAQODREFRESH00002",
	       "a failing credential_process keeps the current keys");

	std::error_code ignored;
	std::filesystem::remove_all(dir, ignored);
	return 0;
}

int RunRefresherChecks() {
	TestSchedule();
	TestStaticCopy();
	TestFindChainSecrets();
	TestPersistentChainSecret();
	TestRefreshSchedule();
	TestNoCredentialsForSecretWithKeys();
	TestNoCredentialsForSecretWithoutKeys();
	TestWithoutExpiry();
	TestExpiredAnswer();
	TestShortLived();
	TestClockSteps();
	TestOwnership();
	TestFailedStep();
	TestHungChain();
	TestLateExpiredAnswer();
	TestIndependentRefreshes();
	TestStopDuringResolve();
	if (failures == 0) {
		std::cout << "credential_refresh_test refresher: all passed" << std::endl;
	}
	return failures == 0 ? 0 : 1;
}

int RunChainChecks() {
	auto result = TestChainUnderLockDown();
	if (failures != 0) {
		return 1;
	}
	if (result == 0) {
		std::cout << "credential_refresh_test chain: all passed" << std::endl;
	}
	return result;
}

} // namespace

int main(int argc, char **argv) {
	std::string part = argc == 2 ? argv[1] : "";
	if (part == "refresher") {
		return RunRefresherChecks();
	}
	if (part == "chain") {
		return RunChainChecks();
	}
	std::cerr << "usage: credential_refresh_test refresher|chain" << std::endl;
	return 2;
}
