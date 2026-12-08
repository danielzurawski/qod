#pragma once

#include "duckdb.hpp"
#include "duckdb/main/secret/secret.hpp"
#include "options.hpp"

#include <chrono>
#include <cstdint>
#include <functional>
#include <memory>
#include <optional>
#include <string>
#include <thread>
#include <utility>
#include <vector>

namespace qod {

//! A secret the init SQL created with PROVIDER credential_chain and REFRESH 'auto': what it takes to
//! create it again. DuckDB refreshes such a secret by replaying its options through the provider, which
//! refuses to run once the node turned external access off (the lock-down at the end of the init SQL),
//! so its credentials would expire. qod-node keeps them fresh instead (CredentialRefresher).
struct ChainSecret {
	duckdb::Identifier name;
	duckdb::Identifier type;
	duckdb::vector<std::string> scope;
	//! The secret's refresh_info: the options of its CREATE SECRET, recorded once after the init SQL.
	duckdb::case_insensitive_map_t<duckdb::Value> options;
	//! The storage it lives in (temporary secrets only: "memory").
	std::string storage;
};

//! Every credential_chain secret of `db` that carries refresh_info, in temporary storage. Throws when such a
//! secret is persistent: the refresher installs temporary secrets only, so its credentials would expire.
std::vector<ChainSecret> FindChainSecrets(duckdb::DatabaseInstance &db);

//! Whether `db` may reach files and the network itself (enable_external_access). Only then do httpfs
//! and iceberg renew a REFRESH 'auto' secret through its provider.
bool ExternalAccessEnabled(duckdb::DatabaseInstance &db);

//! A refreshed secret as qod-node installs it: `fresh` without refresh_info, so neither httpfs nor
//! iceberg replays it through the provider; every other key, the scope and the redaction are kept.
duckdb::unique_ptr<const duckdb::BaseSecret> StaticCopy(const duckdb::KeyValueSecret &fresh);

//! Credentials are refreshed this long before they expire.
constexpr int64_t kRefreshBeforeExpiryMs = 15 * 60 * 1000;
//! An expiry at or after this instant (2100-01-01 UTC, in ms) is read as none. The AWS SDK gives
//! credentials that report no expiry the expiry `time_point::max`, and the aws extension stores it as
//! it is: an EC2 instance profile's (the instance metadata service sends an expiry the SDK drops) and
//! static keys. In ms that is 9223372036854 (year 2262) where the system clock counts nanoseconds, and
//! later where it counts coarser units. AWS credentials live hours, so no real expiry comes near it.
constexpr int64_t kNoExpiryFromMs = 4102444800000;
//! A secret whose credentials name no expiry is refreshed this often: an instance profile's new
//! credentials are published at least five minutes before the old ones expire, so a refresh within
//! every five minutes picks them up in time. An unchanged answer installs nothing.
constexpr int64_t kRefreshWithoutExpiryMs = 4 * 60 * 1000;
//! A secret without credentials whose chain still hands out none is asked again this often.
constexpr int64_t kRefreshWithoutCredentialsMs = 15 * 60 * 1000;
//! After a failed refresh, after a chain handed out no credentials for a secret that has some (with
//! VALIDATION 'none', a credential source that is down hands out none instead of failing), or when the
//! source still hands out credentials due for a refresh, the next try comes at most this much later.
constexpr int64_t kRefreshRetryMs = 60 * 1000;
//! The shortest wait between two tries for one secret.
constexpr int64_t kRefreshMinimumWaitMs = 1000;
//! How long a credential chain may run before it is reported slow. Its one outstanding resolution
//! keeps running, without delaying other secrets, and its answer is used when it arrives.
constexpr int64_t kResolveWaitMs = 60 * 1000;

//! When a secret is due again: `wait_ms` from now on the steady clock, or at `wall_ms` on the wall
//! clock when its credentials name an expiry, whichever comes first. A step of the wall clock then
//! delays neither a retry nor a refresh before an expiry.
struct RefreshDeadline {
	int64_t wait_ms;
	std::optional<int64_t> wall_ms;
};

//! The deadline after a refresh that left credentials expiring at `expiration_ms` (none: they name
//! no expiry), at wall time `now_ms`: kRefreshBeforeExpiryMs before the expiry, and for credentials
//! that expire sooner, after half their remaining life, between kRefreshMinimumWaitMs and
//! kRefreshRetryMs.
RefreshDeadline DeadlineAfterRefresh(std::optional<int64_t> expiration_ms, int64_t now_ms);

//! The wall clock, which credential expiries are given in, and a steady clock for the waits between
//! tries, both in ms.
struct RefreshClocks {
	std::function<int64_t()> wall_ms;
	std::function<int64_t()> steady_ms;
};

//! The system's wall clock and steady clock.
RefreshClocks SystemRefreshClocks();

//! Creates `secret` again and returns it: what the provider hands out now.
using ChainResolver = std::function<duckdb::unique_ptr<duckdb::KeyValueSecret>(const ChainSecret &secret)>;

//! An owned snapshot of the database-wide settings used by the AWS credential HTTP transport.
//! Values may contain proxy credentials and must never be logged.
using CredentialNetworkSettings = std::vector<std::pair<std::string, duckdb::Value>>;

//! Captures the node's credential-network settings after init SQL. The AWS HTTP bridge reads its
//! settings from DatabaseInstance, not from a query's session. The snapshot is fixed for the node's
//! lifetime: changes to startup network configuration require a restart. Credential values themselves
//! are still resolved on each refresh.
CredentialNetworkSettings CaptureCredentialNetworkSettings(duckdb::DatabaseInstance &db);

//! Creates a secret again in a private in-memory database that keeps external access, so the
//! credential_chain provider (the AWS SDK's chain: environment, profile, credential_process, SSO,
//! container and instance credentials, STS) runs as it did for the init SQL. The database loads its
//! extensions from `extension_directory` under the node's extension policy, never installs one,
//! serves nothing and is closed again after each refresh. The owned network snapshot is applied
//! globally before the credential chain runs, including the HTTP transport and proxy settings.
ChainResolver PrivateDatabaseResolver(const ExtensionPolicy &policy, std::string extension_directory,
                                      CredentialNetworkSettings network_settings = {});

//! Opens the private database of PrivateDatabaseResolver once for each of `secrets` and loads the
//! extensions it needs and applies its network settings. Throws when either fails: every refresh
//! of that secret would fail the same way.
void CheckPrivateDatabase(const ExtensionPolicy &policy, const std::string &extension_directory,
                          const std::vector<ChainSecret> &secrets,
                          const CredentialNetworkSettings &network_settings = {});

//! Keeps the credentials of `secrets` in `db` fresh: refreshes each one kRefreshBeforeExpiryMs before
//! it expires and installs the result as a static secret of the same name, type, scope and storage.
//! A failed refresh keeps the current secret and is logged and retried. A secret that was dropped, or
//! replaced by anything but the refresher, is left as it is and no longer refreshed.
class CredentialRefresher {
public:
	CredentialRefresher(duckdb::DatabaseInstance &db, std::vector<ChainSecret> secrets, ChainResolver resolve,
	                    RefreshClocks clocks,
	                    std::chrono::milliseconds resolve_wait = std::chrono::milliseconds(kResolveWaitMs));
	~CredentialRefresher();
	CredentialRefresher(const CredentialRefresher &) = delete;
	CredentialRefresher &operator=(const CredentialRefresher &) = delete;

	//! Collects completed resolutions and starts every secret that is due, without waiting for a provider.
	//! Returns how many secrets it replaced. The manual driver methods must not run concurrently with Start.
	size_t RefreshDue();

	//! How long until the next refresh or slow-resolution report, from 0 to kRefreshRetryMs.
	int64_t MsUntilNextDue();

	//! Waits for a completed resolution or shutdown, at most `timeout`. True when an answer is ready.
	//! For the controller thread, or a manual driver that has not called Start.
	bool WaitForReady(std::chrono::milliseconds timeout);

	//! How many resolutions are outstanding, including completed answers awaiting a refresh pass.
	//! Like Tracking, this is for a manual driver, not a concurrent observer of Start.
	size_t Pending() const;

	//! How many secrets it still refreshes.
	size_t Tracking() const;

	//! Runs RefreshDue now and then whenever a secret is due, on a thread of its own, until destruction.
	//! Destruction does not wait for a credential chain that has not answered.
	void Start();

private:
	struct Resolution;
	struct Signal;

	struct Tracked {
		ChainSecret secret;
		//! The secret as the refresher last saw it as its own: as the init SQL left it, then as installed.
		duckdb::unique_ptr<duckdb::KeyValueSecret> expected;
		int64_t due_steady_ms = 0;
		std::optional<int64_t> due_wall_ms;
		//! A resolution started by an earlier try whose answer has not been used yet.
		std::shared_ptr<Resolution> pending;
		bool released = false;
	};

	bool Stopping();
	bool Due(const Tracked &entry);
	void Schedule(Tracked &entry, RefreshDeadline deadline);
	void Release(Tracked &entry, const char *what_happened);
	std::shared_ptr<Resolution> StartResolution(const ChainSecret &secret);
	bool Answered(Resolution &resolution);
	//! Caller holds signal->lock; never calls Answered, which acquires the same mutex.
	bool HasReadyResolutionLocked() const;
	bool Apply(Tracked &entry, Resolution &resolution);

	duckdb::DatabaseInstance &db;
	ChainResolver resolve;
	RefreshClocks clocks;
	std::chrono::milliseconds resolve_wait;
	std::vector<Tracked> tracked;

	std::shared_ptr<Signal> signal;
	std::thread worker;
};

} // namespace qod
