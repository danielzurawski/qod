// The refresh of an EC2 instance profile's credentials, through the release aws and httpfs extensions,
// under the node's lock-down. A loopback stand-in for the instance metadata service (IMDSv2) hands out
// role credentials with an Expiration, as EC2 does; the AWS SDK drops it, so the aws extension stores
// its "never expires" in the secret, and the refresher must still renew the keys on its no-expiry
// cadence. Exits 77 only when the release extensions cannot be installed on this host.

#include "credential_refresh.hpp"
#include "init_runner.hpp"
#include "sql_script.hpp"
#include "test_http_server.hpp"

#include "duckdb/catalog/catalog_transaction.hpp"
#include "duckdb/common/types/timestamp.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/secret/secret_manager.hpp"

#include <atomic>
#include <chrono>
#include <cstdlib>
#include <filesystem>
#include <iostream>
#include <stdexcept>
#include <string>

namespace {

int failures = 0;
constexpr int64_t kHourMs = 60 * 60 * 1000;
constexpr const char *kRole = "qod-node-role";
constexpr const char *kCredentialsPath = "/latest/meta-data/iam/security-credentials/";

void Expect(bool condition, const std::string &message) {
	if (!condition) {
		std::cerr << "FAIL: " << message << std::endl;
		failures++;
	}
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

//! Every other source of the default chain off, so only the instance metadata service answers.
void IsolateEnvironment(const std::string &metadata_url) {
	for (auto name : {"AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_SESSION_TOKEN", "AWS_PROFILE",
	                  "AWS_DEFAULT_PROFILE", "AWS_CONTAINER_CREDENTIALS_RELATIVE_URI",
	                  "AWS_CONTAINER_CREDENTIALS_FULL_URI", "AWS_CONTAINER_AUTHORIZATION_TOKEN",
	                  "AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE", "AWS_WEB_IDENTITY_TOKEN_FILE", "AWS_ROLE_ARN",
	                  "AWS_EC2_METADATA_DISABLED", "AWS_REGION", "AWS_DEFAULT_REGION", "HTTP_PROXY", "HTTPS_PROXY",
	                  "ALL_PROXY", "http_proxy", "https_proxy", "all_proxy", "NO_PROXY", "no_proxy"}) {
		UnsetEnv(name);
	}
	auto none = (std::filesystem::temp_directory_path() / "qod-credential-refresh-imds-none").string();
	SetEnv("AWS_CONFIG_FILE", none + "-config");
	SetEnv("AWS_SHARED_CREDENTIALS_FILE", none + "-credentials");
	SetEnv("AWS_EC2_METADATA_SERVICE_ENDPOINT", metadata_url);
}

void Run(duckdb::Connection &con, const std::string &sql) {
	qod::RunStrict(con, sql, "IMDS test SQL");
}

std::string Setting(duckdb::Connection &con, const std::string &name) {
	auto result = con.Query("SELECT current_setting(" + qod::QuoteLiteral(name) + ")");
	if (result->HasError()) {
		throw std::runtime_error("cannot read test setting " + name);
	}
	return result->FetchRaw()->GetValue(0, 0).ToString();
}

std::string KeyOf(duckdb::DatabaseInstance &db, const std::string &key) {
	duckdb::Connection con(db);
	std::string value = "<no secret>";
	con.context->RunFunctionInTransaction([&] {
		auto entry = duckdb::SecretManager::Get(*con.context)
		                 .GetSecretByName(duckdb::CatalogTransaction::GetSystemCatalogTransaction(*con.context),
		                                  "qod_data_s3", duckdb::SecretManager::TEMPORARY_STORAGE_NAME);
		if (entry) {
			value = entry->secret->Cast<duckdb::KeyValueSecret>().TryGetValue(duckdb::Identifier(key)).ToString();
		}
	});
	return value;
}

//! The metadata service's answer for the role: rotation `n`'s keys, expiring at `expiry`.
std::string RoleCredentials(int n, int64_t expiry) {
	auto expiration = duckdb::Timestamp::ToString(duckdb::Timestamp::FromEpochMs(expiry / 1000 * 1000));
	expiration[10] = 'T';
	return "{\"Code\":\"Success\",\"Type\":\"AWS-HMAC\",\"AccessKeyId\":\"ASIAQODIMDS0000" + std::to_string(n) +
	       "\",\"SecretAccessKey\":\"imds-test-secret-" + std::to_string(n) + "\",\"Token\":\"imds-test-token-" +
	       std::to_string(n) + "\",\"Expiration\":\"" + expiration + "Z\"}";
}

size_t RefreshAndWait(qod::CredentialRefresher &refresher) {
	auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(30);
	auto replaced = refresher.RefreshDue();
	while (refresher.Pending()) {
		auto remaining =
		    std::chrono::duration_cast<std::chrono::milliseconds>(deadline - std::chrono::steady_clock::now());
		if (remaining.count() <= 0 || !refresher.WaitForReady(remaining)) {
			throw std::runtime_error("credential refresh did not complete before the test deadline");
		}
		replaced += refresher.RefreshDue();
	}
	return replaced;
}

void TestInstanceProfile() {
	auto now = duckdb::Timestamp::GetEpochMs(duckdb::Timestamp::GetCurrentTimestamp());
	std::atomic<int> rotation {1};
	std::atomic<int> credential_requests {0};
	qod_test::TestHttpServer metadata([&](const qod_test::HttpRequest &request) {
		auto path = request.path;
		if (request.method == "PUT" && path == "/latest/api/token") {
			return qod_test::HttpAnswer {200, "qod-imds-session-token"};
		}
		if (request.method == "GET" && (path + "/" == kCredentialsPath || path == kCredentialsPath)) {
			return qod_test::HttpAnswer {200, kRole};
		}
		if (request.method == "GET" && path == std::string(kCredentialsPath) + kRole) {
			credential_requests++;
			auto current = rotation.load();
			return qod_test::HttpAnswer {200, RoleCredentials(current, now + 6 * kHourMs)};
		}
		if (request.method == "GET" && path == "/latest/meta-data/placement/availability-zone") {
			return qod_test::HttpAnswer {200, "eu-central-1a"};
		}
		if (request.method == "GET" && path == "/latest/meta-data/placement/region") {
			return qod_test::HttpAnswer {200, "eu-central-1"};
		}
		return qod_test::HttpAnswer {404, "not found"};
	});
	// Before any extension loads: a Windows extension DLL keeps the environment its CRT started with.
	IsolateEnvironment(metadata.Url());

	duckdb::DuckDB db(nullptr);
	duckdb::Connection con(db);
	// No persistent secret storage: nothing in this user's own secret directory is read.
	Run(con, "SET allow_persistent_secrets = false");
	Run(con, "LOAD httpfs");
	Run(con, "LOAD aws");
	// qod_data_s3 as the spawn script creates it on a node with no QOD_S3_* keys.
	Run(con, "CREATE SECRET qod_data_s3 (TYPE s3, PROVIDER credential_chain, VALIDATION 'none', REFRESH 'auto', "
	         "SCOPE ['s3://qod-imds-test/data/'])");
	Expect(KeyOf(*db.instance, "key_id") == "ASIAQODIMDS00001", "the init SQL's secret holds the role's first keys");
	// The SDK drops the metadata service's Expiration. Should a DuckDB release store it, the refresher
	// follows it like any expiry and this check can go.
	auto stored_expiry = std::stoll(KeyOf(*db.instance, "expiration_epoch_ms"));
	Expect(stored_expiry >= qod::kNoExpiryFromMs,
	       "the aws extension stores the SDK's never-expires for the role's credentials: " +
	           std::to_string(stored_expiry));
	auto first_requests = credential_requests.load();
	Expect(first_requests >= 1, "the init SQL's secret came from the metadata service");

	auto extension_directory = Setting(con, "extension_directory");
	auto network = qod::CaptureCredentialNetworkSettings(*db.instance);
	Run(con, "SET enable_external_access = false");
	auto secrets = qod::FindChainSecrets(*db.instance);
	Expect(secrets.size() == 1, "one refreshable credential_chain secret");
	qod::CheckPrivateDatabase({}, extension_directory, secrets, network);

	int64_t clock = now;
	qod::CredentialRefresher refresher(*db.instance, secrets,
	                                   qod::PrivateDatabaseResolver({}, extension_directory, network),
	                                   {[&] { return clock; }, [&] { return clock; }});
	rotation = 2;
	Expect(RefreshAndWait(refresher) == 0 && credential_requests == first_requests,
	       "the role's keys are not refreshed at once");
	clock += qod::kRefreshWithoutExpiryMs;
	Expect(RefreshAndWait(refresher) == 1, "the role's rotated keys are installed on the no-expiry cadence");
	Expect(KeyOf(*db.instance, "key_id") == "ASIAQODIMDS00002", "the secret holds the role's rotated keys");
	Expect(KeyOf(*db.instance, "secret") == "imds-test-secret-2" &&
	           KeyOf(*db.instance, "session_token") == "imds-test-token-2",
	       "the secret holds the rotated secret and session token");
	Expect(!qod::ExternalAccessEnabled(*db.instance), "the refresh leaves the serving database's external access off");

	auto before_unchanged = credential_requests.load();
	clock += qod::kRefreshWithoutExpiryMs;
	Expect(RefreshAndWait(refresher) == 0 && credential_requests > before_unchanged,
	       "the metadata service is asked again, and unchanged keys install nothing");
	Expect(KeyOf(*db.instance, "key_id") == "ASIAQODIMDS00002", "unchanged keys stay");
}

} // namespace

int main() {
	try {
		// Install before isolating the environment: an operator's proxy may be needed to download the
		// extensions. Every credential request below stays on loopback.
		duckdb::DuckDB db(nullptr);
		duckdb::Connection con(db);
		for (auto extension : {"httpfs", "aws"}) {
			if (con.Query(std::string("INSTALL ") + extension)->HasError()) {
				std::cout << "SKIP: " << extension << " cannot be installed on this host" << std::endl;
				return 77;
			}
		}
		TestInstanceProfile();
	} catch (std::exception &error) {
		std::cerr << "FAIL: " << error.what() << std::endl;
		return 1;
	}
	if (failures == 0) {
		std::cout << "credential_refresh_imds_test: all passed" << std::endl;
	}
	return failures == 0 ? 0 : 1;
}
