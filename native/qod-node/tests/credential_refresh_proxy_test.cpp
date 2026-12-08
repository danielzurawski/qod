// Real credential_chain HTTP requests through a local proxy, including authentication and TYPE aws.
// The credential endpoint has no listener: initial resolution and renewal must both use the proxy.
// Run each scenario in a separate process: Windows extension DLLs can retain their CRT's environment.
// Exits 77 only when the release extensions cannot be installed on this host.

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
#include <iostream>
#include <stdexcept>

namespace {

int failures = 0;
constexpr int64_t kHourMs = 60 * 60 * 1000;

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

void IsolateEnvironment() {
	SetEnv("AWS_EC2_METADATA_DISABLED", "true");
	for (auto name : {"AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_SESSION_TOKEN", "AWS_PROFILE",
	                  "AWS_DEFAULT_PROFILE", "AWS_CONTAINER_CREDENTIALS_RELATIVE_URI",
	                  "AWS_CONTAINER_AUTHORIZATION_TOKEN", "AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE",
	                  "AWS_WEB_IDENTITY_TOKEN_FILE", "AWS_ROLE_ARN", "HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY",
	                  "http_proxy", "https_proxy", "all_proxy", "NO_PROXY", "no_proxy"}) {
		UnsetEnv(name);
	}
}

void Run(duckdb::Connection &con, const std::string &sql) {
	qod::RunStrict(con, sql, "proxy test SQL");
}

std::string Setting(duckdb::Connection &con, const std::string &name) {
	auto result = con.Query("SELECT current_setting(" + qod::QuoteLiteral(name) + ")");
	if (result->HasError()) {
		throw std::runtime_error("cannot read test setting " + name);
	}
	return result->FetchRaw()->GetValue(0, 0).ToString();
}

std::string Key(duckdb::DatabaseInstance &db) {
	duckdb::Connection con(db);
	std::string value;
	con.context->RunFunctionInTransaction([&] {
		auto entry = duckdb::SecretManager::Get(*con.context)
		                 .GetSecretByName(duckdb::CatalogTransaction::GetSystemCatalogTransaction(*con.context),
		                                  "qod_proxy", duckdb::SecretManager::TEMPORARY_STORAGE_NAME);
		if (entry) {
			value = entry->secret->Cast<duckdb::KeyValueSecret>().TryGetValue("key_id").ToString();
		}
	});
	return value;
}

std::string Credentials(int rotation, int64_t expiry) {
	auto expiration = duckdb::Timestamp::ToString(duckdb::Timestamp::FromEpochMs(expiry / 1000 * 1000));
	expiration[10] = 'T';
	return "{\"AccessKeyId\":\"AKIAQODPROXY0000" + std::to_string(rotation) +
	       "\",\"SecretAccessKey\":\"proxy-test-secret\",\"Token\":\"proxy-test-token\",\"Expiration\":\"" +
	       expiration + "Z\"}";
}

void Refresh(duckdb::DuckDB &db, const std::string &extension_directory,
             const qod::CredentialNetworkSettings &network, int64_t now) {
	auto secrets = qod::FindChainSecrets(*db.instance);
	Expect(secrets.size() == 1, "one refreshable credential_chain secret");
	qod::CheckPrivateDatabase({}, extension_directory, secrets, network);
	int64_t clock = now + kHourMs - 10 * 60 * 1000;
	qod::CredentialRefresher refresher(*db.instance, secrets,
	                                   qod::PrivateDatabaseResolver({}, extension_directory, network),
	                                   {[&] { return clock; }, [&] { return clock; }});
	// Wait on the resolver's completion signal; the deadline bounds a failed regression.
	auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(30);
	refresher.RefreshDue();
	while (refresher.Pending()) {
		auto remaining = std::chrono::duration_cast<std::chrono::milliseconds>(
		    deadline - std::chrono::steady_clock::now());
		if (remaining.count() <= 0 || !refresher.WaitForReady(remaining)) {
			throw std::runtime_error("credential refresh did not complete before the test deadline");
		}
		refresher.RefreshDue();
	}
	Expect(Key(*db.instance) == "AKIAQODPROXY00002", "the refreshed credentials are installed under the lock-down");
	Expect(!qod::ExternalAccessEnabled(*db.instance), "refresh leaves the serving database's external access off");
}

void TestProxy(const std::string &type) {
	IsolateEnvironment();
	auto now = duckdb::Timestamp::GetEpochMs(duckdb::Timestamp::GetCurrentTimestamp());
	std::atomic<int> rotation {1};
	const std::string auth = "Basic cHJveHktdXNlcjpwcm94eS1wYXNzJ3dvcmQ="; // proxy-user:proxy-pass'word
	qod_test::TestHttpServer proxy([&](const qod_test::HttpRequest &request) {
		auto authorization = request.headers.find("proxy-authorization");
		if (authorization == request.headers.end() || authorization->second != auth) {
			return qod_test::HttpAnswer {407, "proxy credentials required"};
		}
		auto current = rotation.load();
		return qod_test::HttpAnswer {200, Credentials(current, now + current * kHourMs)};
	});
	auto endpoint = "http://127.0.0.1:" + std::to_string(qod_test::UnusedPort()) + "/credentials";
	SetEnv("AWS_CONTAINER_CREDENTIALS_FULL_URI", endpoint);

	duckdb::DuckDB db(nullptr);
	duckdb::Connection con(db);
	Run(con, "LOAD httpfs; LOAD aws");
	// The usual native-SDK/default proxy snapshot must also be accepted by preflight.
	qod::ChainSecret recipe;
	recipe.type = duckdb::Identifier("aws");
	qod::CheckPrivateDatabase({}, Setting(con, "extension_directory"), {recipe},
	                          qod::CaptureCredentialNetworkSettings(*db.instance));
	Run(con, "SET aws_network_calls_via_duckdb = true");
	Run(con, "SET GLOBAL http_proxy = " + qod::QuoteLiteral(proxy.Url().substr(7)));
	Run(con, "SET GLOBAL http_proxy_username = 'proxy-user'");
	Run(con, "SET GLOBAL http_proxy_password = 'proxy-pass''word'");
	Run(con, "SET GLOBAL http_timeout = 2; SET GLOBAL http_retries = 0");
	Run(con, "CREATE SECRET qod_proxy (TYPE " + type + ", PROVIDER credential_chain, CHAIN 'container', "
	         "REGION 'us-east-1', REFRESH 'auto', SCOPE 's3://qod-proxy-test/')");
	Expect(Key(*db.instance) == "AKIAQODPROXY00001", "initial credentials arrived through the authenticated proxy");
	Expect(proxy.Last().path == endpoint, "the proxy receives the credential endpoint's absolute URL");
	auto initial_requests = proxy.Requests();
	auto extension_directory = Setting(con, "extension_directory");
	auto network = qod::CaptureCredentialNetworkSettings(*db.instance);
	auto recipes = qod::FindChainSecrets(*db.instance);

	// The resolver owns the startup snapshot, including the proxy's quoted password. A later
	// change on the serving database must not mutate it or require access to that database.
	Run(con, "SET GLOBAL http_proxy = '127.0.0.1:" + std::to_string(qod_test::UnusedPort()) + "'");
	Run(con, "SET GLOBAL http_proxy_password = 'changed-after-start'");
	Run(con, "SET enable_external_access = false");
	rotation = 2;
	Refresh(db, extension_directory, network, now);
	Expect(proxy.Requests() > initial_requests, "renewal makes a second authenticated request through the proxy");

	// Applying settings must execute setter callbacks, and a callback failure must not quote its
	// value in the startup error. The transport selector's setter rejects an unknown implementation.
	auto invalid = network;
	invalid.emplace_back("httpfs_client_implementation", duckdb::Value("invalid-sensitive-value"));
	std::string error;
	try {
		qod::CheckPrivateDatabase({}, extension_directory, recipes, invalid);
	} catch (std::exception &failure) {
		error = failure.what();
	}
	Expect(error.find("httpfs_client_implementation") != std::string::npos,
	       "preflight runs the transport setter's validation");
	Expect(error.find("invalid-sensitive-value") == std::string::npos,
	       "a setting's value is absent from the preflight failure");
}

void TestClearedProxy() {
	IsolateEnvironment();
	auto now = duckdb::Timestamp::GetEpochMs(duckdb::Timestamp::GetCurrentTimestamp());
	std::atomic<int> rotation {1};
	qod_test::TestHttpServer endpoint([&](const qod_test::HttpRequest &) {
		auto current = rotation.load();
		return qod_test::HttpAnswer {200, Credentials(current, now + current * kHourMs)};
	});
	SetEnv("AWS_CONTAINER_CREDENTIALS_FULL_URI", endpoint.Url() + "/credentials");
	SetEnv("HTTP_PROXY", "http://127.0.0.1:" + std::to_string(qod_test::UnusedPort()));
	duckdb::DuckDB db(nullptr);
	duckdb::Connection con(db);
	Run(con, "LOAD httpfs; LOAD aws");
	Run(con, "SET aws_network_calls_via_duckdb = true");
	// curl still consults environment proxies when DuckDB's proxy is empty, including uppercase
	// HTTP_PROXY on Windows. Use httplib to test overriding the database's environment default;
	// renewal must also restore this selected transport in the private database.
	Run(con, "SET GLOBAL httpfs_client_implementation = 'httplib'");
	Run(con, "SET GLOBAL http_proxy = ''; SET GLOBAL http_timeout = 2; SET GLOBAL http_retries = 0");
	Run(con, "CREATE SECRET qod_proxy (TYPE s3, PROVIDER credential_chain, CHAIN 'container', REGION 'us-east-1', "
	         "REFRESH 'auto', SCOPE 's3://qod-proxy-test/')");
	auto extension_directory = Setting(con, "extension_directory");
	auto network = qod::CaptureCredentialNetworkSettings(*db.instance);
	Run(con, "SET enable_external_access = false");
	rotation = 2;
	Refresh(db, extension_directory, network, now);
	Expect(endpoint.Requests() >= 2, "an explicitly cleared proxy stays clear in the private database");
	UnsetEnv("HTTP_PROXY");
}

} // namespace

int main(int argc, char **argv) {
	if (argc != 2 || (std::string(argv[1]) != "s3" && std::string(argv[1]) != "aws" &&
	                  std::string(argv[1]) != "cleared")) {
		std::cerr << "Usage: credential_refresh_proxy_test <s3|aws|cleared>" << std::endl;
		return 1;
	}
	const std::string scenario = argv[1];
	try {
		// Install before isolating the test environment: an operator's proxy may be needed to
		// download the extensions. LOAD only after the scenario's environment has been set,
		// so a Windows extension DLL sees that environment when its own CRT initializes.
		// Every actual credential request below stays on loopback.
		duckdb::DuckDB db(nullptr);
		duckdb::Connection con(db);
		for (auto extension : {"httpfs", "aws"}) {
			if (con.Query(std::string("INSTALL ") + extension)->HasError()) {
				std::cout << "SKIP: " << extension << " cannot be installed on this host" << std::endl;
				return 77;
			}
		}
		if (scenario == "cleared") {
			TestClearedProxy();
		} else {
			TestProxy(scenario);
		}
	} catch (std::exception &error) {
		std::cerr << "FAIL: " << error.what() << std::endl;
		return 1;
	}
	if (failures == 0) {
		std::cout << "credential_refresh_proxy_test: all passed" << std::endl;
	}
	return failures == 0 ? 0 : 1;
}
