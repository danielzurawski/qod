// Tests for the remote path guard: a remote object URL whose path holds a "." or ".." segment is
// refused by every reader, before any remote file system (or secret) sees it, and every other path
// is left to the file system that handles it. Built with -DQOD_NODE_TESTS=ON, run by CTest.

#include "duckdb.hpp"
#include "remote_path_guard.hpp"

#include <cstdlib>
#include <iostream>
#include <string>
#include <vector>

namespace {

int failures = 0;

void Expect(bool ok, const std::string &what) {
	if (!ok) {
		std::cerr << "FAIL: " << what << std::endl;
		failures++;
	}
}

const char *const kRefusal = "QoD: a remote path may not hold a '.' or '..' segment";

void Predicate() {
	const std::vector<std::string> relative = {
	    "az://c/lake/../other/x.parquet",
	    "az://c/lake/a/../../../other/y.csv",
	    "AZ://c/lake/../x",
	    "azure://c/./x",
	    "abfss://c@acct.dfs.core.windows.net/lake/../x",
	    "abfs://c@acct.dfs.core.windows.net/lake/..",
	    "s3://bucket/a/../b",
	    "s3a://bucket/./b",
	    "r2://bucket/a/..",
	    "gs://bucket/a/../b",
	    "gcs://bucket/a/%2e%2e/b",
	    "https://host/a/../b",
	    "http://host/a/%2E/b",
	    "az://c/lake\\..\\other/x",
	    "az://c/..",
	};
	for (auto &p : relative) {
		Expect(qod::HasRelativeRemoteSegment(p), "refused: " + p);
	}
	const std::vector<std::string> plain = {
	    "az://c/lake/main/t/ducklake-1.parquet",
	    "az://c/lake/..x/y",
	    "az://c/lake/x../y",
	    "az://c/lake/.hidden/y",
	    "az://c..d/lake/x",
	    "s3://bucket/a//b",
	    "https://host/a/b?x=../y",
	    "https://host/a/b#../c",
	    "/data/lake/../x",
	    "../x.parquet",
	    "file:///data/../x",
	    "memory",
	    "az://c",
	};
	for (auto &p : plain) {
		Expect(!qod::HasRelativeRemoteSegment(p), "passed: " + p);
	}
}

//! The error of `sql` on `con`, or "ok".
std::string ErrorOf(duckdb::Connection &con, const std::string &sql) {
	auto result = con.Query(sql);
	return result->HasError() ? result->GetError() : "ok";
}

void Engine() {
	duckdb::DBConfig config;
	config.SetOptionByName("autoinstall_known_extensions", duckdb::Value::BOOLEAN(false));
	config.SetOptionByName("autoload_known_extensions", duckdb::Value::BOOLEAN(false));
	duckdb::DuckDB db(nullptr, &config);
	qod::RegisterRemotePathGuard(*db.instance);
	duckdb::Connection con(db);
	const std::vector<std::string> refused = {
	    "SELECT * FROM read_csv('az://c/lake/../../other/y.csv')",
	    "SELECT * FROM read_parquet('s3://bucket/a/./b.parquet')",
	    "SELECT * FROM read_parquet('az://c/lake/../**/*.parquet')",
	    "SELECT * FROM read_text('https://host/a/../b')",
	    "COPY (SELECT 1) TO 'gs://bucket/a/../b.csv'",
	};
	for (auto &sql : refused) {
		auto error = ErrorOf(con, sql);
		Expect(error.find(kRefusal) != std::string::npos, sql + " -> " + error);
	}
	// A plain remote path is not the guard's: it fails for another reason here, never with the guard's
	// refusal.
	auto plain = ErrorOf(con, "SELECT * FROM read_csv('az://c/lake/x.csv')");
	Expect(plain.find(kRefusal) == std::string::npos, "plain path untouched -> " + plain);
	// The guard keeps winning once the remote file systems register (after it, as on a node): run where
	// QOD_TEST_EXTENSION_DIR holds the release's azure and httpfs extensions.
	if (auto dir = std::getenv("QOD_TEST_EXTENSION_DIR")) {
		Expect(ErrorOf(con, std::string("SET extension_directory = '") + dir + "'") == "ok", "extension directory");
		Expect(ErrorOf(con, "LOAD azure") == "ok", "LOAD azure");
		Expect(ErrorOf(con, "LOAD httpfs") == "ok", "LOAD httpfs");
		Expect(ErrorOf(con, "CREATE SECRET s (TYPE azure, CONNECTION_STRING "
		                    "'AccountName=qodtestfake0001;AccountKey=a2V5;EndpointSuffix=invalid', "
		                    "SCOPE 'az://c/lake/')") == "ok",
		       "scoped azure secret");
		for (auto &sql : refused) {
			auto error = ErrorOf(con, sql);
			Expect(error.find(kRefusal) != std::string::npos, "with extensions: " + sql + " -> " + error);
		}
		auto loaded = ErrorOf(con, "SELECT * FROM read_csv('az://c/lake/x.csv')");
		Expect(loaded.find(kRefusal) == std::string::npos, "plain path goes to azure -> " + loaded);
	} else {
		std::cout << "remote_path_guard: QOD_TEST_EXTENSION_DIR unset, extension case skipped" << std::endl;
	}
	// Disabling the guard by name leaves the path refused, by DuckDB's own check.
	Expect(ErrorOf(con, std::string("SET disabled_filesystems = '") + qod::kRemotePathGuardName + "'") == "ok",
	       "disabling the guard");
	auto disabled = ErrorOf(con, "SELECT * FROM read_csv('az://c/lake/../x.csv')");
	Expect(disabled.find("disabled") != std::string::npos || disabled.find(kRefusal) != std::string::npos,
	       "still refused when disabled -> " + disabled);
}

} // namespace

int main() {
	Predicate();
	Engine();
	if (failures) {
		std::cerr << failures << " failure(s)" << std::endl;
		return 1;
	}
	std::cout << "remote_path_guard: ok" << std::endl;
	return 0;
}
