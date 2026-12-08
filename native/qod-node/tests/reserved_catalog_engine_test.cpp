// Engine tests for the catalog names QoD keeps for itself on a real DuckDB instance (node protocol 13): a catalog
// whose name starts with `__qod_` is named by the system principal's statements only. Every other principal,
// superusers included, is refused a statement whose text qualifies a name with one (the parse screen, as quack
// calls it) and one whose plan reads, writes, creates, drops, attaches or detaches in one (post_bind), before any
// verdict is reused or asked for; other catalogs are untouched. A connection stands in for a quack client
// connection by carrying quack's session tag. Built with -DQOD_NODE_TESTS=ON, run by CTest.

#include "authz.hpp"
#include "decide_client.hpp"
#include "duckdb.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/client_context_state.hpp"
#include "node_hooks.hpp"
#include "sql_script.hpp"
#include "test_handles.hpp"

#include <filesystem>
#include <iostream>
#include <memory>
#include <random>
#include <string>

namespace {

using qod_test::kKey;
using qod_test::kNode;
using qod_test::MintSpec;
using qod_test::MintWith;
using qod_test::Prelude;

int failures = 0;

void Expect(bool condition, const std::string &what) {
	if (!condition) {
		std::cerr << "FAIL: " << what << std::endl;
		failures++;
	}
}

//! Runs sql on con; expects success, or (needle non-empty) an error mentioning needle.
void ExpectQuery(duckdb::Connection &con, const std::string &sql, const std::string &needle, const std::string &what) {
	auto result = con.Query(sql);
	if (needle.empty()) {
		if (result->HasError()) {
			std::cerr << "FAIL: " << what << ": " << result->GetError() << std::endl;
			failures++;
		}
	} else if (!result->HasError()) {
		std::cerr << "FAIL: accepted: " << what << std::endl;
		failures++;
	} else if (result->GetError().find(needle) == std::string::npos) {
		std::cerr << "FAIL: " << what << ": \"" << result->GetError() << "\" does not mention \"" << needle << "\""
		          << std::endl;
		failures++;
	}
}

std::string FirstValue(duckdb::Connection &con, const std::string &sql) {
	auto result = con.Query(sql);
	if (result->HasError()) {
		return "error: " + result->GetError();
	}
	auto chunk = result->FetchRaw();
	return chunk && chunk->size() > 0 ? chunk->GetValue(0, 0).ToString() : "no row";
}

struct FakeQuackSession : public duckdb::ClientContextState {};

void TagAsQuackSession(duckdb::Connection &con) {
	con.context->registered_state->Insert(qod::kQuackSessionKey, duckdb::make_shared_ptr<FakeQuackSession>());
}

//! The screen as quack calls it, for connection `connection_id` and the statement `sql`.
std::string ScreenCall(const std::string &connection_id, const std::string &sql) {
	return std::string("SELECT ") + qod::kScreenFunction + "(" + qod::QuoteLiteral(connection_id) + ", " +
	       qod::QuoteLiteral(sql) + ")";
}

int64_t now_ms = 1761200000000;
int decide_calls = 0;

qod::DecideResult AllowAll(const qod::DecideCall &call) {
	decide_calls++;
	qod::DecideResult result;
	result.status = qod::DecideResult::Status::Allow;
	result.has_verdict = true;
	result.verdict.expires_at = now_ms + 60000;
	return result;
}

std::string HandleFor(const std::string &principal_id, bool superuser = false, bool system = false) {
	MintSpec spec;
	spec.principal_id = principal_id;
	spec.exp = now_ms + 60000;
	spec.superuser = superuser;
	spec.system = system;
	return MintWith(spec);
}

const std::string kReserved = "QoD: catalog __qod_split is reserved";

} // namespace

int main() {
	auto dir = std::filesystem::temp_directory_path() / ("qod-reserved-" + std::to_string(std::random_device {}()));
	std::filesystem::create_directories(dir);
	{
		duckdb::DuckDB db(nullptr);
		auto authz = std::make_shared<qod::NodeAuthz>(kNode, kKey, [] { return now_ms; });
		qod::RegisterNodeAuthz(*db.instance, authz, AllowAll);

		// A reserved catalog attached outside any session (as a node of protocol 12 did at start), a table in
		// it, a view over it, and a table of the tenant's.
		duckdb::Connection internal(db);
		ExpectQuery(internal, "ATTACH ':memory:' AS __qod_split", "", "attach a reserved catalog");
		ExpectQuery(internal, "CREATE TABLE __qod_split.main.p_run_0 (col0 BIGINT)", "", "a table in it");
		ExpectQuery(internal, "INSERT INTO __qod_split.main.p_run_0 VALUES (7)", "", "its row");
		ExpectQuery(internal, "CREATE TABLE memory.main.t AS SELECT 1 AS v", "", "a table of the tenant's");
		ExpectQuery(internal, "CREATE VIEW memory.main.w AS SELECT * FROM __qod_split.main.p_run_0", "",
		            "a view over it");

		// ---- the manager (the system principal) names it, at the screen and when it binds
		duckdb::Connection manager(db);
		TagAsQuackSession(manager);
		auto system_handle = HandleFor("system", false, true);
		ExpectQuery(internal, ScreenCall("c-system", Prelude(system_handle)), "", "the system's prelude, screened");
		ExpectQuery(manager, Prelude(system_handle), "", "the system installs");
		ExpectQuery(internal, ScreenCall("c-system", "SELECT * FROM __qod_split.main.p_run_0"), "",
		            "the screen admits the system's statement");
		ExpectQuery(manager, "CREATE TABLE __qod_split.main.p_run_1 (col0 BIGINT)", "", "the system creates there");
		ExpectQuery(manager, "INSERT INTO __qod_split.main.p_run_1 VALUES (8)", "", "and writes");
		Expect(FirstValue(manager, "SELECT sum(col0) FROM (SELECT col0 FROM __qod_split.main.p_run_0 UNION ALL "
		                           "SELECT col0 FROM __qod_split.main.p_run_1)") == "15",
		       "and reads");
		ExpectQuery(manager, "DROP TABLE __qod_split.main.p_run_1", "", "and drops");

		// ---- a superuser: the screen refuses a qualifier naming one, in any case and in a view's body
		auto root_handle = HandleFor("u-root", true);
		ExpectQuery(internal, ScreenCall("c-root", Prelude(root_handle)), "", "a superuser's prelude, screened");
		for (auto sql : {"SELECT * FROM __qod_split.main.p_run_0", "SELECT * FROM \"__QOD_Split\".main.p_run_0",
		                 "INSERT INTO __qod_split.main.p_run_0 VALUES (1)", "USE __qod_split.main",
		                 "CREATE VIEW memory.main.v AS SELECT * FROM __qod_split.main.p_run_0",
		                 "SELECT * FROM memory.main.t WHERE v IN (SELECT col0 FROM __qod_other.main.p)"}) {
			auto expected = std::string(sql).find("__qod_other") != std::string::npos
			                    ? std::string("QoD: catalog __qod_other is reserved")
			                    : kReserved;
			ExpectQuery(internal, ScreenCall("c-root", sql), expected, std::string("the screen, a superuser: ") + sql);
		}
		// A table alias so named reads as a qualifier: refused too (an accepted over-refusal). A column alias, a
		// string and a name without a qualifier are not.
		ExpectQuery(internal, ScreenCall("c-root", "SELECT __qod_t.v FROM memory.main.t AS __qod_t"),
		            "QoD: catalog __qod_t is reserved", "the screen refuses an alias used as a qualifier");
		for (auto sql : {"SELECT v AS __qod_change FROM memory.main.t", "SELECT '__qod_split.main.p_run_0'",
		                 "DETACH __qod_split", "SELECT 1 -- __qod_split.main.p_run_0"}) {
			ExpectQuery(internal, ScreenCall("c-root", sql), "", std::string("the screen admits: ") + sql);
		}

		// ---- a superuser: binding refuses a plan that names one, before any verdict
		duckdb::Connection root(db);
		TagAsQuackSession(root);
		ExpectQuery(root, Prelude(root_handle), "", "a superuser installs");
		auto file = (dir / "__qod_file.duckdb").string();
		for (auto sql : {std::string("SELECT * FROM __qod_split.main.p_run_0"),
		                 std::string("DELETE FROM __qod_split.main.p_run_0"),
		                 std::string("CREATE TABLE __qod_split.main.x (v INTEGER)"),
		                 std::string("DROP TABLE __qod_split.main.p_run_0"), std::string("DETACH __qod_split"),
		                 std::string("ATTACH OR REPLACE ':memory:' AS __qod_split"),
		                 std::string("SELECT * FROM memory.main.w")}) {
			ExpectQuery(root, sql, kReserved, "binding, a superuser: " + sql);
		}
		ExpectQuery(root, "ATTACH ':memory:' AS __QOD_New", "QoD: catalog __qod_new is reserved",
		            "a superuser's ATTACH under such an alias");
		ExpectQuery(root, "ATTACH '" + file + "'", "QoD: catalog __qod_file is reserved",
		            "a superuser's ATTACH whose path names one");
		Expect(!std::filesystem::exists(file), "the refused ATTACH made no file");
		ExpectQuery(root, "SET search_path = '__qod_split.main'", "", "a search path names no object");
		ExpectQuery(root, "SELECT * FROM p_run_0", kReserved, "but a table it resolves is refused");
		ExpectQuery(root, "RESET search_path", "", "back to the default path");
		Expect(FirstValue(root, "SELECT v FROM memory.main.t") == "1", "a superuser reads another catalog");

		// ---- an ordinary principal: refused at the screen and when it binds, without asking for a verdict
		auto alice_handle = HandleFor("u-alice");
		duckdb::Connection alice(db);
		TagAsQuackSession(alice);
		ExpectQuery(internal, ScreenCall("c-alice", Prelude(alice_handle)), "", "alice's prelude, screened");
		ExpectQuery(alice, Prelude(alice_handle), "", "alice installs");
		auto before = decide_calls;
		ExpectQuery(internal, ScreenCall("c-alice", "SELECT * FROM __qod_split.main.p_run_0"), kReserved,
		            "the screen, an ordinary principal");
		ExpectQuery(alice, "SELECT * FROM memory.main.w", kReserved, "binding, an ordinary principal");
		Expect(decide_calls == before, "refused without asking for a verdict");
		Expect(FirstValue(alice, "SELECT v FROM memory.main.t") == "1", "her read of another catalog");

		Expect(FirstValue(internal, "SELECT count(*) FROM __qod_split.main.p_run_0") == "1", "nothing landed");
		Expect(FirstValue(internal, "SELECT count(*) FROM duckdb_databases() WHERE database_name = '__qod_split'") ==
		           "1",
		       "the catalog is still attached");
	}
	std::filesystem::remove_all(dir);
	if (failures == 0) {
		std::cout << "reserved_catalog_engine_test: all passed" << std::endl;
	}
	return failures == 0 ? 0 : 1;
}
