// A qod-node built without the distributed engine (QOD_NODE_ENGINE off, which every Windows build is): it
// holds no exchange store, qod_authz_stats() reads its two exchange columns as 0, and a facts or stage handle is
// refused at its prelude, so that no statement runs under it as an ordinary one, while an ordinary handle installs.
// Built with -DQOD_NODE_TESTS=ON when QOD_NODE_ENGINE is off; functions_list_test checks the engine's functions
// are not registered.

#include "stage_harness.hpp"

#include <string>
#include <vector>

using namespace stage_test;

namespace {

const std::string kRun = "00112233445566778899aabbccddeeff";
const char *kNoEngine = "session handle refused: its task needs the distributed engine";

} // namespace

int main() {
	Node node;
	Expect(node.exchange == nullptr, "a build without the engine holds no exchange store");

	// The manager's health probe reads every column on every node, the exchange's included.
	duckdb::Connection probe(node.db);
	TagAsQuackSession(probe);
	Install(probe, HandleFor("system", false, true), "the probe");
	auto held = ExpectOk(probe, "SELECT exchange_runs, exchange_partitions FROM system.main.qod_authz_stats()",
	                     "the probe's read");
	Expect(held.rows == std::vector<std::vector<std::string>> {{"0", "0"}}, "the exchange columns read 0");

	duckdb::Connection user(node.db);
	TagAsQuackSession(user);
	Install(user, HandleFor("u-1"), "an ordinary handle");
	auto plain = ExpectOk(user, "SELECT 42", "an ordinary statement");
	Expect(plain.rows == std::vector<std::vector<std::string>> {{"42"}}, "an ordinary statement answers its rows");

	ExpectRefused(user, qod_test::Prelude(HandleFor("u-1", false, false, "facts")), kNoEngine, "a facts handle");
	ExpectRefused(user, qod_test::Prelude(HandleFor("u-1", false, false, "stage",
	                                                qod_test::StageDirectiveJson(kRun, {{30, 4}}, {}))),
	              kNoEngine, "a stage handle");

	Install(user, HandleFor("u-1"), "an ordinary handle again");
	ExpectOk(user, "SELECT 42", "an ordinary statement after them");

	if (failures == 0) {
		std::cout << "no_engine_test: all passed" << std::endl;
	}
	return failures == 0 ? 0 : 1;
}
