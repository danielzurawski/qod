// Engine tests for a distributed run's task relations (stage_functions.hpp) over the in-process exchange
// store (exchange_store.hpp): qod_exchange_send fills partitions and answers what it sent, qod_input gives a
// partition back with its declared columns, both only under a stage task's directive, and a partition
// holding other than what the directive counts is refused exchange_incomplete. The tasks run as a tenant
// user, so the node describes and decides them like any statement; a tenant user holding row or column policies
// reads through a stage task what one node shows them. Built with -DQOD_NODE_TESTS=ON.

#include "column_policies.hpp"
#include "exchange_store.hpp"
#include "facts_plan.hpp"
#include "row_policies.hpp"
#include "stage_functions.hpp"
#include "stage_harness.hpp"

#include "duckdb/common/types/column/column_data_collection.hpp"
#include "duckdb/storage/buffer_manager.hpp"

#include <functional>
#include <map>
#include <string>
#include <vector>

using namespace stage_test;

namespace {

const std::string kRun = "00112233445566778899aabbccddeeff";
const std::string kOtherRun = "ffeeddccbbaa99887766554433221100";
//! A node other than the tests' own (qod_test::kNode, which this node's sends count under).
const std::string kOtherNode = "quack-acme-db-bi-2";

std::string Directive(const std::string &run, const std::vector<std::pair<int64_t, int64_t>> &sends,
                      const std::vector<std::vector<int64_t>> &reads) {
	return qod_test::StageDirectiveJson(run, sends, reads);
}

std::string Send(const std::string &run, const std::string &rows, const std::string &exchanges) {
	return "SELECT exchange, \"partition\", sum(rows)::BIGINT, sum(bytes) > 0, sum(wire)::BIGINT FROM "
	       "system.main.qod_exchange_send((" +
	       rows + "), " + Quoted(run) + ", " + exchanges + ") GROUP BY ALL ORDER BY ALL";
}

std::string Input(const std::string &run, int64_t exchange, int64_t partition) {
	return "SELECT count(*), sum(c0), min(c1) FROM system.main.qod_input(" + Quoted(run) + ", " +
	       std::to_string(exchange) + ", " + std::to_string(partition) +
	       ", CAST(NULL AS STRUCT(\"c0\" BIGINT, \"c1\" VARCHAR)))";
}

void StoreUnit(duckdb::DuckDB &db) {
	qod::ExchangeStore store(*db.instance);
	auto &buffers = duckdb::BufferManager::GetBufferManager(*db.instance);
	duckdb::vector<duckdb::LogicalType> types {duckdb::LogicalType::BIGINT};
	duckdb::ColumnDataCollection rows(buffers, types);
	duckdb::DataChunk chunk;
	chunk.Initialize(duckdb::Allocator::DefaultAllocator(), types);
	for (int64_t i = 0; i < 5; i++) {
		chunk.data[0].Append(duckdb::Value::BIGINT(i));
	}
	chunk.CheckCardinality(5);
	rows.Append(chunk);
	store.Append(kRun, 0, 1, qod_test::kNode, rows);
	Expect(rows.Count() == 0, "an append moves the rows");
	Expect(store.Rows(kRun, 0, 1) == 5 && store.Rows(kRun, 0, 0) == 0 && store.Rows(kOtherRun, 0, 1) == 0,
	       "rows are held per run, exchange and partition");
	duckdb::ColumnDataCollection more(buffers, types);
	more.Append(chunk);
	store.Append(kRun, 0, 1, qod_test::kNode, more);
	Expect(store.Rows(kRun, 0, 1) == 10, "appends to one partition add up");
	duckdb::vector<duckdb::LogicalType> other_types {duckdb::LogicalType::VARCHAR};
	duckdb::ColumnDataCollection other(buffers, other_types);
	duckdb::DataChunk text;
	text.Initialize(duckdb::Allocator::DefaultAllocator(), other_types);
	text.data[0].Append(duckdb::Value("x"));
	text.CheckCardinality(1);
	other.Append(text);
	std::string refusal;
	try {
		store.Append(kRun, 0, 2, qod_test::kNode, other);
	} catch (duckdb::InvalidInputException &error) {
		refusal = error.what();
	} catch (std::exception &error) {
		refusal = std::string("not an InvalidInputException: ") + error.what();
	}
	Expect(refusal.find("QoD: exchange_incomplete") != std::string::npos && other.Count() == 1 &&
	           store.Rows(kRun, 0, 2) == 0,
	       "rows of other columns than the exchange's are refused exchange_incomplete and left with the caller, "
	       "got \"" + refusal + "\"");
	duckdb::ColumnDataCollection kept(buffers, types);
	kept.Append(chunk);
	store.Append(kOtherRun, 3, 0, qod_test::kNode, kept);
	Expect(store.Close(kRun, 1000) == 1 && store.Rows(kRun, 0, 1) == 0 && store.Partition(kRun, 0, 1) == nullptr,
	       "closing a run drops its partitions");
	Expect(store.Rows(kOtherRun, 3, 0) == 5, "closing a run leaves the others");

	// A closed run takes nothing more, until its time passes: no rows, no allocator, no principal, no open.
	auto refused = [&](const std::function<void()> &call) {
		try {
			call();
		} catch (duckdb::InvalidInputException &error) {
			return duckdb::ErrorData(error).RawMessage();
		} catch (std::exception &error) {
			return std::string(error.what());
		}
		return std::string("no error");
	};
	duckdb::ColumnDataCollection late(buffers, types);
	late.Append(chunk);
	Expect(refused([&] { store.Append(kRun, 0, 1, qod_test::kNode, late); }) ==
	               "QoD: exchange_incomplete: the run is closed on this node" &&
	           late.Count() == 5 && store.Rows(kRun, 0, 1) == 0,
	       "a closed run takes no rows");
	Expect(refused([&] { store.Allocator(kRun, 0, 1); }) == "QoD: exchange_incomplete: the run is closed on this node",
	       "a closed run gives no allocator");
	qod::Principal alice {"u-1", "alice", "acme", false, false};
	qod::Principal bob {"u-2", "bob", "acme", false, false};
	Expect(store.IsClosed(kRun) && !store.Claim(kRun, alice), "a closed run binds nobody");
	Expect(refused([&] { store.Open(kRun, 1000 + qod::kClosedRunMs * 2, {}, 1000); }).find("closed on this node") !=
	           std::string::npos,
	       "a closed run opens no more");
	Expect(store.Expire(1000 + qod::kClosedRunMs - 1) == 0 && store.IsClosed(kRun), "a run stays closed for its time");
	store.Expire(1000 + qod::kClosedRunMs);
	Expect(!store.IsClosed(kRun), "a closed run is forgotten once its time passed");

	// A run belongs to the principal of its first claim, until it closes.
	Expect(store.Claim(kOtherRun, alice) && store.Claim(kOtherRun, alice), "the first principal holds the run");
	Expect(!store.Claim(kOtherRun, bob), "another principal does not");
	store.Close(kOtherRun, 0);
	Expect(!store.Claim(kOtherRun, bob) && !store.Claim(kOtherRun, alice),
	       "a closed run binds nobody, its holder included");

	// A partition a reader took takes no row after: the reader's collection never changes.
	duckdb::ColumnDataCollection first(buffers, types);
	first.Append(chunk);
	store.Append(kRun, 5, 0, qod_test::kNode, first);
	auto taken = store.Partition(kRun, 5, 0);
	duckdb::ColumnDataCollection after(buffers, types);
	after.Append(chunk);
	Expect(refused([&] { store.Append(kRun, 5, 0, qod_test::kNode, after); }) ==
	               "QoD: exchange_incomplete: the partition was already read" &&
	           taken && taken->Count() == 5 && after.Count() == 5,
	       "a partition read takes no more rows");
	Expect(refused([&] { store.Allocator(kRun, 5, 0); }) ==
	           "QoD: exchange_incomplete: the partition was already read",
	       "a partition read gives no allocator");
	Expect(store.Partition(kRun, 6, 0) == nullptr &&
	           refused([&] { store.Append(kRun, 6, 0, qod_test::kNode, after); }) ==
	               "QoD: exchange_incomplete: the partition was already read",
	       "a partition read empty stays empty");
	store.Append(kRun, 5, 1, qod_test::kNode, after);
	Expect(store.Rows(kRun, 5, 1) == 5, "a partition nobody read still takes rows");
}

const std::string kSendersRun = "5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a";
const std::string kTwiceRun = "7b7b7b7b7b7b7b7b7b7b7b7b7b7b7b7b";

// The store counts each partition's rows by sender and holds each sender to its own count (Complete): one sender's
// excess never makes up for another's shortfall, a sender's rows that arrived twice never stand in for another's
// that never arrived, and rows from a sender the count leaves out are refused. A sender that sent nothing counts
// as 0 rows, listed or not.
void SenderCounts(duckdb::DuckDB &db) {
	qod::ExchangeStore store(*db.instance);
	auto &buffers = duckdb::BufferManager::GetBufferManager(*db.instance);
	duckdb::vector<duckdb::LogicalType> types {duckdb::LogicalType::BIGINT};
	auto append = [&](int64_t partition, const std::string &sender, int64_t count) {
		duckdb::ColumnDataCollection rows(buffers, types);
		duckdb::DataChunk chunk;
		chunk.Initialize(duckdb::Allocator::DefaultAllocator(), types);
		for (int64_t i = 0; i < count; i++) {
			chunk.data[0].Append(duckdb::Value::BIGINT(i));
		}
		chunk.CheckCardinality(static_cast<duckdb::idx_t>(count));
		rows.Append(chunk);
		store.Append(kSendersRun, 0, partition, sender, rows);
	};
	const std::string kThirdNode = "quack-acme-db-bi-3";
	auto complete = [&](int64_t partition, const std::vector<qod::StageSender> &senders) {
		return store.Complete(kSendersRun, 0, partition, senders);
	};
	append(0, qod_test::kNode, 3);
	append(0, kOtherNode, 2);
	Expect(store.Rows(kSendersRun, 0, 0) == 5, "two senders' rows in one partition");
	Expect(complete(0, {{qod_test::kNode, 3}, {kOtherNode, 2}}) &&
	           complete(0, {{kOtherNode, 2}, {qod_test::kNode, 3}}),
	       "each sender's rows as its own count: complete, in any order");
	Expect(complete(0, {{qod_test::kNode, 3}, {kOtherNode, 2}, {kThirdNode, 0}}),
	       "a sender that sent nothing, listed");
	Expect(!complete(0, {{qod_test::kNode, 2}, {kOtherNode, 3}}),
	       "one sender short and another in excess by as many rows: the sum is right, the partition is not");
	Expect(!complete(0, {{qod_test::kNode, 5}}), "every row counted under one sender: refused");
	Expect(!complete(0, {{qod_test::kNode, 3}}), "rows from a sender the count leaves out: refused");
	Expect(!complete(0, {{qod_test::kNode, 3}, {kOtherNode, 1}, {kThirdNode, 1}}),
	       "a listed sender none of whose rows arrived: refused");
	append(1, qod_test::kNode, 3);
	append(1, qod_test::kNode, 3);
	Expect(!complete(1, {{qod_test::kNode, 3}, {kOtherNode, 3}}),
	       "a sender's rows twice, against another's that never arrived: refused");
	Expect(complete(1, {{qod_test::kNode, 6}}), "a sender's two sends add up");
	Expect(complete(2, {}) && complete(2, {{qod_test::kNode, 0}}), "a partition nothing was sent to");
	Expect(!complete(2, {{qod_test::kNode, 1}}), "a partition nothing was sent to, counted: refused");
	store.Close(kSendersRun, 0);
	Expect(complete(0, {}) && !complete(0, {{qod_test::kNode, 3}, {kOtherNode, 2}}),
	       "closing a run drops its counts");
}

//! The buffer-managed bytes of every ColumnDataCollection of the database, in memory or spilled.
int64_t ColumnDataBytes(duckdb::DuckDB &db) {
	for (auto &info : duckdb::BufferManager::GetBufferManager(*db.instance).GetMemoryUsageInfo()) {
		if (info.tag == duckdb::MemoryTag::COLUMN_DATA) {
			return static_cast<int64_t>(info.size + info.evicted_data);
		}
	}
	return 0;
}

const std::string kParallelRun = "0123456789abcdef0123456789abcdef";

// Parallel sends: a table of 32 row groups (enough that a small runner still reads it on several threads) read by
// four threads through a hash exchange of 256 partitions. Every row reaches its partition once, the answers add up to
// what each partition holds, and the store holds about two blocks per partition, which its rows fill one and a half
// of, while at least three threads sent to each: the threads' rows share each partition's blocks, never a block per
// thread and partition.
void ParallelSends(duckdb::DuckDB &db, duckdb::Connection &superuser, duckdb::Connection &user) {
	const int64_t rows = 32 * 122880;
	const int64_t partitions = 256;
	auto partition_of = "CAST(hash(c0) % " + std::to_string(partitions) + " AS BIGINT)";
	Install(superuser, HandleFor("root", true), "a superuser for the parallel sends");
	ExpectOk(superuser,
	         "CREATE TABLE parallel_rows AS SELECT i::BIGINT AS c0, 'v' || (i % 7)::VARCHAR AS c1 FROM range(" +
	             std::to_string(rows) + ") t(i)",
	         "a table of 32 row groups");
	ExpectOk(superuser, "SET threads = 4", "four threads");
	Install(user, HandleFor("u-1", false, false, "stage", Directive(kParallelRun, {{30, partitions}}, {})),
	        "a parallel producer");
	auto before = ColumnDataBytes(db);
	auto sent = ExpectOk(user,
	                     "SELECT \"partition\", sum(rows)::BIGINT, count(*) FILTER (WHERE rows > 0) "
	                     "FROM system.main.qod_exchange_send((SELECT c0, c1, " +
	                         partition_of + " FROM parallel_rows), " + Quoted(kParallelRun) +
	                         ", [30]) GROUP BY 1 ORDER BY 1",
	                     "a send on four threads");
	auto held = ColumnDataBytes(db) - before;
	ExpectOk(superuser, "RESET threads", "the node's threads back");
	Expect(sent.rows.size() == static_cast<size_t>(partitions), "one answer per partition");
	int64_t total = 0;
	int64_t pairs = 0;
	int64_t filled = 0;
	std::vector<std::vector<int64_t>> reads;
	for (auto &row : sent.rows) {
		auto count = std::stoll(row[1]);
		total += count;
		pairs += std::stoll(row[2]);
		filled += count > 0 ? 1 : 0;
		reads.push_back({30, std::stoll(row[0]), count});
	}
	Expect(total == rows, "the answers count every row once: " + std::to_string(total));
	// At least three threads per partition: with two, a block per thread and partition would hold two blocks per
	// partition too, within the bound below.
	Expect(filled > 0 && pairs >= 3 * filled,
	       "at least three threads sent to each partition: " + std::to_string(pairs) +
	           " (thread, partition) pairs for " + std::to_string(filled) + " partitions");
	auto block = static_cast<int64_t>(duckdb::BufferManager::GetBufferManager(*db.instance).GetBlockSize());
	Expect(held > 0 && held <= filled * block * 5 / 2,
	       "the store holds about two blocks per partition: " + std::to_string(held) + " bytes, " +
	           std::to_string(held / block) + " blocks for " + std::to_string(filled) + " partitions sent by " +
	           std::to_string(pairs) + " (thread, partition) pairs");

	// Every partition reads back the rows the answers counted, each in its own partition, none twice.
	Install(user, HandleFor("u-1", false, false, "stage", Directive(kParallelRun, {}, reads)),
	        "the parallel consumers");
	int64_t read = 0;
	int64_t misplaced = 0;
	int64_t repeated = 0;
	int64_t sum = 0;
	for (auto &partition : reads) {
		auto p = std::to_string(partition[1]);
		auto answer = ExpectOk(user,
		                       "SELECT count(*), count(DISTINCT c0), count(*) FILTER (WHERE " + partition_of + " <> " +
		                           p + "), COALESCE(sum(c0), 0)::BIGINT FROM system.main.qod_input(" +
		                           Quoted(kParallelRun) + ", 30, " + p +
		                           ", CAST(NULL AS STRUCT(\"c0\" BIGINT, \"c1\" VARCHAR)))",
		                       "partition " + p + " of the parallel send");
		if (answer.rows.size() != 1) {
			continue;
		}
		auto count = std::stoll(answer.rows[0][0]);
		Expect(count == partition[2], "partition " + p + " holds what the answers counted");
		read += count;
		repeated += count - std::stoll(answer.rows[0][1]);
		misplaced += std::stoll(answer.rows[0][2]);
		sum += std::stoll(answer.rows[0][3]);
	}
	Expect(read == rows && repeated == 0 && misplaced == 0 && sum == rows * (rows - 1) / 2,
	       "every row arrives once, in its partition: " + std::to_string(read) + " rows, " +
	           std::to_string(repeated) + " repeated, " + std::to_string(misplaced) + " misplaced");
}

const std::string kPreparedRun = "fedcba9876543210fedcba9876543210";

// A statement prepared under one stage directive and executed under another binds again under the new one: refused
// when the new directive does not list what it reads or sends, and reading or sending only by what the new one says.
void PreparedUnderAnotherDirective(duckdb::Connection &con, const std::string &principal, bool superuser, bool system,
                                   const std::string &who, const std::string &prepared_run) {
	auto stage = [&](const std::string &run, const std::vector<std::pair<int64_t, int64_t>> &sends,
	                 const std::vector<std::vector<int64_t>> &reads, const std::string &what) {
		Install(con, HandleFor(principal, superuser, system, "stage", Directive(run, sends, reads)), who + ": " + what);
	};
	auto execute = [&](duckdb::PreparedStatement &prepared, const std::string &needle, const std::string &what) {
		Answer answer;
		auto result = prepared.Execute();
		try {
			while (!result->HasError()) {
				auto chunk = result->Fetch();
				if (!chunk || chunk->size() == 0) {
					break;
				}
				for (duckdb::idx_t r = 0; r < chunk->size(); r++) {
					std::vector<std::string> row;
					for (duckdb::idx_t c = 0; c < chunk->ColumnCount(); c++) {
						row.push_back(chunk->GetValue(c, r).ToString());
					}
					answer.rows.push_back(std::move(row));
				}
			}
		} catch (std::exception &error) {
			answer.error = duckdb::ErrorData(error).Message();
		}
		if (answer.error.empty() && result->HasError()) {
			answer.error = result->GetError();
		}
		if (needle.empty()) {
			Expect(answer.error.empty(), who + ": " + what + ": " + answer.error);
		} else {
			Expect(answer.error.find(needle) != std::string::npos,
			       who + ": " + what + ": expected \"" + needle + "\", got \"" +
			           (answer.error.empty() ? "no error" : answer.error) + "\"");
		}
		return answer;
	};

	stage(prepared_run, {}, {{40, 0, 10}}, "a consumer of partition 0");
	auto input = con.Prepare(Input(prepared_run, 40, 0));
	Expect(!input->HasError(), who + ": qod_input prepared under its directive: " + input->GetError());
	if (!input->HasError()) {
		stage(prepared_run, {}, {{40, 1, 10}}, "a consumer of partition 1");
		execute(*input, "QoD: qod_input runs only", "executed under a directive naming another partition");
		stage(prepared_run, {}, {{41, 0, 10}}, "a consumer of exchange 41");
		execute(*input, "QoD: qod_input runs only", "executed under a directive naming another exchange");
		stage(kOtherRun, {}, {{40, 0, 10}}, "a consumer of another run");
		execute(*input, "QoD: qod_input runs only", "executed under a directive naming another run");
		stage(prepared_run, {}, {{40, 0, 11}}, "a consumer counting 11 rows");
		execute(*input, "QoD: exchange_incomplete", "executed under a directive counting other rows");
		stage(prepared_run, {}, {{40, 1, 10}, {40, 0, 10}}, "a consumer of both partitions");
		auto read = execute(*input, "", "executed under a directive listing its partition among others");
		Expect(read.rows.size() == 1 && read.rows[0][0] == "10" && read.rows[0][1] == "135",
		       who + ": the rebound statement reads its own partition");
	}

	// The same through SQL's PREPARE and EXECUTE, whose verdict the node keeps with the statement it prepared.
	stage(prepared_run, {}, {{40, 0, 10}}, "a consumer of partition 0 for a SQL PREPARE");
	ExpectOk(con, "PREPARE stage_input AS " + Input(prepared_run, 40, 0), who + ": a SQL PREPARE of qod_input");
	stage(prepared_run, {}, {{40, 1, 10}}, "a consumer of partition 1 for a SQL EXECUTE");
	ExpectRefused(con, "EXECUTE stage_input", "QoD: qod_input runs only",
	              who + ": a SQL EXECUTE under a directive naming another partition");
	stage(prepared_run, {}, {{40, 0, 11}}, "a consumer counting 11 rows for a SQL EXECUTE");
	ExpectRefused(con, "EXECUTE stage_input", "QoD: exchange_incomplete",
	              who + ": a SQL EXECUTE under a directive counting other rows");
	stage(prepared_run, {}, {{40, 0, 10}}, "a consumer of partition 0 for a SQL EXECUTE");
	auto executed = ExpectOk(con, "EXECUTE stage_input", who + ": a SQL EXECUTE under its partition's directive");
	Expect(executed.rows.size() == 1 && executed.rows[0][0] == "10",
	       who + ": a SQL EXECUTE reads its partition under a directive that lists it");
	ExpectOk(con, "DEALLOCATE stage_input", who + ": the SQL PREPARE dropped");

	stage(prepared_run, {{42, 3}}, {}, "a producer of exchange 42");
	auto send = con.Prepare(
	    Send(prepared_run, "SELECT i::BIGINT AS c0, 'x' AS c1, (i % 3)::BIGINT AS p FROM range(30) t(i)", "[42]"));
	Expect(!send->HasError(), who + ": qod_exchange_send prepared under its directive: " + send->GetError());
	if (!send->HasError()) {
		stage(prepared_run, {{43, 3}}, {}, "a producer of exchange 43");
		execute(*send, "QoD: qod_exchange_send runs only", "executed under a directive naming another exchange");
		stage(kOtherRun, {{42, 3}}, {}, "a producer of another run");
		execute(*send, "QoD: qod_exchange_send runs only", "executed under a directive naming another run");
		stage(prepared_run, {{42, 2}}, {}, "a producer of two partitions");
		execute(*send, "partition number out of range", "executed under a directive with fewer partitions");
	}
}

// The send list's limits: an exchange named twice, and more than 2048 partitions in all, the most one answer holds.
void PartitionLimits(duckdb::Connection &user) {
	Install(user, HandleFor("u-1", false, false, "stage", Directive(kRun, {{4, 3}}, {})), "a producer for the limits");
	ExpectRefused(user,
	              Send(kRun, "SELECT 1::BIGINT AS c0, 'x' AS c1, 0::BIGINT AS p, 0::BIGINT AS q", "[4, 4]"),
	              "QoD: qod_exchange_send names an exchange twice", "an exchange named twice");
	std::vector<std::pair<int64_t, int64_t>> sends;
	std::string columns;
	std::string exchanges;
	for (int64_t e = 50; e < 59; e++) {
		sends.push_back({e, 256});
		columns += ", 0::BIGINT AS p" + std::to_string(e);
		exchanges += (exchanges.empty() ? "[" : ", ") + std::to_string(e);
	}
	Install(user, HandleFor("u-1", false, false, "stage", Directive(kRun, sends, {})), "a producer of 2304 partitions");
	ExpectRefused(user, Send(kRun, "SELECT 1::BIGINT AS c0, 'x' AS c1" + columns, exchanges + "]"),
	              "QoD: qod_exchange_send feeds too many partitions at once", "nine exchanges of 256 partitions");
	sends.pop_back();
	columns = columns.substr(0, columns.rfind(','));
	exchanges = exchanges.substr(0, exchanges.rfind(','));
	Install(user, HandleFor("u-1", false, false, "stage", Directive(kRun, sends, {})), "a producer of 2048 partitions");
	auto full = ExpectOk(user, Send(kRun, "SELECT 1::BIGINT AS c0, 'x' AS c1" + columns, exchanges + "]"),
	                     "eight exchanges of 256 partitions");
	Expect(full.rows.size() == 2048,
	       "2048 partitions in all answer, one row each: " + std::to_string(full.rows.size()));
}

//! "error", or the first column's type and first value of `sql` on `con`.
std::string Shape(duckdb::Connection &con, const std::string &sql) {
	auto result = con.Query(sql);
	if (result->HasError()) {
		return "error";
	}
	auto chunk = result->Fetch();
	if (result->HasError()) {
		return "error";
	}
	auto value = chunk && chunk->size() > 0 ? chunk->GetValue(0, 0).ToString() : std::string();
	return result->GetTypes()[0].ToString() + "|" + value;
}

// Every statement of a stage task reads each setting of qod::StageSettings() at DuckDB's default, whatever the
// node's GLOBAL value or the session's own: the facts call refused the statement under any other
// (session_setting), so a worker that bound a division, a lambda or a scalar subquery under its own would answer
// what the caller's plan does not. The session's own value and the node's are back once the statement ends. A
// setting the parser reads cannot be set after the parse: the task's handle, or its statement, is refused.
void StageSettingsPinned(duckdb::DuckDB &db, duckdb::Connection &superuser) {
	struct PinCase {
		std::string name;
		std::string other;
		std::string sql;
		std::string at_default;
	};
	const std::vector<PinCase> cases {
	    {"ieee_floating_point_ops", "false", "SELECT CAST(1 AS DOUBLE) / CAST(0 AS DOUBLE)", "DOUBLE|inf"},
	    {"error_on_division_by_zero", "false", "SELECT 1 // 0", "error"},
	    {"dialect_compatibility_mode", "'spark'", "SELECT list_transform([10, 20], lambda x, i: i)", "BIGINT[]|[1, 2]"},
	    {"scalar_subquery_error_on_multiple_rows", "false", "SELECT (SELECT x FROM (VALUES (1), (2)) AS v(x))",
	     "error"},
	    {"legacy_disable_null_type", "true", "SELECT NULL AS x", "\"NULL\"|NULL"},
	    {"old_implicit_casting", "true", "SELECT substring(42, 1, 1)", "error"},
	    {"json_geometry_format", "'geojson'", "SELECT CAST(to_json(CAST('POINT (1 2)' AS GEOMETRY)) AS VARCHAR)",
	     "VARCHAR|\"POINT (1 2)\""},
	    // Read by the Parquet reader when it prunes a file with no nan_count: shown here as the value a statement of
	    // the task reads, since no file a test writes lacks the count. The pin reaches a DuckLake read's Parquet
	    // options: DuckLake builds them per bind, from the binding statement's context
	    // (DuckLakeTableEntry::GetScanFunctionById -> BindDuckLakeScan -> parquet_scan's bind,
	    // src/storage/ducklake_table_entry.cpp:380-433 on ducklake main).
	    {"parquet_can_have_nan", "true", "SELECT current_setting('parquet_can_have_nan')", "BOOLEAN|false"},
	    // The type a Parquet column is read as when nothing says it: shown the same way, as a catalog table's
	    // columns have their types from the catalog.
	    {"binary_as_string", "true", "SELECT current_setting('binary_as_string')", "BOOLEAN|false"},
	    {"enable_geoparquet_conversion", "false", "SELECT current_setting('enable_geoparquet_conversion')",
	     "BOOLEAN|true"},
	};
	auto plain = [&](const std::string &what) { Install(superuser, HandleFor("root", true), what); };
	auto staged = [&](const std::string &what) {
		Install(superuser, HandleFor("root", true, false, "stage", Directive(kRun, {{10, 1}}, {})), what);
	};
	size_t pinned = 0;
	size_t parsed = 0;
	for (auto &setting : qod::StageSettings()) {
		std::string name = setting.name;
		if (name == "default_collation") {
			// Its own cases, in main.
			continue;
		}
		plain("a superuser for " + name);
		if (setting.extension && Shape(superuser, "SELECT current_setting('" + name + "')") == "error") {
			std::cout << "SKIP: no loaded extension declares " << name << std::endl;
			pinned += setting.parsed ? 0 : 1;
			continue;
		}
		if (setting.parsed) {
			parsed++;
			// A statement whose answer shows the parse: a struct's field name for the identifier case, nothing for
			// the parser override (no parser extension is loaded, so every value parses alike).
			auto folds = name == "preserve_identifier_case";
			Expect(folds || name == "allow_parser_override_extension", name + ": a parsed setting this test knows");
			const std::string other = folds ? "'lowercase'" : "'fallback'";
			const std::string probe = folds ? "SELECT struct_pack(K := 1)" : "SELECT 1";
			const std::string written = folds ? "STRUCT(K INTEGER)|{'K': 1}" : "INTEGER|1";
			const std::string moved = folds ? "STRUCT(k INTEGER)|{'k': 1}" : "INTEGER|1";
			auto stage_prelude = [&] {
				return qod_test::Prelude(HandleFor("root", true, false, "stage", Directive(kRun, {{10, 1}}, {})));
			};
			Expect(Shape(superuser, probe) == written, name + ": a statement as written");
			for (std::string scope : {"GLOBAL", "SESSION"}) {
				ExpectOk(superuser, "SET " + scope + " " + name + " = " + other, name + ": another " + scope);
				Expect(Shape(superuser, probe) == moved,
				       name + ": outside a stage task the " + scope + " value applies");
				ExpectRefused(superuser, stage_prelude(), "its stage settings cannot be set",
				              name + ": a stage handle under another " + scope);
				ExpectRefused(superuser, probe, "verified principal", name + ": nothing runs after the refusal");
				plain("a plain handle after the refused stage handle");
				ExpectOk(superuser, "RESET " + scope + " " + name, name + ": " + scope + " reset");
			}
			// Changed between the handle and the statement, by another session's SET GLOBAL: the statement is
			// refused, and the next handle too until the value is back.
			duckdb::Connection node_admin(db);
			staged("a stage task before " + name + " moves");
			Expect(Shape(superuser, probe) == written, name + ": a stage statement, as written");
			Expect(!node_admin.Query("SET GLOBAL " + name + " = " + other)->HasError(), name + ": moved meanwhile");
			ExpectRefused(superuser, probe, "verified principal", name + ": a stage statement parsed under another");
			ExpectRefused(superuser, stage_prelude(), "its stage settings cannot be set",
			              name + ": the next stage handle while the value is moved");
			Expect(!node_admin.Query("RESET GLOBAL " + name)->HasError(), name + ": back");
			staged("a stage task once " + name + " is back");
			Expect(Shape(superuser, probe) == written, name + ": a stage statement again");
			continue;
		}
		const PinCase *found = nullptr;
		for (auto &entry : cases) {
			if (entry.name == name) {
				found = &entry;
			}
		}
		Expect(found != nullptr, name + ": a pinned setting this test exercises");
		if (!found) {
			continue;
		}
		pinned++;
		auto &sql = found->sql;
		Expect(Shape(superuser, sql) == found->at_default,
		       name + ": at the default, expected " + found->at_default + ", got " + Shape(superuser, sql));
		// The node's GLOBAL value.
		ExpectOk(superuser, "SET GLOBAL " + name + " = " + found->other, name + ": a node-wide value");
		auto outside = Shape(superuser, sql);
		Expect(outside != found->at_default, name + ": outside a stage task the node's value applies, got " + outside);
		staged("a stage task under the node's " + name);
		auto first = Shape(superuser, sql);
		Expect(first == found->at_default, name + ": a stage task answers as at the default, got " + first);
		auto second = Shape(superuser, sql);
		Expect(second == found->at_default, name + ": every statement of the task is pinned, got " + second);
		plain("a plain handle after the stage task under the node's " + name);
		auto after = Shape(superuser, sql);
		Expect(after == outside, name + ": the node's value applies again after the task, got " + after);
		ExpectOk(superuser, "RESET GLOBAL " + name, name + ": the node's value reset");
		Expect(Shape(superuser, sql) == found->at_default, name + ": the default again once GLOBAL is reset");
		// The session's own value.
		ExpectOk(superuser, "SET SESSION " + name + " = " + found->other, name + ": a session's own value");
		auto own = Shape(superuser, sql);
		Expect(own != found->at_default, name + ": outside a stage task the session's value applies, got " + own);
		staged("a stage task over the session's " + name);
		auto over = Shape(superuser, sql);
		Expect(over == found->at_default, name + ": the session's own value is pinned too, got " + over);
		plain("a plain handle after the stage task over the session's " + name);
		auto back = Shape(superuser, sql);
		Expect(back == own, name + ": the session's own value comes back after the task, got " + back);
		ExpectOk(superuser, "RESET SESSION " + name, name + ": the session's own value reset");
		Expect(Shape(superuser, sql) == found->at_default, name + ": the default again once the session's is reset");
	}
	Expect(pinned == cases.size() && parsed == 2 && qod::StageSettings().size() == cases.size() + 3,
	       "every listed setting is exercised");

	// Prepared statements and a text of several statements, under a node whose divisions check for zero where the
	// default's do not (ieee_floating_point_ops off; error_on_division_by_zero at its default, on). The quack server
	// runs a client's PREPARE through Connection::Query (quack_server.cpp, DriveQuery), which binds inside the
	// statement's begin and end; Connection::Prepare binds before any statement begins, outside the pin, and its
	// execution binds again inside it.
	const std::string float_division = "SELECT CAST(1 AS DOUBLE) / CAST(0 AS DOUBLE)";
	const std::string decimal_division = "SELECT 1.0 / 0.0";
	const std::string decimal_quotient = "SELECT 7.5 / 2.5";
	plain("a superuser for the prepared divisions");
	std::map<std::string, std::string> at_default;
	for (auto &sql : {float_division, decimal_division, decimal_quotient}) {
		at_default[sql] = Shape(superuser, sql);
		Expect(at_default[sql] != "error", sql + ": answers at the defaults, got " + at_default[sql]);
	}
	ExpectOk(superuser, "SET GLOBAL ieee_floating_point_ops = false", "a node whose float divisions check for zero");
	Expect(Shape(superuser, float_division) == "error", "outside a stage task the node's value applies");
	auto prepared_shape = [&](const std::string &sql) -> std::string {
		auto prepared = superuser.Prepare(sql);
		if (prepared->HasError()) {
			return "error at prepare: " + prepared->GetError();
		}
		auto result = prepared->Execute();
		if (result->HasError()) {
			return "error at execute: " + result->GetError();
		}
		auto chunk = result->Fetch();
		auto value = chunk && chunk->size() > 0 ? chunk->GetValue(0, 0).ToString() : std::string();
		return result->GetTypes()[0].ToString() + "|" + value;
	};
	for (auto &sql : {float_division, decimal_division, decimal_quotient}) {
		staged("a stage task for a prepared division");
		auto api = prepared_shape(sql);
		Expect(api == at_default[sql], sql + ": Connection::Prepare then Execute answers as at the default: " + api);
		staged("a stage task for a SQL PREPARE");
		ExpectOk(superuser, "PREPARE pinned_division AS " + sql, sql + ": a SQL PREPARE in a stage task");
		auto executed = Shape(superuser, "EXECUTE pinned_division");
		Expect(executed == at_default[sql], sql + ": a SQL EXECUTE answers as at the default, got " + executed);
		ExpectOk(superuser, "DEALLOCATE pinned_division", "the SQL PREPARE dropped");
		// Several statements in one text: each begins and ends on its own, so each is pinned.
		staged("a stage task for a text of two statements");
		auto both = superuser.Query(sql + "; " + sql);
		Expect(!both->HasError() && both->next && !both->next->HasError(),
		       sql + ": both statements of one text run" + (both->HasError() ? ": " + both->GetError() : ""));
		for (auto result = both.get(); result && !result->HasError(); result = result->next.get()) {
			auto chunk = result->Fetch();
			auto value = chunk && chunk->size() > 0 ? chunk->GetValue(0, 0).ToString() : std::string();
			auto shape = result->GetTypes()[0].ToString() + "|" + value;
			Expect(shape == at_default[sql], sql + ": each statement of one text is pinned, got " + shape);
		}
	}
	plain("a plain handle after the prepared divisions");
	Expect(Shape(superuser, float_division) == "error", "the node's value applies again after the prepared divisions");
	ExpectOk(superuser, "RESET GLOBAL ieee_floating_point_ops", "the node's float divisions reset");
}

//! A handle for tenant user `principal_id` holding `rows` and `columns`, with task `task` and the stage directive
//! `stage` (raw JSON, empty for none).
std::string PolicyHandle(const std::string &principal_id, const std::vector<qod::RowPolicy> &rows,
                         const std::vector<qod::ColumnPolicy> &columns, const std::string &task = "",
                         const std::string &stage = "") {
	qod_test::MintSpec spec;
	spec.principal_id = principal_id;
	spec.exp = now_ms + 60000;
	spec.task = task;
	spec.stage = stage;
	spec.row_policies = rows;
	spec.column_policies = columns;
	return qod_test::MintWith(spec);
}

//! A run of its own: a run belongs to the principal of its first task on a node (ExchangeStore::Claim).
const std::string kPolicyRun = "a0a1a2a3a4a5a6a7a8a9aaabacadaeaf";

//! A stage task binds a policy holder's row and column policies when its directive's clock is the node's own and
//! the node reads every pinned setting at DuckDB's default: neither the clock pin nor the settings pin sets a setting
//! the session already reads, so the policy binders, which refuse every setting a session overrides, see none, and
//! the task reads what one node shows the principal. A clock that differs is pinned, and so is a pinned setting the
//! node's GLOBAL value moves: the binders refuse each as they refuse a session's own SET; a principal holding no
//! policy runs under them.
void PolicyHolders(Node &node) {
	duckdb::Connection setup(node.db);
	ExpectOk(setup,
	         "CREATE TABLE docs(id BIGINT, owner VARCHAR, secret VARCHAR); "
	         "INSERT INTO docs VALUES (1, 'alice', 'a-1'), (2, 'bob', 'b-2'), (3, 'alice', 'a-3')",
	         "the policy holders' table");
	// The node's own clock: what a session with nothing set reads, which a facts call on such a session puts in
	// the directive.
	auto own = ExpectOk(setup, "SELECT current_setting('TimeZone'), current_setting('Calendar')", "the node's clock");
	if (own.rows.size() != 1) {
		Expect(false, "the node's clock reads one row");
		return;
	}
	auto node_clock = qod_test::DefaultStageClock();
	node_clock.time_zone = own.rows[0][0];
	node_clock.calendar = own.rows[0][1];
	auto other_clock = node_clock;
	other_clock.time_zone = node_clock.time_zone == "Asia/Tokyo" ? "Pacific/Kiritimati" : "Asia/Tokyo";

	struct Holder {
		std::string what;
		std::vector<qod::RowPolicy> rows;
		std::vector<qod::ColumnPolicy> columns;
		std::string refusal;
		int64_t exchange;
	};
	std::vector<Holder> holders {
	    {"a row policy holder", {{"r1", "memory", "main", "docs", "owner = 'alice'"}}, {},
	     "QoD: row policy could not be bound to its table", 20},
	    {"a column mask holder", {}, {{"m1", "memory", "main", "docs", "secret", "mask", "'*' || right(secret, 1)"}},
	     "QoD: column mask cannot be applied safely with its original column type", 21}};
	duckdb::Connection con(node.db);
	TagAsQuackSession(con);
	const std::string read = "SELECT id, owner, secret FROM docs ORDER BY id";
	const std::string summary = "SELECT count(*), sum(id), min(secret) FROM docs";
	for (auto &h : holders) {
		Install(con, PolicyHandle("u-2", h.rows, h.columns), h.what + " on one node");
		auto one = ExpectOk(con, read, h.what + " on one node");
		auto one_summary = ExpectOk(con, summary, h.what + "'s summary on one node");
		Expect(one.rows.size() == (h.rows.empty() ? 3u : 2u) && !one.rows.empty() &&
		           (h.columns.empty() ? one.rows[0][2] == "a-1" : one.rows[0][2] == "*1"),
		       h.what + " on one node reads its policies' rows and values");

		// The node's own clock: the task binds the policies and reads what one node reads, directly and through
		// the exchange.
		Install(con,
		        PolicyHandle("u-2", h.rows, h.columns, "stage",
		                     qod_test::StageDirectiveJson(kPolicyRun, {{h.exchange, 1}}, {}, node_clock)),
		        h.what + "'s producer task under the node's clock");
		auto staged = ExpectOk(con, read, h.what + " in a stage task under the node's clock");
		Expect(staged.rows == one.rows, h.what + ": a stage task under the node's clock reads what one node reads");
		ExpectOk(con,
		         Send(kPolicyRun, "SELECT id AS c0, secret AS c1, 0::BIGINT AS p FROM docs",
		              "[" + std::to_string(h.exchange) + "]"),
		         h.what + "'s send under the node's clock");
		Install(con,
		        PolicyHandle("u-2", h.rows, h.columns, "stage",
		                     qod_test::StageDirectiveJson(kPolicyRun, {}, {{h.exchange, 0, static_cast<int64_t>(one.rows.size())}},
		                                                  node_clock)),
		        h.what + "'s consumer task under the node's clock");
		auto through = ExpectOk(con, Input(kPolicyRun, h.exchange, 0), h.what + "'s rows through the exchange");
		Expect(through.rows == one_summary.rows, h.what + ": the rows through the exchange are one node's");

		// A node whose GLOBAL value of a pinned setting is not DuckDB's: the settings pin sets the default for the
		// task, a setting its session did not choose, and the binders refuse it (a facts call under that value
		// refuses session_setting, so no run of the manager's reaches this).
		ExpectOk(setup, "SET GLOBAL ieee_floating_point_ops = false",
		         h.what + ": a node-wide value of a pinned setting");
		Install(con,
		        PolicyHandle("u-2", h.rows, h.columns, "stage",
		                     qod_test::StageDirectiveJson(kPolicyRun, {{h.exchange, 1}}, {}, node_clock)),
		        h.what + "'s task on a node whose pinned setting moved");
		ExpectRefused(con, read, h.refusal, h.what + ": a task the settings pin sets a value for is a settings override");
		ExpectOk(setup, "RESET GLOBAL ieee_floating_point_ops", h.what + ": the node's value reset");

		// Another clock: pinned, so the task holds a setting its session did not choose, and the policy binders
		// refuse it, exactly as one node refuses a session that sets the zone itself.
		Install(con,
		        PolicyHandle("u-2", h.rows, h.columns, "stage",
		                     qod_test::StageDirectiveJson(kPolicyRun, {{h.exchange, 1}}, {}, other_clock)),
		        h.what + "'s task under another clock");
		ExpectRefused(con, read, h.refusal, h.what + ": a task under another clock is a settings override");
		Install(con, PolicyHandle("u-2", h.rows, h.columns), h.what + " on one node again");
		ExpectOk(con, "SET TimeZone = " + Quoted(other_clock.time_zone), h.what + " sets the zone itself");
		ExpectRefused(con, read, h.refusal, h.what + ": one node refuses the session's own zone the same way");
		ExpectOk(con, "RESET TimeZone", h.what + " resets the zone");
		auto again = ExpectOk(con, read, h.what + " on one node after the reset");
		Expect(again.rows == one.rows, h.what + " reads its rows again after the reset");
	}

	// A principal holding no policy (on a connection of its own: a connection runs for one principal) runs under
	// another clock: the pin applies, and current_date follows its zone.
	duckdb::Connection plain(node.db);
	TagAsQuackSession(plain);
	auto dated = other_clock;
	dated.start = 1704139200000000; // 2024-01-01 20:00:00 UTC: 2024-01-02 in Asia/Tokyo and in Pacific/Kiritimati
	Install(plain, HandleFor("u-1", false, false, "stage", qod_test::StageDirectiveJson(kPolicyRun, {{22, 1}}, {}, dated)),
	        "a task without policies under another clock");
	auto date = ExpectOk(plain, "SELECT CAST(current_date AS VARCHAR), current_setting('TimeZone')",
	                     "current_date under another clock");
	Expect(date.rows.size() == 1 && date.rows[0][0] == "2024-01-02" && date.rows[0][1] == dated.time_zone,
	       "a task without policies reads current_date in its directive's zone");
}

} // namespace

int main() {
	Node node;
	StoreUnit(node.db);
	SenderCounts(node.db);

	duckdb::Connection user(node.db);
	TagAsQuackSession(user);
	duckdb::Connection system(node.db);
	TagAsQuackSession(system);
	duckdb::Connection superuser(node.db);
	TagAsQuackSession(superuser);

	auto rows = "SELECT i::BIGINT AS c0, 'v' || (i % 7)::VARCHAR AS c1, (i % 3)::BIGINT AS p FROM range(10000) t(i)";
	auto sent = Send(kRun, rows, "[4]");

	// Outside a stage task, nobody reaches either relation: a tenant user, a superuser, the system principal.
	Install(user, HandleFor("u-1"), "a tenant user");
	ExpectRefused(user, sent, "QoD: qod_exchange_send runs only in the stage task", "a tenant user's send");
	ExpectRefused(user, Input(kRun, 4, 0), "QoD: qod_input runs only in the stage task", "a tenant user's input");
	Install(superuser, HandleFor("root", true), "a superuser");
	ExpectRefused(superuser, sent, "QoD: qod_exchange_send runs only", "a superuser's send");
	ExpectRefused(superuser, Input(kRun, 4, 0), "QoD: qod_input runs only", "a superuser's input");
	Install(system, HandleFor("system", false, true), "the system principal");
	ExpectRefused(system, sent, "QoD: qod_exchange_send runs only", "the system principal's send");
	ExpectRefused(system, Input(kRun, 4, 0), "QoD: qod_input runs only", "the system principal's input");

	// A producer task: three partitions of exchange 4, one row of answer per partition.
	Install(user, HandleFor("u-1", false, false, "stage", Directive(kRun, {{4, 3}}, {})), "a producer");
	auto answer = ExpectOk(user, sent, "a producer task");
	Expect(answer.rows.size() == 3, "one answer per partition");
	int64_t total = 0;
	for (size_t p = 0; p < answer.rows.size(); p++) {
		// The rows stay in this node's store: nothing went on the wire.
		Expect(answer.rows[p][0] == "4" && answer.rows[p][1] == std::to_string(p) && answer.rows[p][3] == "true" &&
		           answer.rows[p][4] == "0",
		       "partition " + std::to_string(p) + "'s answer");
		total += std::stoll(answer.rows[p][2]);
	}
	Expect(total == 10000 && answer.rows[0][2] == "3334", "every row sent once, by its partition number");
	ExpectRefused(user, Send(kOtherRun, rows, "[4]"), "runs only in the stage task", "another run's send");
	ExpectRefused(user, Send(kRun, rows, "[5]"), "runs only in the stage task", "an exchange the directive omits");
	ExpectRefused(user, Input(kRun, 4, 0), "QoD: qod_input runs only", "a producer reads nothing");
	ExpectRefused(user,
	              Send(kRun, "SELECT i::BIGINT AS c0, 'x' AS c1, 3::BIGINT AS p FROM range(3) t(i)", "[4]"),
	              "partition number out of range", "a partition past the directive's count");

	// Two exchanges fed by one task (a CTE read in two distributions), and an empty input, which still
	// answers every partition.
	Install(user, HandleFor("u-1", false, false, "stage", Directive(kRun, {{6, 2}, {7, 1}}, {})), "a CTE producer");
	auto two = ExpectOk(user,
	                    Send(kRun, "SELECT i::BIGINT AS c0, 'w' AS c1, (i % 2)::BIGINT AS p, 0::BIGINT AS g "
	                               "FROM range(10) t(i)",
	                         "[6, 7]"),
	                    "a task feeding two exchanges");
	Expect(two.rows.size() == 3 && two.rows[0][2] == "5" && two.rows[1][2] == "5" && two.rows[2][0] == "7" &&
	           two.rows[2][2] == "10",
	       "each exchange gets every row, in its own partitions");
	Install(user, HandleFor("u-1", false, false, "stage", Directive(kRun, {{8, 2}}, {})), "an empty producer");
	auto empty = ExpectOk(user,
	                      Send(kRun, "SELECT i::BIGINT AS c0, 'w' AS c1, 0::BIGINT AS p FROM range(10) t(i) "
	                                 "WHERE i < 0",
	                           "[8]"),
	                      "a task sending nothing");
	Expect(empty.rows.size() == 2 && empty.rows[0][2] == "0" && empty.rows[1][2] == "0",
	       "an empty input answers every partition with no rows");

	// Consumer tasks: each reads its partition with the declared columns, counted by the directive.
	for (int64_t p = 0; p < 3; p++) {
		auto rows_sent = answer.rows[static_cast<size_t>(p)][2];
		Install(user,
		        HandleFor("u-1", false, false, "stage", Directive(kRun, {}, {{4, p, std::stoll(rows_sent)}})),
		        "a consumer");
		auto read = ExpectOk(user, Input(kRun, 4, p), "consumer " + std::to_string(p));
		Expect(read.rows.size() == 1 && read.rows[0][0] == rows_sent, "consumer " + std::to_string(p) + "'s rows");
		ExpectRefused(user, Input(kRun, 4, (p + 1) % 3), "QoD: qod_input runs only", "a partition not directed");
	}
	Install(user, HandleFor("u-1", false, false, "stage", Directive(kRun, {}, {{4, 0, 3333}})), "a short count");
	ExpectRefused(user, Input(kRun, 4, 0), "QoD: exchange_incomplete", "fewer rows directed than held");
	Install(user, HandleFor("u-1", false, false, "stage", Directive(kRun, {}, {{4, 0, 3335}})), "a long count");
	ExpectRefused(user, Input(kRun, 4, 0), "QoD: exchange_incomplete", "more rows directed than held");
	// Each sender is held to its own count (plan 4). This node sent partition 0's 3334 rows: a count that moves one of
	// them to another node keeps the sum and is refused, as is one that counts them under another node; a count
	// listing another node with 0 rows reads them.
	auto reading = [&](const std::vector<qod::StageSender> &senders, const std::string &what) {
		Install(user,
		        HandleFor("u-1", false, false, "stage", qod_test::StageDirectiveReading(kRun, {}, {{4, 0, senders}})),
		        what);
	};
	reading({{qod_test::kNode, 3333}, {kOtherNode, 1}}, "one sender short, another in excess");
	ExpectRefused(user, Input(kRun, 4, 0), "QoD: exchange_incomplete", "a right sum from the wrong senders");
	reading({{kOtherNode, 3334}}, "every row counted under another node");
	ExpectRefused(user, Input(kRun, 4, 0), "QoD: exchange_incomplete", "rows from a sender the directive omits");
	reading({{qod_test::kNode, 3334}, {kOtherNode, 0}}, "another node listed with none");
	auto counted = ExpectOk(user, Input(kRun, 4, 0), "each sender's count right");
	Expect(counted.rows.size() == 1 && counted.rows[0][0] == "3334", "each sender's count right reads the partition");
	// A sender whose rows arrived twice (its task ran twice) against another's that never arrived: the sum is right.
	Install(user, HandleFor("u-1", false, false, "stage", Directive(kTwiceRun, {{12, 1}}, {})), "a producer, twice");
	for (int time = 0; time < 2; time++) {
		ExpectOk(user, Send(kTwiceRun, "SELECT i::BIGINT AS c0, 'd' AS c1, 0::BIGINT AS p FROM range(5) t(i)", "[12]"),
		         "a producer's send, " + std::to_string(time + 1));
	}
	Install(user,
	        HandleFor("u-1", false, false, "stage",
	                  qod_test::StageDirectiveReading(kTwiceRun, {}, {{12, 0, {{qod_test::kNode, 5}, {kOtherNode, 5}}}})),
	        "a consumer of a sender's rows twice");
	ExpectRefused(user, Input(kTwiceRun, 12, 0), "QoD: exchange_incomplete", "a sender's rows twice");
	Install(user, HandleFor("u-1", false, false, "stage", Directive(kTwiceRun, {}, {{12, 0, 10}})),
	        "a consumer counting both sends");
	auto both = ExpectOk(user, Input(kTwiceRun, 12, 0), "a sender's two sends, counted");
	Expect(both.rows.size() == 1 && both.rows[0][0] == "10", "a sender's two sends read as counted");
	Install(user, HandleFor("u-1", false, false, "stage", Directive(kRun, {}, {{9, 0, 0}})), "an empty partition");
	auto none = ExpectOk(user, Input(kRun, 9, 0), "a partition nothing was sent to");
	Expect(none.rows.size() == 1 && none.rows[0][0] == "0", "a partition nothing was sent to reads empty");
	Install(user, HandleFor("u-1", false, false, "stage", Directive(kRun, {}, {{4, 1, 3333}})), "other columns");
	ExpectRefused(user,
	              "SELECT * FROM system.main.qod_input(" + Quoted(kRun) +
	                  ", 4, 1, CAST(NULL AS STRUCT(\"c0\" VARCHAR, \"c1\" VARCHAR)))",
	              "exchange_incomplete: the rows held differ in their columns", "declared columns the rows lack");

	PartitionLimits(user);

	// Statements prepared under one directive and executed under another, for every principal, each under a run of
	// its own: a run belongs to the principal of its first task on the node.
	struct Prepared {
		duckdb::Connection &con;
		std::string principal;
		bool superuser;
		bool system;
		std::string who;
		std::string run;
	};
	for (auto &prepared : std::vector<Prepared> {
	         {user, "u-1", false, false, "a tenant user", kPreparedRun},
	         {superuser, "root", true, false, "a superuser", "fedcba9876543210fedcba9876543211"},
	         {system, "system", false, true, "the system principal", "fedcba9876543210fedcba9876543212"}}) {
		Install(prepared.con,
		        HandleFor(prepared.principal, prepared.superuser, prepared.system, "stage",
		                  Directive(prepared.run, {{40, 3}}, {})),
		        prepared.who + ": the prepared statements' producer");
		ExpectOk(prepared.con,
		         Send(prepared.run, "SELECT i::BIGINT AS c0, 'x' AS c1, (i % 3)::BIGINT AS p FROM range(30) t(i)",
		              "[40]"),
		         prepared.who + ": the prepared statements' rows");
		PreparedUnderAnotherDirective(prepared.con, prepared.principal, prepared.superuser, prepared.system,
		                              prepared.who, prepared.run);
	}

	ParallelSends(node.db, superuser, user);

	// Every statement of a stage task runs under its directive's clock: now() at the facts call's instant, casts
	// under its TimeZone; the session's own settings come back once the statement ends.
	Install(superuser, HandleFor("root", true), "a superuser again");
	ExpectOk(superuser, "SET TimeZone = 'America/New_York'", "the session's own zone");
	auto clocked = qod_test::DefaultStageClock();
	clocked.start = 1700000000000000;
	clocked.time_zone = "Asia/Tokyo";
	auto clock_sql = "SELECT epoch_us(now()), CAST(CAST(TIMESTAMPTZ '2024-01-01 00:00:00+00' AS TIMESTAMP) AS VARCHAR)";
	Install(superuser, HandleFor("root", true, false, "stage", qod_test::StageDirectiveJson(kRun, {{10, 1}}, {}, clocked)),
	        "a stage task with a clock");
	auto pinned = ExpectOk(superuser, clock_sql, "a statement of a stage task");
	Expect(pinned.rows.size() == 1 && pinned.rows[0][0] == "1700000000000000" &&
	           pinned.rows[0][1] == "2024-01-01 09:00:00",
	       "a stage task reads its directive's instant and zone");
	auto again = ExpectOk(superuser, clock_sql, "a second statement of the stage task");
	Expect(again.rows.size() == 1 && again.rows[0][0] == "1700000000000000", "every statement of the task is pinned");
	Install(superuser, HandleFor("root", true), "a plain handle after the stage task");
	auto own = ExpectOk(superuser, clock_sql, "a statement after the stage task");
	Expect(own.rows.size() == 1 && own.rows[0][0] != "1700000000000000" && own.rows[0][1] == "2023-12-31 19:00:00",
	       "the session's own clock and zone come back");
	auto unknown = qod_test::DefaultStageClock();
	unknown.time_zone = "Not/AZone";
	ExpectRefused(superuser,
	              qod_test::Prelude(HandleFor("root", true, false, "stage",
	                                          qod_test::StageDirectiveJson(kRun, {{10, 1}}, {}, unknown))),
	              "its stage clock cannot be set", "a clock whose zone does not exist");
	ExpectRefused(superuser, "SELECT 1", "verified principal", "nothing runs after a refused clock");

	// Every statement of a stage task compares strings under no default collation, whatever the node's GLOBAL one or
	// the session's: the facts call refused every statement that reads a string under the caller's, so a worker's own
	// would collate a DISTINCT the caller's plan did not.
	Install(superuser, HandleFor("root", true), "a superuser for the collation");
	auto distinct_sql = "SELECT DISTINCT s FROM (VALUES ('abc'), ('ABC')) AS v(s) ORDER BY s";
	ExpectOk(superuser, "SET GLOBAL default_collation = 'nocase'", "a node-wide default collation");
	auto global = ExpectOk(superuser, distinct_sql, "a DISTINCT under the node's default collation");
	Expect(global.rows.size() == 1, "outside a stage task the node's default collation applies: 1 row");
	Install(superuser, HandleFor("root", true, false, "stage", Directive(kRun, {{10, 1}}, {})), "a stage task");
	auto staged = ExpectOk(superuser, distinct_sql, "a DISTINCT in a stage task");
	Expect(staged.rows.size() == 2, "a stage task compares strings under no default collation: 2 rows, got " +
	                                    std::to_string(staged.rows.size()));
	Install(superuser, HandleFor("root", true), "a plain handle after the stage task");
	auto global_after = ExpectOk(superuser, distinct_sql, "a DISTINCT after the stage task");
	Expect(global_after.rows.size() == 1, "the node's default collation applies again after the task: 1 row");
	ExpectOk(superuser, "SET GLOBAL default_collation = ''", "the node's default collation reset");

	// The session's own default collation, set outside the task with the node's at '': pinned empty for the task's
	// statements, and the session's own again once they end (SettingsPin gives the session's value back). A bare SET
	// of default_collation is GLOBAL in DuckDB 2.0.1 (DefaultCollationSetting::Scope is GLOBAL_DEFAULT): SESSION here.
	ExpectOk(superuser, "SET SESSION default_collation = 'nocase'", "a session's own default collation");
	auto session_plain = ExpectOk(superuser, distinct_sql, "a DISTINCT under the session's own default collation");
	Expect(session_plain.rows.size() == 1, "outside a stage task the session's default collation applies: 1 row");
	Install(superuser, HandleFor("root", true, false, "stage", Directive(kRun, {{10, 1}}, {})),
	        "a stage task over the session's collation");
	auto session_staged = ExpectOk(superuser, distinct_sql, "a DISTINCT in a stage task, the session's own set");
	Expect(session_staged.rows.size() == 2, "the session's own default collation is pinned empty too: 2 rows, got " +
	                                            std::to_string(session_staged.rows.size()));
	Install(superuser, HandleFor("root", true), "a plain handle after the stage task over the session's collation");
	auto session_own = ExpectOk(superuser, distinct_sql, "a DISTINCT after the stage task");
	Expect(session_own.rows.size() == 1, "the session's own default collation comes back after the task: 1 row, got " +
	                                         std::to_string(session_own.rows.size()));
	ExpectOk(superuser, "RESET SESSION default_collation", "the session's own default collation reset");

	StageSettingsPinned(node.db, superuser);

	PolicyHolders(node);

	// The writer's checks bind task statements with no directive; they never run.
	Install(system, HandleFor("system", false, true), "the system principal again");
	{
		qod::StageCheck check(*system.context);
		auto prepared = system.Prepare(Input(kRun, 4, 0));
		Expect(!prepared->HasError(), "a StageCheck binds qod_input without a directive");
		auto prepared_send = system.Prepare(sent);
		Expect(!prepared_send->HasError(), "a StageCheck binds qod_exchange_send without a directive");
	}
	ExpectRefused(system, Input(kRun, 4, 0), "QoD: qod_input runs only", "after the check, the rule again");

	if (failures != 0) {
		std::cerr << failures << " failure(s)" << std::endl;
		return 1;
	}
	std::cout << "stage_functions_engine: all passed" << std::endl;
	return 0;
}
