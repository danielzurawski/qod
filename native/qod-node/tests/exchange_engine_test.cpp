// The exchange's receiving side and its row codec in one process (every platform, no Flight): DuckDB rows
// through Arrow and back (exchange_codec.hpp), hash() pinned per key type (tests/golden/exchange-hash-v1.txt, the
// file this test takes as its argument), qod_exchange_open and qod_exchange_close (the system principal's calls), a
// task's send to its own node through the credential check, every refusal of a stream, each sender of a partition
// held to its own count, a partition that takes nothing once read, a run held by its first principal, closed runs,
// expiry, a prepared send bound again under another directive's receivers, a send to another node on a node with no
// exchange transport, how often a sending thread streams (over a transport that records each stream), and what
// qod_authz_stats() says the node holds for runs, nothing once every run is closed. Built with -DQOD_NODE_TESTS=ON.

#include "exchange_codec.hpp"
#include "exchange_tokens.hpp"
#include "stage_functions.hpp"
#include "stage_harness.hpp"

#include "duckdb/common/types/column/column_data_collection.hpp"

#include <fstream>
#include <functional>
#include <map>
#include <mutex>
#include <set>
#include <string>
#include <vector>

using namespace stage_test;

namespace {

const std::string kNodeA = "quack--acme--db--bi--1";
const std::string kKeyA(32, '\x41');
const std::string kRun = "0123456789abcdef0123456789abcdef";
const std::string kOtherRun = "fedcba9876543210fedcba9876543210";
//! Runs of their own: a closed or expired run takes nothing more, and a run belongs to its first principal.
const std::string kLateRun = "00000000000000000000000000000001";
const std::string kPlainRun = "00000000000000000000000000000002";
const std::string kPreparedRun = "00000000000000000000000000000003";
const std::string kFlushRun = "00000000000000000000000000000004";
const std::string kSendersRun = "00000000000000000000000000000005";
const std::string kCodecRun = "00000000000000000000000000000006";
const std::string kOtherNode = "quack--acme--db--bi--2";

std::string HandleOn(const std::string &principal_id, bool superuser = false, bool system = false,
                     const std::string &task = "", const std::string &stage = "") {
	qod_test::MintSpec spec;
	spec.principal_id = principal_id;
	spec.exp = now_ms + 60000;
	spec.superuser = superuser;
	spec.system = system;
	spec.task = task;
	spec.stage = stage;
	spec.node = kNodeA;
	spec.key = kKeyA;
	return qod_test::MintWith(spec);
}

std::string OpenText(const std::string &run, int64_t expires, const std::vector<qod::ExchangeOpening> &exchanges,
                     const std::string &node = kNodeA, const std::string &key = kKeyA) {
	qod::OpenDirective open;
	open.node = node;
	open.run = run;
	open.expires = expires;
	open.exchanges = exchanges;
	return qod::SignOpenDirective(open, key);
}

std::string CredentialText(const std::string &run, int64_t exchange, const std::vector<int64_t> &partitions,
                           const std::string &sender = kNodeA, const std::string &key = kKeyA,
                           int64_t expires = 0) {
	qod::ExchangeCredential credential;
	credential.node = kNodeA;
	credential.sender = sender;
	credential.run = run;
	credential.exchange = exchange;
	credential.partitions = partitions;
	credential.expires = expires == 0 ? now_ms + 300000 : expires;
	return qod::SignExchangeCredential(credential, key);
}

qod::StageTarget Target(const std::string &node, const std::vector<int64_t> &partitions,
                        const std::string &credential, const std::string &address = "127.0.0.1:9") {
	qod::StageTarget target;
	target.node = node;
	target.address = address;
	target.partitions = partitions;
	target.credential = credential;
	return target;
}

std::string Producer(const std::string &run, int64_t exchange, int64_t partitions,
                     const std::vector<qod::StageTarget> &to, const std::string &principal_id = "u-1",
                     const std::string &compression = "lz4") {
	qod::StageSend send;
	send.exchange = exchange;
	send.partitions = partitions;
	send.targets = to;
	return HandleOn(principal_id, false, false, "stage",
	                qod_test::StageDirectiveWithTargets(run, {send}, {}, qod_test::DefaultStageClock(), compression));
}

//! A consumer of partition `partition` of `exchange`, counting each sender's rows as `senders` says.
std::string ConsumerOf(const std::string &run, int64_t exchange, int64_t partition,
                       const std::vector<qod::StageSender> &senders, const std::string &principal_id = "u-1") {
	return HandleOn(principal_id, false, false, "stage",
	                qod_test::StageDirectiveReading(run, {}, {{exchange, partition, senders}}));
}

//! A consumer of a partition that this node alone sent `rows` to.
std::string Consumer(const std::string &run, int64_t exchange, int64_t partition, int64_t rows,
                     const std::string &principal_id = "u-1") {
	return ConsumerOf(run, exchange, partition, {{kNodeA, rows}}, principal_id);
}

std::string Send(const std::string &run, int64_t exchange, int64_t partitions, int64_t rows) {
	return "SELECT exchange, \"partition\", sum(rows)::BIGINT, sum(wire)::BIGINT FROM "
	       "system.main.qod_exchange_send((SELECT i::BIGINT AS "
	       "c0, 'v' || i::VARCHAR AS c1, (i % " +
	       std::to_string(partitions) + ")::BIGINT AS p FROM range(" + std::to_string(rows) + ") t(i)), " +
	       Quoted(run) + ", [" + std::to_string(exchange) + "]) GROUP BY ALL ORDER BY ALL";
}

std::string Input(const std::string &run, int64_t exchange, int64_t partition) {
	return "SELECT count(*), sum(c0) FROM system.main.qod_input(" + Quoted(run) + ", " + std::to_string(exchange) +
	       ", " + std::to_string(partition) + ", CAST(NULL AS STRUCT(\"c0\" BIGINT, \"c1\" VARCHAR)))";
}

std::string Open(const std::string &text) {
	return "SELECT * FROM system.main.qod_exchange_open(" + Quoted(text) + ")";
}

std::string Close(const std::string &run) {
	return "SELECT * FROM system.main.qod_exchange_close(" + Quoted(run) + ")";
}

//! What qod_authz_stats() says the node holds for distributed runs, "<runs> <partitions>", as the system principal
//! reads it on `con`.
std::string Held(duckdb::Connection &con) {
	auto held = Run(con, "SELECT exchange_runs, exchange_partitions FROM system.main.qod_authz_stats()");
	if (!held.error.empty()) {
		return held.error;
	}
	return held.rows.size() == 1 ? held.rows[0][0] + " " + held.rows[0][1] : "no row";
}

//! The expected hash() of each key in `path`: lines "<UBIGINT>\t<SQL expression>", '#' lines and blank ones left out.
std::vector<std::pair<std::string, std::string>> ReadHashGolden(const std::string &path) {
	std::vector<std::pair<std::string, std::string>> cases;
	std::ifstream in(path);
	std::string line;
	while (std::getline(in, line)) {
		if (line.empty() || line[0] == '#') {
			continue;
		}
		auto tab = line.find('\t');
		if (tab == std::string::npos) {
			Expect(false, "a golden hash line without its tab: " + line);
			continue;
		}
		cases.emplace_back(line.substr(0, tab), line.substr(tab + 1));
	}
	return cases;
}

//! Records every stream a sender hands it, per partition, and the codecs it was asked to compress them with, and
//! acknowledges it, saying it put one byte on the wire per row.
class RecordingTransport : public qod::ExchangeTransport {
public:
	int64_t Send(duckdb::ClientContext &, const std::string &, const std::string &, int64_t partition,
	             duckdb::ColumnDataCollection &rows, qod::ExchangeCodec codec) override {
		std::lock_guard<std::mutex> lock(mutex_);
		streams_[partition].push_back(static_cast<int64_t>(rows.Count()));
		codecs_.insert(codec);
		return static_cast<int64_t>(rows.Count());
	}
	std::map<int64_t, std::vector<int64_t>> Streams() {
		std::lock_guard<std::mutex> lock(mutex_);
		return streams_;
	}
	std::set<qod::ExchangeCodec> Codecs() {
		std::lock_guard<std::mutex> lock(mutex_);
		return codecs_;
	}

private:
	std::mutex mutex_;
	std::map<int64_t, std::vector<int64_t>> streams_;
	std::set<qod::ExchangeCodec> codecs_;
};

//! Fails every stream with the exception `Throw` makes.
class ThrowingTransport : public qod::ExchangeTransport {
public:
	std::function<void()> Throw;
	int64_t Send(duckdb::ClientContext &, const std::string &, const std::string &, int64_t,
	             duckdb::ColumnDataCollection &, qod::ExchangeCodec) override {
		Throw();
		throw std::logic_error("Throw returned");
	}
};

//! Rows of `sql` through ArrowRowWriter and ArrowRowReader: whether every value comes back as it went.
void RoundTrip(duckdb::Connection &con, const std::string &sql, const std::string &what) {
	auto result = con.Query(sql);
	if (result->HasError()) {
		Expect(false, what + ": " + result->GetError());
		return;
	}
	auto &context = *con.context;
	auto types = result->GetTypes();
	duckdb::ColumnDataCollection sent(duckdb::Allocator::DefaultAllocator(), types);
	while (auto chunk = result->Fetch()) {
		if (chunk->size() == 0) {
			break;
		}
		sent.Append(*chunk);
	}
	qod::ArrowRowWriter writer(context, types);
	ArrowSchema schema;
	writer.Schema(schema);
	qod::ArrowRowReader reader(context, schema);
	schema.release(&schema);
	Expect(reader.Types() == types, what + ": the columns come back as their types");
	if (reader.Types() != types) {
		return;
	}
	duckdb::ColumnDataCollection received(duckdb::Allocator::DefaultAllocator(), types);
	for (auto &chunk : sent.Chunks()) {
		ArrowArray array;
		writer.Rows(chunk, array);
		reader.Append(array, received);
	}
	Expect(received.Count() == sent.Count(), what + ": every row comes back");
	bool equal = received.Count() == sent.Count();
	for (duckdb::idx_t row = 0; equal && row < sent.Count(); row++) {
		for (duckdb::idx_t column = 0; column < types.size(); column++) {
			auto a = sent.GetValue(column, row);
			auto b = received.GetValue(column, row);
			if (!duckdb::Value::NotDistinctFrom(a, b)) {
				Expect(false, what + ": row " + std::to_string(row) + " column " + std::to_string(column) + ": " +
				                  a.ToString() + " came back as " + b.ToString());
				equal = false;
				break;
			}
		}
	}
}

//! An unsupported interval must end the send before an Arrow batch is produced.
void ExpectIntervalRefusal(duckdb::Connection &con, const std::string &expression) {
	auto result = con.Query("SELECT " + expression + " FROM (SELECT to_microseconds(i::BIGINT) AS v FROM "
	                        "(VALUES (NULL), (1), (9223372036854776), (-9223372036854776)) t(i))");
	if (result->HasError()) {
		Expect(false, expression + ": " + result->GetError());
		return;
	}
	qod::ArrowRowWriter writer(*con.context, result->GetTypes());
	auto chunk = result->Fetch();
	ArrowArray array {};
	bool refused = false;
	try {
		writer.Rows(*chunk, array);
	} catch (const duckdb::OutOfRangeException &error) {
		refused = duckdb::ErrorData(error).RawMessage().find("INTERVAL") != std::string::npos;
	}
	Expect(refused && !array.release, expression + ": refuses an interval outside Arrow's nanosecond range");
	if (array.release) {
		array.release(&array);
	}
}

} // namespace

int main(int argc, char **argv) {
	Node node(kNodeA, kKeyA);
	auto &exchange = *node.exchange;

	// ---- the row codec: every value of the types the engine's stages carry comes back as itself.
	duckdb::Connection plain(node.db);
	RoundTrip(plain,
	          "SELECT (i % 100)::TINYINT AS a, i::SMALLINT AS b, i::INTEGER AS c, i::BIGINT AS d, "
	          "i::HUGEINT * 10000000000000000000 AS e, (abs(i) % 200)::UTINYINT AS f, abs(i)::USMALLINT AS g, "
	          "abs(i)::UINTEGER AS h, abs(i)::UBIGINT AS j, abs(i)::UHUGEINT * 100000000000000000000 AS k, "
	          "(i / 7)::DOUBLE AS l, (i / 7)::FLOAT AS m, (i / 7)::DECIMAL(9, 2) AS n, (i / 7)::DECIMAL(18, 4) AS o, "
	          "(i / 7)::DECIMAL(38, 10) AS q, i % 2 = 0 AS r FROM range(-3000, 3000) t(i)",
	          "numbers");
	RoundTrip(plain,
	          "SELECT CASE WHEN i % 5 = 0 THEN NULL ELSE 'v' || i::VARCHAR || repeat('x', (i % 40)::INTEGER) END AS a, "
	          "('\\x00' || i::VARCHAR)::BLOB AS b, gen_random_uuid() AS c, "
	          "uuid_extract_version(gen_random_uuid())::BIGINT AS d FROM range(3000) t(i)",
	          "text, blobs and uuids");
	RoundTrip(plain,
	          "SELECT DATE '2024-01-01' + i::INTEGER AS a, TIMESTAMP '2024-01-01' + INTERVAL (i) MINUTE AS b, "
	          "TIMESTAMPTZ '2024-01-01 00:00:00+00' + INTERVAL (i) SECOND AS c, TIME '00:00:00' + INTERVAL (i) "
	          "SECOND AS d, INTERVAL (i) DAY + INTERVAL (i % 13) MONTH AS e, TIMESTAMP_NS '2024-01-01' AS f, "
	          "TIMESTAMP_MS '2024-01-01' AS g, TIMESTAMP_S '2024-01-01' AS h, TIMETZ '01:02:03+04' AS j "
	          "FROM range(3000) t(i)",
	          "dates and times");
	RoundTrip(plain,
	          "SELECT v, {'items': [NULL, v]} FROM (SELECT to_months(2) + to_days(3) + "
	          "to_microseconds(i::BIGINT) AS v FROM (VALUES (NULL), (9223372036854775), (-9223372036854775)) t(i))",
	          "intervals at the Arrow nanosecond limits");
	for (auto expression : {"v", "CASE WHEN v < INTERVAL '0' THEN v END", "[v]",
	                        "{'items': [v, NULL]}", "[v, NULL]::INTERVAL[2]", "map(['k'], [v])",
	                        "union_value(span := v)"}) {
		ExpectIntervalRefusal(plain, expression);
	}
	RoundTrip(plain,
	          "SELECT [i, i + 1, NULL] AS a, {'x': i, 'y': 'w' || i::VARCHAR} AS b, MAP {'k': i} AS c, "
	          "[[i], []] AS d, [i, i]::INTEGER[2] AS e FROM range(3000) t(i)",
	          "nested values");
	duckdb::ClientContext &context = *plain.context;
	Expect(qod::ExchangeCarries(context, duckdb::LogicalType::BIGINT), "BIGINT is carried");
	Expect(qod::ExchangeCarries(context, duckdb::LogicalType::UUID), "UUID is carried");
	Expect(qod::ExchangeCarries(context, duckdb::LogicalType::HUGEINT), "HUGEINT is carried");
	duckdb::Vector labels(duckdb::LogicalType::VARCHAR, 2);
	labels.SetValue(0, duckdb::Value("a"));
	labels.SetValue(1, duckdb::Value("b"));
	Expect(!qod::ExchangeCarries(context, duckdb::LogicalType::ENUM(labels, 2)),
	       "an ENUM is not carried: it would come back as VARCHAR");
	for (auto sql : {"SELECT 1::BIT", "SELECT 1::BIGNUM", "SELECT 1::VARIANT", "SELECT '{}'::JSON",
	                 "SELECT union_value(k := 1)", "SELECT TIME_NS '01:02:03'", "SELECT 'POINT(1 2)'::GEOMETRY",
	                 "SELECT INTERVAL 1 DAY", "SELECT TIMETZ '01:02:03+04'"}) {
		auto probe = plain.Query(sql);
		Expect(!probe->HasError() && qod::ExchangeCarries(context, probe->GetTypes()[0]),
		       std::string(sql) + ": its type is carried");
	}

	// ---- hash() of every key type an exchange hashes on, pinned: every node of a run, whatever its CPU or OS, puts
	// a key in the same partition (stage_sql.cpp partitions on hash(CAST(<key> AS <type>), ...) % partitions).
	if (argc < 2) {
		Expect(false, "no golden file: run exchange_engine_test with tests/golden/exchange-hash-v1.txt");
	} else {
		auto cases = ReadHashGolden(argv[1]);
		Expect(cases.size() >= 40, "the golden file holds its cases");
		for (auto &c : cases) {
			auto hashed = Run(plain, "SELECT CAST(hash(" + c.second + ") AS VARCHAR)");
			auto got = !hashed.error.empty() ? hashed.error : hashed.rows.size() == 1 ? hashed.rows[0][0] : "no row";
			Expect(got == c.first, "hash(" + c.second + "): expected " + c.first + ", got " + got);
		}
	}

	duckdb::Connection user(node.db);
	TagAsQuackSession(user);
	duckdb::Connection system(node.db);
	TagAsQuackSession(system);
	duckdb::Connection superuser(node.db);
	TagAsQuackSession(superuser);

	// ---- qod_exchange_open: the system principal's only; the work happens when the statement runs.
	auto open_text = OpenText(kRun, now_ms + 120000, {{1, {0, 1}, {kNodeA}}, {2, {0}, {kNodeA}}});
	Install(user, HandleOn("u-1"), "a tenant user");
	ExpectRefused(user, Open(open_text), "QoD: function qod_exchange_open is internal", "a tenant user's open");
	ExpectRefused(user, Close(kRun), "QoD: function qod_exchange_close is internal", "a tenant user's close");
	Install(superuser, HandleOn("root", true), "a superuser");
	ExpectRefused(superuser, Open(open_text), "QoD: function qod_exchange_open is internal", "a superuser's open");
	ExpectRefused(superuser, Close(kRun), "QoD: function qod_exchange_close is internal", "a superuser's close");
	Install(system, HandleOn("system", false, true), "the system principal");
	Expect(Held(system) == "0 0", "a node that took part in no run holds none: " + Held(system));
	{
		auto prepared = system.Prepare(Open(open_text));
		Expect(!prepared->HasError(), "an open prepares");
	}
	Expect(!exchange.Store().IsOpen(kRun, now_ms), "an open that only prepared opens nothing");
	auto opened = ExpectOk(system, Open(open_text), "the system principal's open");
	Expect(opened.rows.size() == 1 && opened.rows[0][0] == kRun && opened.rows[0][1] == "2",
	       "an open answers its run and how many exchanges it has open");
	Expect(Held(system) == "1 0", "an open run is held, with no partition yet: " + Held(system));
	ExpectOk(system, Open(open_text), "the same open again");
	ExpectRefused(system, Open(OpenText(kRun, now_ms + 120000, {{1, {0}, {kNodeA}}})),
	              "QoD: exchange open refused: QoD: exchange 1 of this run is open with other partitions or senders",
	              "an open naming other partitions for an open exchange");
	auto widened = ExpectOk(system, Open(OpenText(kRun, now_ms + 120000, {{3, {0}, {kNodeA}}})), "an added exchange");
	Expect(widened.rows.size() == 1 && widened.rows[0][1] == "3", "an open adds its new exchanges to the run");
	ExpectRefused(system, Open(open_text + "0"), "QoD: exchange open refused: bad exchange token: malformed MAC",
	              "a tampered directive");
	ExpectRefused(system, Open(OpenText(kRun, now_ms + 120000, {{1, {0, 1}, {kNodeA}}}, "quack--acme--db--bi--2")),
	              "QoD: exchange open refused: bad exchange token: for another node", "a directive for another node");
	ExpectRefused(system, Open(OpenText(kRun, now_ms + 120000, {{1, {0, 1}, {kNodeA}}}, kNodeA, qod_test::kKey)),
	              "QoD: exchange open refused: bad exchange token: MAC does not verify", "another node's key");

	// ---- a task sending to its own node: through the credential, into the open run.
	auto self_target = Target(kNodeA, {0, 1}, CredentialText(kRun, 1, {0, 1}));
	Install(user, Producer(kRun, 1, 2, {self_target}), "a producer sending to its own node");
	auto sent = ExpectOk(user, Send(kRun, 1, 2, 1000), "a send to its own node");
	Expect(sent.rows.size() == 2 && sent.rows[0][2] == "500" && sent.rows[1][2] == "500",
	       "the send answers each partition's rows");
	Expect(sent.rows.size() == 2 && sent.rows[0][3] == "0" && sent.rows[1][3] == "0",
	       "rows a node delivers to itself put nothing on the wire");
	Expect(Held(system) == "1 2", "the run holds the two partitions its send filled: " + Held(system));
	auto send_failed = std::string(qod::kExchangeSendFailed) + ": " + kNodeA + ": QoD: exchange credential refused: ";
	Install(user,
	        Producer(kRun, 1, 2, {Target(kNodeA, {0, 1}, CredentialText(kRun, 1, {0, 1}, kNodeA, qod_test::kKey))}),
	        "a credential under another key");
	ExpectRefused(user, Send(kRun, 1, 2, 10), send_failed + "bad exchange token: MAC does not verify",
	              "a credential under another node's key");
	Install(user,
	        Producer(kRun, 1, 2, {Target(kNodeA, {0, 1}, CredentialText(kRun, 1, {0, 1}, "quack--acme--db--bi--7"))}),
	        "another sender's credential");
	ExpectRefused(user, Send(kRun, 1, 2, 10), send_failed + "the sender is not one this exchange expects",
	              "a sender the exchange does not expect");
	Install(user, Producer(kOtherRun, 1, 2, {Target(kNodeA, {0, 1}, CredentialText(kOtherRun, 1, {0, 1}))}),
	        "a run never opened");
	ExpectRefused(user, Send(kOtherRun, 1, 2, 10), send_failed + "the run is not open on this node",
	              "a run this node did not open");
	Install(user, Producer(kRun, 4, 1, {Target(kNodeA, {0}, CredentialText(kRun, 4, {0}))}), "an exchange never opened");
	ExpectRefused(user, Send(kRun, 4, 1, 10), send_failed + "the exchange is not open on this node",
	              "an exchange the run did not open");
	Install(user, Producer(kRun, 3, 1, {Target(kNodeA, {0}, CredentialText(kRun, 3, {0}, kNodeA, kKeyA, now_ms + 1))}),
	        "a credential about to expire");
	now_ms += 2;
	ExpectRefused(user, Send(kRun, 3, 1, 10), send_failed + "bad exchange token: expired", "an expired credential");
	now_ms -= 2;
	Expect(exchange.Store().Rows(kRun, 1, 0) == 500 && exchange.Store().Rows(kRun, 1, 1) == 500,
	       "a refused stream appends nothing");
	// A task refused on one partition may have delivered another: its run fails, and the count catches it.
	Install(user, Producer(kRun, 1, 2, {Target(kNodeA, {0, 1}, CredentialText(kRun, 1, {0}))}),
	        "a credential naming one partition");
	ExpectRefused(user, Send(kRun, 1, 2, 10), send_failed + "it does not name the partition",
	              "a partition the credential does not name");
	Install(user, Consumer(kRun, 1, 0, 500), "a consumer after a partly refused task");
	ExpectRefused(user, Input(kRun, 1, 0), qod::kExchangeIncomplete, "rows a failed task delivered");
	Install(user, Consumer(kRun, 1, 1, 500), "a consumer");
	auto read = ExpectOk(user, Input(kRun, 1, 1), "a consumer of partition 1");
	Expect(read.rows.size() == 1 && read.rows[0][0] == "500", "a partition holds what was sent to it");

	// ---- each sender of a partition is held to its own count: this node's task sends 30 rows to partition 0 and
	// another node's stream 20 (each counted under its credential's sender), and that node's stream of 20 rows
	// arrives twice in partition 1. A count that moves a row from one sender to the other keeps the sum and is
	// refused, as are rows from a sender the count leaves out and a stream counted once that arrived twice.
	ExpectOk(system, Open(OpenText(kSendersRun, now_ms + 120000, {{1, {0, 1}, {kNodeA, kOtherNode}}})),
	         "a run two nodes send to");
	Install(user, Producer(kSendersRun, 1, 1, {Target(kNodeA, {0}, CredentialText(kSendersRun, 1, {0}))}),
	        "this node's producer");
	ExpectOk(user, Send(kSendersRun, 1, 1, 30), "this node's 30 rows");
	auto stream_from_other = [&](int64_t partition) {
		duckdb::vector<duckdb::LogicalType> types {duckdb::LogicalType::BIGINT, duckdb::LogicalType::VARCHAR};
		duckdb::ColumnDataCollection rows(exchange.Store().Allocator(kSendersRun, 1, partition), types);
		duckdb::DataChunk chunk;
		chunk.Initialize(duckdb::Allocator::DefaultAllocator(), types);
		for (int64_t i = 0; i < 20; i++) {
			chunk.data[0].Append(duckdb::Value::BIGINT(i));
			chunk.data[1].Append(duckdb::Value("o"));
		}
		chunk.CheckCardinality(20);
		rows.Append(chunk);
		auto credential = exchange.Admit(CredentialText(kSendersRun, 1, {0, 1}, kOtherNode), partition);
		exchange.Deliver(credential, partition, rows);
	};
	stream_from_other(0);
	stream_from_other(1);
	stream_from_other(1);
	Install(user, ConsumerOf(kSendersRun, 1, 0, {{kNodeA, 29}, {kOtherNode, 21}}), "one short, the other over");
	ExpectRefused(user, Input(kSendersRun, 1, 0), qod::kExchangeIncomplete, "a right sum from the wrong senders");
	Install(user, ConsumerOf(kSendersRun, 1, 0, {{kNodeA, 50}}), "every row counted under this node");
	ExpectRefused(user, Input(kSendersRun, 1, 0), qod::kExchangeIncomplete, "rows from a sender the count omits");
	Install(user, ConsumerOf(kSendersRun, 1, 0, {{kNodeA, 30}, {kOtherNode, 20}}), "each sender's own count");
	auto two = ExpectOk(user, Input(kSendersRun, 1, 0), "a partition two nodes sent to");
	Expect(two.rows.size() == 1 && two.rows[0][0] == "50", "a partition two nodes sent to reads every row");
	Install(user, ConsumerOf(kSendersRun, 1, 1, {{kNodeA, 20}, {kOtherNode, 20}}), "a stream counted once");
	ExpectRefused(user, Input(kSendersRun, 1, 1), qod::kExchangeIncomplete, "a stream that arrived twice");
	Install(user, ConsumerOf(kSendersRun, 1, 1, {{kOtherNode, 40}}), "both streams counted");
	auto twice = ExpectOk(user, Input(kSendersRun, 1, 1), "a partition one node streamed to twice");
	Expect(twice.rows.size() == 1 && twice.rows[0][0] == "40", "both streams read as counted");

	// ---- a partition a consumer read takes no more rows: a stream into it is refused, and what the reader holds
	// does not change (the consumer of partition 0 above was refused, but it read the partition all the same).
	Install(user, Producer(kRun, 1, 2, {self_target}), "a producer after the reads");
	ExpectRefused(user, Send(kRun, 1, 2, 10), send_failed + "the partition was already read",
	              "a stream into a partition already read");
	Install(user, Consumer(kRun, 1, 1, 500), "the consumer again");
	auto unchanged = ExpectOk(user, Input(kRun, 1, 1), "the consumer of partition 1 again");
	Expect(unchanged.rows.size() == 1 && unchanged.rows[0][0] == "500" &&
	           exchange.Store().Rows(kRun, 1, 0) == 505 && exchange.Store().Rows(kRun, 1, 1) == 500,
	       "a partition read holds what it held when read");

	// ---- a run belongs to the principal of its first task on this node: another principal's task naming it is
	// refused, as one whose directive does not name the run, superusers included (each on a connection of its own:
	// a connection runs for one principal).
	duckdb::Connection stranger(node.db);
	TagAsQuackSession(stranger);
	Install(stranger, Producer(kRun, 1, 2, {self_target}, "u-2"), "another principal's producer");
	ExpectRefused(stranger, Send(kRun, 1, 2, 10), "QoD: qod_exchange_send runs only in the stage task",
	              "another principal's send into the run");
	Install(stranger, Consumer(kRun, 1, 1, 500, "u-2"), "another principal's consumer");
	ExpectRefused(stranger, Input(kRun, 1, 1), "QoD: qod_input runs only in the stage task",
	              "another principal's read of the run");
	Install(superuser, HandleOn("root", true, false, "stage", qod_test::StageDirectiveJson(kRun, {}, {{1, 1, 500}})),
	        "a superuser's consumer");
	ExpectRefused(superuser, Input(kRun, 1, 1), "QoD: qod_input runs only in the stage task",
	              "a superuser's read of another principal's run");

	// ---- a send to another node needs the node's exchange transport.
	auto unchecked = "x." + std::string(64, '0');
	Install(user, Producer(kRun, 1, 2, {Target("quack--acme--db--bi--2", {0, 1}, unchecked)}),
	        "a producer sending to another node");
	ExpectRefused(user, Send(kRun, 1, 2, 10), qod::kNoExchange, "a send to another node with no transport");

	// ---- a statement prepared under one directive binds again under the directive it runs under: it sends to that
	// directive's receivers, with its credentials.
	ExpectOk(system, Open(OpenText(kPreparedRun, now_ms + 120000, {{1, {0, 1}, {kNodeA}}})),
	         "a run for a prepared send");
	auto good = Target(kNodeA, {0, 1}, CredentialText(kPreparedRun, 1, {0, 1}));
	Install(user, Producer(kPreparedRun, 1, 2, {good}), "a producer preparing its send");
	auto prepared_send = user.Prepare(Send(kPreparedRun, 1, 2, 10));
	Expect(!prepared_send->HasError(), "a send prepares under its directive: " + prepared_send->GetError());
	if (!prepared_send->HasError()) {
		Install(user,
		        Producer(kPreparedRun, 1, 2,
		                 {Target(kNodeA, {0, 1}, CredentialText(kPreparedRun, 1, {0, 1}, "quack--acme--db--bi--7"))}),
		        "a directive whose credential names another sender");
		auto other = prepared_send->Execute();
		Expect(other->HasError() &&
		           other->GetError().find(send_failed + "the sender is not one this exchange expects") !=
		               std::string::npos,
		       "the prepared send runs with the credential of the directive it runs under: " +
		           (other->HasError() ? other->GetError() : std::string("no error")));
		Install(user, Producer(kPreparedRun, 1, 2, {good}), "the producer's own directive again");
		auto own = prepared_send->Execute();
		Expect(!own->HasError(), "the prepared send under its own directive: " +
		                             (own->HasError() ? own->GetError() : std::string()));
	}
	Expect(exchange.Store().Rows(kPreparedRun, 1, 0) == 5 && exchange.Store().Rows(kPreparedRun, 1, 1) == 5,
	       "the prepared send delivered once, under the directive it ran under");

	// ---- qod_exchange_close drops the run's rows and keeps it closed: no task, stream or open takes it again.
	auto closed = ExpectOk(system, Close(kRun), "the system principal's close");
	Expect(closed.rows.size() == 1 && closed.rows[0][0] == kRun && closed.rows[0][1] == "2",
	       "a close answers how many partitions it dropped");
	Expect(!exchange.Store().IsOpen(kRun, now_ms) && exchange.Store().IsClosed(kRun),
	       "a closed run is no longer open, and is closed");
	Install(user, Consumer(kRun, 1, 0, 500), "a consumer after the close");
	ExpectRefused(user, Input(kRun, 1, 0), "QoD: qod_input runs only in the stage task", "a closed run's partition");
	auto again = ExpectOk(system, Close(kRun), "a second close");
	Expect(again.rows.size() == 1 && again.rows[0][1] == "0", "closing a closed run drops nothing");
	Install(user, Producer(kRun, 1, 2, {self_target}), "a producer after the close");
	ExpectRefused(user, Send(kRun, 1, 2, 10), "QoD: qod_exchange_send runs only in the stage task",
	              "a task naming a closed run");
	ExpectRefused(system, Open(OpenText(kRun, now_ms + 120000, {{1, {0, 1}, {kNodeA}}})),
	              "QoD: exchange open refused: QoD: this run was closed on this node; every attempt runs under a run "
	              "id of its own",
	              "a closed run opened again");
	duckdb::ColumnDataCollection late(duckdb::Allocator::DefaultAllocator(),
	                                  {duckdb::LogicalType::BIGINT, duckdb::LogicalType::VARCHAR});
	bool late_refused = false;
	try {
		exchange.Deliver(exchange.Admit(CredentialText(kRun, 1, {0, 1}), 0), 0, late);
	} catch (std::invalid_argument &error) {
		late_refused = std::string(error.what()).find("the run is not open on this node") != std::string::npos;
	}
	Expect(late_refused && exchange.Store().Rows(kRun, 1, 0) == 0, "a stream that outlives its run appends nothing");

	// ---- how often a sending thread streams: on one thread, 256 partitions with receivers each get their share of
	// kExchangeThreadFlushBytes, so each streams once it holds a whole vector of rows (2048), never all its rows at
	// the thread's end; what the thread holds is bounded by the flush rule, not by the rows it sends.
	auto transport = std::make_shared<RecordingTransport>();
	exchange.SetTransport(transport);
	std::vector<int64_t> all(256);
	for (int64_t p = 0; p < 256; p++) {
		all[static_cast<size_t>(p)] = p;
	}
	ExpectOk(plain, "SET threads = 1", "one sending thread");
	Install(user, Producer(kFlushRun, 1, 256, {Target(kOtherNode, all, unchecked)}), "a producer of 256 partitions");
	auto flushed = ExpectOk(user,
	                        "SELECT sum(rows)::BIGINT, count(*), sum(wire)::BIGINT FROM system.main.qod_exchange_send(("
	                        "SELECT i::BIGINT AS c0, repeat('v', 40) AS c1, (i % 256)::BIGINT AS p FROM "
	                        "range(1572864) t(i)), " +
	                            Quoted(kFlushRun) + ", [1])",
	                        "a send of 6144 rows to each of 256 partitions");
	Expect(flushed.rows.size() == 1 && flushed.rows[0][0] == "1572864" && flushed.rows[0][1] == "256",
	       "one sending thread answers every partition once with its rows");
	// The transport says one byte per row: every stream of every flush counts.
	Expect(flushed.rows.size() == 1 && flushed.rows[0][2] == "1572864",
	       "the send answers the wire bytes of every stream it made: " +
	           (flushed.rows.empty() ? std::string("no row") : flushed.rows[0][2]));
	ExpectOk(plain, "RESET threads", "the node's threads again");
	auto streams = transport->Streams();
	bool bounded = streams.size() == 256;
	for (auto &partition : streams) {
		int64_t rows = 0;
		for (size_t s = 0; s < partition.second.size(); s++) {
			rows += partition.second[s];
			if (s + 1 < partition.second.size() && partition.second[s] < STANDARD_VECTOR_SIZE) {
				bounded = false;
			}
		}
		bounded = bounded && partition.second.size() >= 3 && rows == 6144;
	}
	Expect(bounded, "each partition streamed at least three times, each stream but its last of a whole vector: " +
	                    std::to_string(streams.size()) + " partitions streamed" +
	                    (streams.empty() ? std::string() : ", partition 0 " + std::to_string(streams[0].size()) +
	                                                           " times"));

	// ---- the directive's codec reaches the transport with every stream to another node; rows a node delivers to
	// itself never reach the transport, so they are never compressed.
	ExpectOk(system, Open(OpenText(kCodecRun, now_ms + 120000, {{1, {1}, {kNodeA}}})), "a run receiving partition 1");
	for (auto &named : std::vector<std::pair<std::string, qod::ExchangeCodec>> {
	         {"zstd", qod::ExchangeCodec::ZSTD}, {"none", qod::ExchangeCodec::NONE}, {"lz4", qod::ExchangeCodec::LZ4}}) {
		auto recording = std::make_shared<RecordingTransport>();
		exchange.SetTransport(recording);
		auto self = named.second == qod::ExchangeCodec::ZSTD;
		std::vector<qod::StageTarget> to {Target(kOtherNode, self ? std::vector<int64_t> {0} : std::vector<int64_t> {0, 1},
		                                         unchecked)};
		if (self) {
			to.push_back(Target(kNodeA, {1}, CredentialText(kCodecRun, 1, {1})));
		}
		Install(user, Producer(kCodecRun, 1, 2, to, "u-1", named.first), "a producer compressing with " + named.first);
		auto codec_sent = ExpectOk(user, Send(kCodecRun, 1, 2, 100), "a send compressing with " + named.first);
		Expect(codec_sent.rows.size() == 2 && codec_sent.rows[0][3] == "50" &&
		           codec_sent.rows[1][3] == (self ? "0" : "50"),
		       "a send answers the wire bytes of its streams to another node, none for its own: " + named.first);
		auto streams = recording->Streams();
		Expect(recording->Codecs() == std::set<qod::ExchangeCodec> {named.second},
		       "every stream to another node carries the directive's codec: " + named.first);
		Expect(streams.count(0) == 1 && streams.count(1) == (self ? 0U : 1U),
		       "the transport carries the other node's partitions only: " + named.first);
	}
	Expect(exchange.Store().Rows(kCodecRun, 1, 1) == 50, "the node delivered its own partition to itself");
	exchange.SetTransport(nullptr);

	// ---- a transport's failure: a cancel stays a cancel (an InterruptException, never a failed send, which plan 5
	// would rerun), and a DuckDB exception reads as its own message after the prefix, not as its JSON.
	auto throwing = std::make_shared<ThrowingTransport>();
	exchange.SetTransport(throwing);
	Install(user, Producer(kFlushRun, 1, 2, {Target(kOtherNode, {0, 1}, unchecked)}), "a producer whose send fails");
	throwing->Throw = [] { throw duckdb::InterruptException(); };
	{
		auto cancelled = user.Query(Send(kFlushRun, 1, 2, 10));
		Expect(cancelled->HasError() && cancelled->GetErrorType() == duckdb::ExceptionType::INTERRUPT &&
		           cancelled->GetError().find(qod::kExchangeSendFailed) == std::string::npos,
		       "a send the transport interrupted is an interrupt: " +
		           (cancelled->HasError() ? cancelled->GetError() : std::string("no error")));
	}
	throwing->Throw = [] { throw duckdb::IOException("the peer went away"); };
	{
		auto failed = user.Query(Send(kFlushRun, 1, 2, 10));
		auto text = failed->HasError() ? failed->GetError() : std::string("no error");
		Expect(text.find(std::string(qod::kExchangeSendFailed) + ": " + kOtherNode + ": the peer went away") !=
		               std::string::npos &&
		           text.find('{') == std::string::npos,
		       "a DuckDB exception of the transport reads as its message: " + text);
	}
	throwing->Throw = [] { throw std::runtime_error("a plain failure"); };
	ExpectRefused(user, Send(kFlushRun, 1, 2, 10),
	              std::string(qod::kExchangeSendFailed) + ": " + kOtherNode + ": a plain failure",
	              "a std::exception of the transport reads as its what()");
	exchange.SetTransport(nullptr);

	// ---- expiry drops the run and its rows, and keeps it closed; a run plan 3's tests fill without `to` is left
	// alone.
	ExpectOk(system, Open(OpenText(kOtherRun, now_ms + 1000, {{1, {0}, {kNodeA}}})), "a run expiring in a second");
	ExpectOk(system, Open(OpenText(kLateRun, now_ms + 1000, {{1, {0}, {kNodeA}}})), "another run expiring in a second");
	Install(user, Producer(kOtherRun, 1, 1, {Target(kNodeA, {0}, CredentialText(kOtherRun, 1, {0}))}), "a producer");
	ExpectOk(user, Send(kOtherRun, 1, 1, 100), "a send before the expiry");
	Install(user, HandleOn("u-1", false, false, "stage", qod_test::StageDirectiveJson(kPlainRun, {{9, 1}}, {})),
	        "a producer of plan 3's in-process exchange");
	ExpectOk(user, Send(kPlainRun, 9, 1, 50), "a send with no receivers");
	Expect(exchange.Expire() == 0, "nothing expires before its time");
	now_ms += 1000;
	ExpectRefused(system, Open(OpenText(kLateRun, now_ms + 60000, {{1, {0}, {kNodeA}}})),
	              "QoD: exchange open refused: QoD: this run expired on this node; every attempt runs under a run id "
	              "of its own",
	              "an expired run opened again before the sweep");
	Expect(exchange.Expire() == 1, "the run expires at its time");
	Expect(exchange.Store().Rows(kOtherRun, 1, 0) == 0 && exchange.Store().Rows(kPlainRun, 9, 0) == 50,
	       "expiry drops the expired run's rows and leaves an unregistered run's");
	Install(user, Consumer(kOtherRun, 1, 0, 100), "a consumer after the expiry");
	ExpectRefused(user, Input(kOtherRun, 1, 0), "QoD: qod_input runs only in the stage task",
	              "an expired run's partition");
	ExpectRefused(system, Open(OpenText(kOtherRun, now_ms, {{1, {0}, {kNodeA}}})),
	              "QoD: exchange open refused: bad exchange token: expired", "a directive at its expiry");
	ExpectRefused(system, Open(OpenText(kOtherRun, now_ms + 60000, {{1, {0}, {kNodeA}}})),
	              "QoD: exchange open refused: QoD: this run was closed on this node", "an expired run opened again");

	// ---- a closed run is forgotten once its time passed (kClosedRunMs after the close): its id opens again.
	now_ms += qod::kClosedRunMs;
	exchange.Expire();
	Expect(!exchange.Store().IsClosed(kRun) && !exchange.Store().IsClosed(kOtherRun),
	       "closed runs are forgotten once their time passed");
	Install(system, HandleOn("system", false, true), "the system principal an hour later");
	ExpectOk(system, Open(OpenText(kRun, now_ms + 60000, {{1, {0, 1}, {kNodeA}}})), "a forgotten run's id opens again");

	// ---- what the node holds once every run it took part in is closed: nothing, the runs a task only claimed (a
	// run never opened here, a send to another node) and plan 3's runs with no receivers included.
	Expect(Held(system) != "0 0", "the node still holds runs before the closes: " + Held(system));
	for (auto &run : {kRun, kOtherRun, kLateRun, kPlainRun, kPreparedRun, kFlushRun, kSendersRun}) {
		ExpectOk(system, Close(run), "the close of every run");
	}
	Expect(Held(system) == "0 0", "nothing is held once every run is closed: " + Held(system));

	if (failures != 0) {
		std::cerr << failures << " failure(s)" << std::endl;
		return 1;
	}
	std::cout << "exchange_engine: all passed" << std::endl;
	return 0;
}
