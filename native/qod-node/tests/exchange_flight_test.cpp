// The Flight exchange between processes (QOD_NODE_EXCHANGE builds, Linux and macOS): this program starts copies
// of itself as nodes, each a DuckDB with qod-node's hooks serving the exchange on loopback, and drives them
// like the manager will: qod_exchange_open on every receiver, stage tasks whose directives name their
// receivers, consumers counting what each node sent. It covers a hash exchange across three nodes (a node's own
// partition included), a broadcast reaching every receiver, a gather (each sender held to its own count), every
// credential refusal over the wire, streams without a valid credential refused at their headers before any message
// is read (a DoPut written by hand over HTTP/2 whose first message announces 1 GiB), the 64 MiB message bound,
// streams cut short, a receiver that restarts (it holds no run), expiry by the node's own sweeper, close (a closed
// or expired run takes no task), and a node without the exchange.
//
//   exchange_flight_test                                  the test (the parent)
//   exchange_flight_test node <id> <key hex> <port> <ms>  a node: serves on 127.0.0.1:<port> (0: any free port,
//                                                         -1: no exchange), expires runs every <ms>, prints
//                                                         "READY <port>", then answers commands on stdin:
//     SQL <connection> <statement>   "OK " + rows (cells split by \x1f, rows by \x1e) or "ERROR <message>"
//     QUIT

#include "crypto.hpp"
#include "exchange_flight.hpp"
#include "exchange_tokens.hpp"
#include "stage_functions.hpp"
#include "stage_harness.hpp"

#include "duckdb/common/types/column/column_data_collection.hpp"

#include <arrow/array/builder_binary.h>
#include <arrow/array/builder_primitive.h>
#include <arrow/buffer.h>
#include <arrow/flight/client.h>
#include <arrow/flight/server.h>
#include <arrow/record_batch.h>
#include <arrow/type.h>

#include <arpa/inet.h>
#include <cerrno>
#include <chrono>
#include <condition_variable>
#include <csignal>
#include <cstdio>
#include <cstring>
#include <iostream>
#include <map>
#include <mutex>
#include <netinet/in.h>
#include <poll.h>
#include <string>
#include <sys/socket.h>
#include <sys/wait.h>
#include <thread>
#include <unistd.h>
#include <vector>
#ifdef __APPLE__
#include <libproc.h>
#else
#include <fstream>
#endif

using namespace stage_test;

namespace {

int64_t RealNow() {
	return qod::SystemNowMs();
}

std::string OneLine(std::string text) {
	for (auto &c : text) {
		if (c == '\n' || c == '\r') {
			c = ' ';
		}
	}
	return text;
}

// ---- a node (the child) ---------------------------------------------------------------------------------

int NodeMain(const std::string &id, const std::string &key_hex, int port, int period_ms) {
	now_ms = RealNow();
	Node node(id, qod::FromHex(key_hex), [] { return RealNow(); });
	std::unique_ptr<qod::ExchangeServer> server;
	if (port >= 0) {
		server = qod::StartExchangeServer(*node.db.instance, node.exchange, "127.0.0.1", port);
		node.exchange->SetTransport(qod::MakeFlightTransport());
	}
	node.exchange->StartExpiry(std::chrono::milliseconds(period_ms));
	std::cout << "READY " << (server ? server->Port() : -1) << std::endl;
	std::map<std::string, std::unique_ptr<duckdb::Connection>> connections;
	std::string line;
	while (std::getline(std::cin, line)) {
		if (line == "QUIT") {
			break;
		}
		if (line.rfind("SQL ", 0) != 0) {
			std::cout << "ERROR unknown command" << std::endl;
			continue;
		}
		auto space = line.find(' ', 4);
		auto name = line.substr(4, space - 4);
		auto sql = line.substr(space + 1);
		auto &connection = connections[name];
		if (!connection) {
			connection = std::make_unique<duckdb::Connection>(node.db);
			TagAsQuackSession(*connection);
		}
		now_ms = RealNow();
		auto answer = Run(*connection, sql);
		if (!answer.error.empty()) {
			std::cout << "ERROR " << OneLine(answer.error) << std::endl;
			continue;
		}
		std::string out = "OK ";
		for (size_t r = 0; r < answer.rows.size(); r++) {
			if (r > 0) {
				out += '\x1e';
			}
			for (size_t c = 0; c < answer.rows[r].size(); c++) {
				if (c > 0) {
					out += '\x1f';
				}
				out += OneLine(answer.rows[r][c]);
			}
		}
		std::cout << out << std::endl;
	}
	if (server) {
		server->Shutdown();
	}
	return 0;
}

// ---- the test (the parent) ------------------------------------------------------------------------------

std::string self_path;

std::string Hex(const std::string &bytes) {
	return qod::Hex(reinterpret_cast<const uint8_t *>(bytes.data()), bytes.size());
}

struct Child {
	std::string id;
	std::string key;
	int port = -1;
	pid_t pid = -1;
	FILE *in = nullptr;
	FILE *out = nullptr;

	std::string Address() const {
		return "127.0.0.1:" + std::to_string(port);
	}

	void Start(int asked_port, int period_ms = 100) {
		int to_child[2];
		int from_child[2];
		if (pipe(to_child) != 0 || pipe(from_child) != 0) {
			throw std::runtime_error("pipe");
		}
		pid = fork();
		if (pid == 0) {
			dup2(to_child[0], 0);
			dup2(from_child[1], 1);
			close(to_child[1]);
			close(from_child[0]);
			auto key_hex = Hex(key);
			auto port_text = std::to_string(asked_port);
			auto period_text = std::to_string(period_ms);
			execl(self_path.c_str(), self_path.c_str(), "node", id.c_str(), key_hex.c_str(), port_text.c_str(),
			      period_text.c_str(), static_cast<char *>(nullptr));
			_exit(127);
		}
		close(to_child[0]);
		close(from_child[1]);
		in = fdopen(to_child[1], "w");
		out = fdopen(from_child[0], "r");
		auto ready = ReadLine();
		if (ready.rfind("READY ", 0) != 0) {
			throw std::runtime_error("node " + id + " did not start: " + ready);
		}
		port = std::stoi(ready.substr(6));
	}

	std::string ReadLine() {
		std::string line;
		int c;
		while ((c = fgetc(out)) != EOF && c != '\n') {
			line += static_cast<char>(c);
		}
		return line;
	}

	//! Sends a command and reads its answer line.
	std::string Call(const std::string &command) {
		fputs((command + "\n").c_str(), in);
		fflush(in);
		return ReadLine();
	}

	void Kill() {
		kill(pid, SIGKILL);
		waitpid(pid, nullptr, 0);
		fclose(in);
		fclose(out);
		pid = -1;
	}

	void Quit() {
		if (pid > 0) {
			Call("QUIT");
			waitpid(pid, nullptr, 0);
			fclose(in);
			fclose(out);
			pid = -1;
		}
	}
};

struct Result {
	std::string error;
	std::vector<std::vector<std::string>> rows;
};

Result Sql(Child &node, const std::string &connection, const std::string &sql) {
	auto line = node.Call("SQL " + connection + " " + sql);
	Result result;
	if (line.rfind("ERROR ", 0) == 0) {
		result.error = line.substr(6);
		return result;
	}
	if (line.rfind("OK ", 0) != 0) {
		result.error = "no answer from " + node.id + ": " + line;
		return result;
	}
	auto body = line.substr(3);
	if (body.empty()) {
		return result;
	}
	size_t start = 0;
	while (start <= body.size()) {
		auto end = body.find('\x1e', start);
		auto row_text = body.substr(start, end == std::string::npos ? std::string::npos : end - start);
		std::vector<std::string> row;
		size_t cell = 0;
		while (true) {
			auto split = row_text.find('\x1f', cell);
			row.push_back(row_text.substr(cell, split == std::string::npos ? std::string::npos : split - cell));
			if (split == std::string::npos) {
				break;
			}
			cell = split + 1;
		}
		result.rows.push_back(row);
		if (end == std::string::npos) {
			break;
		}
		start = end + 1;
	}
	return result;
}

Result Ok(Child &node, const std::string &connection, const std::string &sql, const std::string &what) {
	auto result = Sql(node, connection, sql);
	Expect(result.error.empty(), what + ": " + result.error);
	return result;
}

void Refused(Child &node, const std::string &connection, const std::string &sql, const std::string &needle,
             const std::string &what) {
	auto result = Sql(node, connection, sql);
	if (result.error.find(needle) == std::string::npos) {
		std::cerr << "FAIL: " << what << ": expected \"" << needle << "\", got \""
		          << (result.error.empty() ? "no error" : result.error) << "\"" << std::endl;
		failures++;
	}
}

std::string HandleFor(const Child &node, const std::string &principal, bool system, const std::string &task = "",
                      const std::string &stage = "") {
	qod_test::MintSpec spec;
	spec.principal_id = principal;
	spec.exp = RealNow() + 60000;
	spec.system = system;
	spec.task = task;
	spec.stage = stage;
	spec.node = node.id;
	spec.key = node.key;
	return qod_test::MintWith(spec);
}

void Install(Child &node, const std::string &connection, const std::string &handle, const std::string &what) {
	Ok(node, connection, qod_test::Prelude(handle), what + ": prelude");
}

std::string OpenOn(const Child &receiver, const std::string &run, const std::vector<qod::ExchangeOpening> &exchanges,
                   int64_t lifetime_ms = 120000) {
	qod::OpenDirective open;
	open.node = receiver.id;
	open.run = run;
	open.expires = RealNow() + lifetime_ms;
	open.exchanges = exchanges;
	return "SELECT * FROM system.main.qod_exchange_open(" + Quoted(qod::SignOpenDirective(open, receiver.key)) + ")";
}

void Open(Child &receiver, const std::string &run, const std::vector<qod::ExchangeOpening> &exchanges,
          int64_t lifetime_ms = 120000) {
	Install(receiver, "sys", HandleFor(receiver, "system", true), "the system principal on " + receiver.id);
	Ok(receiver, "sys", OpenOn(receiver, run, exchanges, lifetime_ms), "opening " + run + " on " + receiver.id);
}

struct CredentialSpec {
	std::string run;
	int64_t exchange = 0;
	std::vector<int64_t> partitions;
	int64_t lifetime_ms = 300000;
};

std::string Credential(const Child &receiver, const std::string &sender, const CredentialSpec &spec,
                       const std::string &key = "") {
	qod::ExchangeCredential credential;
	credential.node = receiver.id;
	credential.sender = sender;
	credential.run = spec.run;
	credential.exchange = spec.exchange;
	credential.partitions = spec.partitions;
	credential.expires = RealNow() + spec.lifetime_ms;
	return qod::SignExchangeCredential(credential, key.empty() ? receiver.key : key);
}

qod::StageTarget To(const Child &receiver, const Child &sender, const std::string &run, int64_t exchange,
                    const std::vector<int64_t> &partitions) {
	qod::StageTarget target;
	target.node = receiver.id;
	target.address = receiver.Address();
	target.partitions = partitions;
	target.credential = Credential(receiver, sender.id, {run, exchange, partitions});
	return target;
}

std::string ProducerHandle(const Child &node, const std::string &run, int64_t exchange, int64_t partitions,
                           const std::vector<qod::StageTarget> &to, const std::string &compression = "lz4") {
	qod::StageSend send;
	send.exchange = exchange;
	send.partitions = partitions;
	send.targets = to;
	return HandleFor(node, "u-1", false, "stage",
	                 qod_test::StageDirectiveWithTargets(run, {send}, {}, qod_test::DefaultStageClock(), compression));
}

//! A consumer of partition `partition` of `exchange`, counting each sending node's rows as `senders` says.
std::string ConsumerHandle(const Child &node, const std::string &run, int64_t exchange, int64_t partition,
                           const std::vector<qod::StageSender> &senders) {
	return HandleFor(node, "u-1", false, "stage",
	                 qod_test::StageDirectiveReading(run, {}, {{exchange, partition, senders}}));
}

//! Rows [from, to) as (c0 BIGINT, c1 VARCHAR of 200 characters and more), partition i % partitions: wide
//! enough that a sending thread streams a partition more than once.
std::string Send(const std::string &run, int64_t exchange, int64_t partitions, int64_t from, int64_t to) {
	return "SELECT exchange, \"partition\", sum(rows)::BIGINT FROM system.main.qod_exchange_send((SELECT i::BIGINT "
	       "AS c0, repeat('x', 200) || i::VARCHAR AS c1, (i % " +
	       std::to_string(partitions) + ")::BIGINT AS p FROM range(" + std::to_string(from) + ", " +
	       std::to_string(to) + ") t(i)), " + Quoted(run) + ", [" + std::to_string(exchange) +
	       "]) GROUP BY ALL ORDER BY ALL";
}

std::string Input(const std::string &run, int64_t exchange, int64_t partition) {
	return "SELECT count(*), coalesce(sum(c0), 0)::BIGINT, coalesce(min(length(c1)), 0) FROM system.main.qod_input(" +
	       Quoted(run) + ", " + std::to_string(exchange) + ", " + std::to_string(partition) +
	       ", CAST(NULL AS STRUCT(\"c0\" BIGINT, \"c1\" VARCHAR)))";
}

//! Count and sum of i in [from, to) with i % partitions == partition.
std::pair<int64_t, int64_t> Expected(int64_t from, int64_t to, int64_t partitions, int64_t partition) {
	int64_t count = 0;
	int64_t sum = 0;
	for (auto i = from; i < to; i++) {
		if (i % partitions == partition) {
			count++;
			sum += i;
		}
	}
	return {count, sum};
}

void ExpectRead(Child &node, const std::string &run, int64_t exchange, int64_t partition,
                const std::vector<qod::StageSender> &senders, std::pair<int64_t, int64_t> expected,
                const std::string &what) {
	Install(node, "u", ConsumerHandle(node, run, exchange, partition, senders), what + ": consumer");
	auto read = Ok(node, "u", Input(run, exchange, partition), what);
	Expect(read.rows.size() == 1 && read.rows[0][0] == std::to_string(expected.first) &&
	           read.rows[0][1] == std::to_string(expected.second),
	       what + ": " + std::to_string(expected.first) + " rows summing " + std::to_string(expected.second) +
	           (read.rows.empty() ? std::string(", got nothing")
	                              : ", got " + read.rows[0][0] + " rows summing " + read.rows[0][1]));
}

void ExpectIncomplete(Child &node, const std::string &run, int64_t exchange, int64_t partition,
                      const std::vector<qod::StageSender> &senders, const std::string &what) {
	Install(node, "u", ConsumerHandle(node, run, exchange, partition, senders), what + ": consumer");
	Refused(node, "u", Input(run, exchange, partition), qod::kExchangeIncomplete, what);
}

//! A consumer of a run closed or expired on `node`: refused when it binds, as a task whose directive names no
//! such run.
void ExpectClosed(Child &node, const std::string &run, int64_t exchange, int64_t partition,
                  const std::vector<qod::StageSender> &senders, const std::string &what) {
	Install(node, "u", ConsumerHandle(node, run, exchange, partition, senders), what + ": consumer");
	Refused(node, "u", Input(run, exchange, partition), "QoD: qod_input runs only in the stage task", what);
}

//! One BIGINT column of `rows` rows, in a DuckDB of the parent's own.
struct LocalRows {
	duckdb::DuckDB db;
	duckdb::Connection con;
	LocalRows() : db(nullptr), con(db) {
	}
	duckdb::unique_ptr<duckdb::ColumnDataCollection> Rows(const std::string &sql) {
		auto result = con.Query(sql);
		auto rows = duckdb::make_uniq<duckdb::ColumnDataCollection>(duckdb::Allocator::DefaultAllocator(),
		                                                           result->GetTypes());
		while (auto chunk = result->Fetch()) {
			if (chunk->size() == 0) {
				break;
			}
			rows->Append(*chunk);
		}
		return rows;
	}
};

//! A stream sent from the parent with the node's own transport, compressed with `codec`: its error text, empty when
//! taken, and in `wire`, when given, the bytes the transport said it put on the wire.
std::string TransportSend(LocalRows &local, const Child &receiver, const std::string &credential, int64_t partition,
                          const std::string &sql, qod::ExchangeCodec codec = qod::ExchangeCodec::LZ4,
                          int64_t *wire = nullptr) {
	auto rows = local.Rows(sql);
	try {
		auto transport = qod::MakeFlightTransport();
		auto sent = transport->Send(*local.con.context, receiver.Address(), credential, partition, *rows, codec);
		if (wire) {
			*wire = sent;
		}
		return "";
	} catch (std::exception &error) {
		return error.what();
	}
}

void ExpectTransportRefused(LocalRows &local, const Child &receiver, const std::string &credential, int64_t partition,
                            const std::string &needle, const std::string &what) {
	auto error = TransportSend(local, receiver, credential, partition,
	                           "SELECT i::BIGINT AS c0, 'w' AS c1 FROM range(10) t(i)");
	if (error.find(needle) == std::string::npos) {
		std::cerr << "FAIL: " << what << ": expected \"" << needle << "\", got \""
		          << (error.empty() ? "taken" : error) << "\"" << std::endl;
		failures++;
	}
}

namespace flight = arrow::flight;

//! The call options of a stream admitted by `credential` for partition 0.
flight::FlightCallOptions Admitted(const std::string &credential) {
	flight::FlightCallOptions call;
	call.headers.emplace_back(qod::kExchangeCredentialHeader, credential);
	call.headers.emplace_back(qod::kExchangePartitionHeader, "0");
	return call;
}

//! A raw stream under `credential` for partition 0, of `batches` batches of 100 BIGINT rows each, ending as
//! `ending` says ("none": no row count; a number: that row count; "after": a count, then another batch); the
//! server's answer.
std::string RawStream(const Child &receiver, const std::string &credential, const std::string &descriptor_cmd,
                      int batches, const std::string &ending, bool path_descriptor = false) {
	auto location = flight::Location::ForGrpcTcp("127.0.0.1", receiver.port).ValueOrDie();
	auto client = flight::FlightClient::Connect(location).ValueOrDie();
	auto schema = arrow::schema({arrow::field("c0", arrow::int64())});
	auto descriptor = path_descriptor ? flight::FlightDescriptor::Path({"x"})
	                                  : flight::FlightDescriptor::Command(descriptor_cmd);
	auto put = client->DoPut(Admitted(credential), descriptor, schema);
	if (!put.ok()) {
		return put.status().message();
	}
	arrow::Int64Builder builder;
	for (int64_t i = 0; i < 100; i++) {
		(void)builder.Append(i);
	}
	auto array = builder.Finish().ValueOrDie();
	auto batch = arrow::RecordBatch::Make(schema, 100, {array});
	arrow::Status status;
	for (int b = 0; b < batches && status.ok(); b++) {
		status = put->writer->WriteRecordBatch(*batch);
	}
	if (status.ok() && ending != "none") {
		auto count = ending == "after" ? std::to_string(batches * 100) : ending;
		status = put->writer->WriteMetadata(arrow::Buffer::FromString("{\"rows\":" + count + "}"));
		if (status.ok() && ending == "after") {
			status = put->writer->WriteRecordBatch(*batch);
		}
	}
	if (status.ok()) {
		status = put->writer->DoneWriting();
	}
	std::shared_ptr<arrow::Buffer> ack;
	(void)put->reader->ReadMetadata(&ack);
	auto closed = put->writer->Close();
	if (!closed.ok()) {
		return closed.message();
	}
	return status.ok() ? "" : status.message();
}

std::string StreamCmd(int64_t partition) {
	return "{\"partition\":" + std::to_string(partition) + ",\"v\":1}";
}

//! A stream under `credential` for partition 0 whose one batch is one value of `bytes` bytes, sent by a Flight
//! client with no write limit, unlike the exchange's own; the server's answer.
std::string RawLarge(const Child &receiver, const std::string &credential, int64_t bytes) {
	auto location = flight::Location::ForGrpcTcp("127.0.0.1", receiver.port).ValueOrDie();
	auto client = flight::FlightClient::Connect(location).ValueOrDie();
	auto schema = arrow::schema({arrow::field("c0", arrow::binary())});
	auto put = client->DoPut(Admitted(credential), flight::FlightDescriptor::Command(StreamCmd(0)), schema);
	if (!put.ok()) {
		return put.status().message();
	}
	arrow::BinaryBuilder builder;
	(void)builder.Append(std::string(static_cast<size_t>(bytes), 'x'));
	auto batch = arrow::RecordBatch::Make(schema, 1, {builder.Finish().ValueOrDie()});
	auto status = put->writer->WriteRecordBatch(*batch);
	if (status.ok()) {
		status = put->writer->WriteMetadata(arrow::Buffer::FromString("{\"rows\":1}"));
	}
	if (status.ok()) {
		status = put->writer->DoneWriting();
	}
	std::shared_ptr<arrow::Buffer> ack;
	(void)put->reader->ReadMetadata(&ack);
	auto closed = put->writer->Close();
	if (!closed.ok()) {
		return closed.message();
	}
	return status.ok() ? "" : status.message();
}

//! A stream under `credential` for partition 0 whose one batch is malformed as `kind` says ("length": the batch
//! counts 1000 rows, its columns 100; "offsets": a string column's offsets point past its data), then its row count;
//! the server's answer. Arrow's own client writes such a batch as it is: nothing on the sending side validates it.
std::string RawMalformed(const Child &receiver, const std::string &credential, const std::string &kind) {
	auto location = flight::Location::ForGrpcTcp("127.0.0.1", receiver.port).ValueOrDie();
	auto client = flight::FlightClient::Connect(location).ValueOrDie();
	auto schema = arrow::schema({arrow::field("c0", arrow::int64()), arrow::field("c1", arrow::utf8())});
	auto put = client->DoPut(Admitted(credential), flight::FlightDescriptor::Command(StreamCmd(0)), schema);
	if (!put.ok()) {
		return put.status().message();
	}
	std::shared_ptr<arrow::RecordBatch> batch;
	int64_t rows = 0;
	if (kind == "length") {
		arrow::Int64Builder numbers;
		arrow::StringBuilder texts;
		for (int64_t i = 0; i < 100; i++) {
			(void)numbers.Append(i);
			(void)texts.Append("w");
		}
		rows = 1000;
		batch = arrow::RecordBatch::Make(schema, rows, {numbers.Finish().ValueOrDie(), texts.Finish().ValueOrDie()});
	} else {
		arrow::Int64Builder numbers;
		(void)numbers.Append(0);
		(void)numbers.Append(1);
		const int32_t offsets[] = {0, 5, 1 << 20};
		auto texts = std::make_shared<arrow::StringArray>(
		    2, arrow::Buffer::FromString(std::string(reinterpret_cast<const char *>(offsets), sizeof(offsets))),
		    arrow::Buffer::FromString("hello"));
		rows = 2;
		batch = arrow::RecordBatch::Make(schema, rows, {numbers.Finish().ValueOrDie(), texts});
	}
	auto status = put->writer->WriteRecordBatch(*batch);
	if (status.ok()) {
		status = put->writer->WriteMetadata(arrow::Buffer::FromString("{\"rows\":" + std::to_string(rows) + "}"));
	}
	if (status.ok()) {
		status = put->writer->DoneWriting();
	}
	std::shared_ptr<arrow::Buffer> ack;
	(void)put->reader->ReadMetadata(&ack);
	auto closed = put->writer->Close();
	if (!closed.ok()) {
		return closed.message();
	}
	return status.ok() ? "" : status.message();
}

// ---- peers that hold a stream: a send must still end, and a node must still stop -----------------------

//! A Flight server that takes every DoPut and holds it until released (or 60 s): it reads none of its messages,
//! or, with `read_all`, every message and then never answers.
class Wedged : public flight::FlightServerBase {
public:
	explicit Wedged(bool read_all) : read_all_(read_all) {
	}
	arrow::Status DoPut(const flight::ServerCallContext &, std::unique_ptr<flight::FlightMessageReader> reader,
	                    std::unique_ptr<flight::FlightMetadataWriter>) override {
		while (read_all_) {
			auto chunk = reader->Next();
			if (!chunk.ok() || (!chunk->data && !chunk->app_metadata)) {
				break;
			}
		}
		std::unique_lock<std::mutex> lock(mutex_);
		released_.wait_for(lock, std::chrono::seconds(60), [&] { return release_; });
		return arrow::Status::OK();
	}
	void Release() {
		{
			std::lock_guard<std::mutex> lock(mutex_);
			release_ = true;
		}
		released_.notify_all();
	}
	std::string Address() const {
		return "127.0.0.1:" + std::to_string(port());
	}

private:
	bool read_all_;
	std::mutex mutex_;
	std::condition_variable released_;
	bool release_ = false;
};

//! What a send to a wedged peer met: its error ("interrupted" for a DuckDB interrupt) and the seconds it took.
struct WedgedSend {
	std::string error;
	double seconds = 0;
	bool ended = false;
};

//! Sends `sql`'s rows to a Wedged server under a credential expiring in `lifetime_ms`, interrupting the sending
//! connection after `interrupt_ms` (never when negative). The send runs on a thread of its own: past 20 s the server
//! is released, which ends it, and `ended` is false.
WedgedSend SendToWedged(bool read_all, int64_t lifetime_ms, int64_t interrupt_ms, const std::string &sql) {
	Wedged server(read_all);
	WedgedSend outcome;
	if (!server.Init(flight::FlightServerOptions(flight::Location::ForGrpcTcp("127.0.0.1", 0).ValueOrDie())).ok()) {
		outcome.error = "the wedged server did not start";
		return outcome;
	}
	LocalRows local;
	auto rows = local.Rows(sql);
	qod::ExchangeCredential credential;
	credential.node = "quack--acme--db--bi--9";
	credential.sender = "quack--acme--db--bi--1";
	credential.run = "77777777777777777777777777777777";
	credential.exchange = 1;
	credential.partitions = {0};
	credential.expires = RealNow() + lifetime_ms;
	auto text = qod::SignExchangeCredential(credential, std::string(32, '\x99'));
	std::mutex mutex;
	std::condition_variable done;
	bool finished = false;
	auto started = std::chrono::steady_clock::now();
	std::thread sender([&] {
		std::string error;
		try {
			qod::MakeFlightTransport()->Send(*local.con.context, server.Address(), text, 0, *rows,
			                                 qod::ExchangeCodec::LZ4);
		} catch (duckdb::InterruptException &) {
			error = "interrupted";
		} catch (std::exception &failure) {
			error = failure.what();
		}
		std::lock_guard<std::mutex> lock(mutex);
		outcome.error = error.empty() ? "sent" : error;
		outcome.seconds = std::chrono::duration<double>(std::chrono::steady_clock::now() - started).count();
		finished = true;
		done.notify_all();
	});
	{
		std::unique_lock<std::mutex> lock(mutex);
		if (interrupt_ms >= 0 && !done.wait_for(lock, std::chrono::milliseconds(interrupt_ms), [&] { return finished; })) {
			local.con.Interrupt();
		}
		outcome.ended = done.wait_for(lock, std::chrono::seconds(20), [&] { return finished; });
	}
	server.Release();
	sender.join();
	auto deadline = std::chrono::system_clock::now() + std::chrono::seconds(2);
	(void)server.Shutdown(&deadline);
	(void)server.Wait();
	return outcome;
}

//! Whether process `pid` exits within `seconds` (it is killed otherwise).
bool ExitsWithin(pid_t pid, double seconds) {
	auto deadline = std::chrono::steady_clock::now() + std::chrono::duration<double>(seconds);
	while (std::chrono::steady_clock::now() < deadline) {
		if (waitpid(pid, nullptr, WNOHANG) == pid) {
			return true;
		}
		std::this_thread::sleep_for(std::chrono::milliseconds(20));
	}
	kill(pid, SIGKILL);
	waitpid(pid, nullptr, 0);
	return false;
}

// ---- a DoPut written by hand over HTTP/2 (the exchange has no TLS), to see what a receiver takes ----------

//! One HTTP/2 frame: its 9-byte header, then the payload.
std::string Frame(uint8_t type, uint8_t flags, uint32_t stream, const std::string &payload) {
	auto length = static_cast<uint32_t>(payload.size());
	std::string frame;
	frame += static_cast<char>((length >> 16) & 0xff);
	frame += static_cast<char>((length >> 8) & 0xff);
	frame += static_cast<char>(length & 0xff);
	frame += static_cast<char>(type);
	frame += static_cast<char>(flags);
	frame += static_cast<char>((stream >> 24) & 0x7f);
	frame += static_cast<char>((stream >> 16) & 0xff);
	frame += static_cast<char>((stream >> 8) & 0xff);
	frame += static_cast<char>(stream & 0xff);
	return frame + payload;
}

//! An HPACK string literal, not Huffman-coded (RFC 7541, 5.1 and 5.2).
std::string HpackString(const std::string &text) {
	std::string out;
	auto length = text.size();
	if (length < 127) {
		out += static_cast<char>(length);
	} else {
		out += '\x7f';
		length -= 127;
		while (length >= 128) {
			out += static_cast<char>((length % 128) | 0x80);
			length /= 128;
		}
		out += static_cast<char>(length);
	}
	return out + text;
}

//! A header field, literal name and value, not indexed (RFC 7541, 6.2.2).
std::string HpackField(const std::string &name, const std::string &value) {
	return std::string(1, '\x00') + HpackString(name) + HpackString(value);
}

uint32_t BigEndian(const std::string &bytes, size_t at, int count) {
	uint32_t value = 0;
	for (int i = 0; i < count; i++) {
		value = (value << 8) | static_cast<uint8_t>(bytes[at + i]);
	}
	return value;
}

bool SendAll(int fd, const std::string &bytes) {
	size_t done = 0;
	while (done < bytes.size()) {
		auto wrote = ::send(fd, bytes.data() + done, bytes.size() - done, 0);
		if (wrote <= 0) {
			return false;
		}
		done += static_cast<size_t>(wrote);
	}
	return true;
}

//! The resident memory of process `pid`, in bytes (0 when it cannot be read).
int64_t ResidentBytes(pid_t pid) {
#ifdef __APPLE__
	proc_taskinfo info {};
	if (proc_pidinfo(pid, PROC_PIDTASKINFO, 0, &info, sizeof(info)) != sizeof(info)) {
		return 0;
	}
	return static_cast<int64_t>(info.pti_resident_size);
#else
	std::ifstream statm("/proc/" + std::to_string(pid) + "/statm");
	int64_t size = 0;
	int64_t resident = 0;
	if (!(statm >> size >> resident)) {
		return 0;
	}
	return resident * static_cast<int64_t>(::sysconf(_SC_PAGESIZE));
#endif
}

//! What hand-written DoPuts on one connection met.
struct HandPuts {
	int64_t ended = 0;            //!< the streams the receiver ended (trailers or RST_STREAM)
	int64_t refused = 0;          //!< those whose trailers carry the credential refusal as sent (not Huffman-coded)
	int64_t windows_set = 0;      //!< the initial stream windows the receiver's SETTINGS frames set
	int64_t smallest_window = -1; //!< the smallest of them (-1: none)
	int64_t window = 65535;       //!< the largest initial stream window in force (HTTP/2's 65535 before any)
	int64_t stream_updates = 0;   //!< the bytes WINDOW_UPDATE frames added to any stream's window
	int64_t most_sent = 0;        //!< the most bytes of a message sent on one stream, its 5-byte gRPC prefix included
	int64_t resident_before = 0;  //!< the receiver's resident memory before the first stream, in bytes
	int64_t resident_peak = 0;    //!< the most of it seen while the streams ran
	bool goaway = false;          //!< whether the receiver sent GOAWAY
	std::string end;              //!< why they stopped: all ended, 20 s passed, a failed send or receive, GOAWAY
	int64_t milliseconds = 0;     //!< how long they ran
};

//! `streams` DoPuts over one connection, `at_once` open at a time, whose headers carry `credential` (none when
//! empty) and partition 0 and whose first message's gRPC length prefix announces 1 GiB, of which each sends as
//! much as the receiver's flow control allows (answering SETTINGS and PING as a peer does), until the receiver
//! ended every stream, closed the connection or 20 s passed; it samples the receiver's resident memory as it
//! goes, and says why it stopped, with the GOAWAY's error code and text when the receiver sent one. Flight's own
//! client could not: it sends no message before it holds all of it.
HandPuts PutsAnnouncing1GiB(const Child &receiver, const std::string &credential, int streams, int at_once) {
	HandPuts puts;
	puts.resident_before = ResidentBytes(receiver.pid);
	puts.resident_peak = puts.resident_before;
	int fd = ::socket(AF_INET, SOCK_STREAM, 0);
	sockaddr_in address {};
	address.sin_family = AF_INET;
	address.sin_port = htons(static_cast<uint16_t>(receiver.port));
	address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
	if (::connect(fd, reinterpret_cast<sockaddr *>(&address), sizeof(address)) != 0) {
		::close(fd);
		return puts;
	}
	std::string block = HpackField(":method", "POST") + HpackField(":scheme", "http") +
	                    HpackField(":path", "/arrow.flight.protocol.FlightService/DoPut") +
	                    HpackField(":authority", receiver.Address()) + HpackField("content-type", "application/grpc") +
	                    HpackField("te", "trailers") + HpackField(qod::kExchangePartitionHeader, "0");
	if (!credential.empty()) {
		block += HpackField(qod::kExchangeCredentialHeader, credential);
	}
	const int64_t message = 5 + (int64_t(1) << 30);
	const std::string prefix("\x00\x40\x00\x00\x00", 5);
	const std::string zeros(16384, '\x00');
	const std::string refusal = "QoD: exchange credential refused: ";
	int64_t connection_window = 65535;
	int64_t initial = 65535;
	std::map<uint32_t, int64_t> window; // the open streams' send windows
	std::map<uint32_t, int64_t> sent;
	std::map<uint32_t, std::string> headers;
	uint32_t next = 1;
	int opened = 0;
	bool closed = false;
	auto transmit = [&](const std::string &bytes) {
		if (!closed && !SendAll(fd, bytes)) {
			puts.end = std::string("a send failed: ") + std::strerror(errno);
			closed = true;
		}
	};
	int64_t goaway_code = -1;
	std::string goaway_text;
	std::string in;
	// The frames read so far; `answer` acknowledges SETTINGS and PING, which only a live connection does.
	auto take = [&](bool answer) {
		while (in.size() >= 9 && in.size() >= 9 + BigEndian(in, 0, 3)) {
			auto length = BigEndian(in, 0, 3);
			auto type = static_cast<uint8_t>(in[3]);
			auto flags = static_cast<uint8_t>(in[4]);
			auto stream = BigEndian(in, 5, 4) & 0x7fffffff;
			auto payload = in.substr(9, length);
			in.erase(0, 9 + length);
			if (type == 0x4 && !(flags & 0x1)) {
				for (size_t at = 0; at + 6 <= payload.size(); at += 6) {
					if (BigEndian(payload, at, 2) == 0x4) {
						int64_t value = BigEndian(payload, at + 2, 4);
						for (auto &[id, w] : window) {
							w += value - initial;
						}
						initial = value;
						puts.window = std::max(puts.window, value);
						puts.smallest_window = puts.windows_set++ == 0 ? value : std::min(puts.smallest_window, value);
					}
				}
				if (answer) {
					transmit(Frame(0x4, 0x1, 0, ""));
				}
			} else if (type == 0x6 && !(flags & 0x1)) {
				if (answer) {
					transmit(Frame(0x6, 0x1, 0, payload));
				}
			} else if (type == 0x8 && payload.size() == 4) {
				int64_t increment = BigEndian(payload, 0, 4) & 0x7fffffff;
				if (stream == 0) {
					connection_window += increment;
				} else if (window.count(stream)) {
					window[stream] += increment;
					puts.stream_updates += increment;
				}
			} else if (type == 0x1 && window.count(stream)) {
				headers[stream] += payload;
				if (flags & 0x1) {
					puts.refused += headers[stream].find(refusal) != std::string::npos ? 1 : 0;
					puts.ended++;
					window.erase(stream);
				}
			} else if (type == 0x3 && window.erase(stream)) {
				puts.ended++;
			} else if (type == 0x7) {
				puts.goaway = true;
				if (payload.size() >= 8) {
					goaway_code = BigEndian(payload, 4, 4);
					goaway_text = payload.substr(8, 300);
				}
			}
		}
	};
	auto started = std::chrono::steady_clock::now();
	auto deadline = started + std::chrono::seconds(20);
	transmit("PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n" + Frame(0x4, 0, 0, ""));
	while (!closed && !puts.goaway && (opened < streams || !window.empty()) &&
	       std::chrono::steady_clock::now() < deadline) {
		while (!closed && opened < streams && static_cast<int>(window.size()) < at_once) {
			transmit(Frame(0x1, 0x4, next, block));
			window[next] = initial;
			sent[next] = 0;
			next += 2;
			opened++;
		}
		for (auto &[id, w] : window) {
			while (!closed && w > 0 && connection_window > 0 && sent[id] < message) {
				auto n = std::min<int64_t>({16384, w, connection_window, message - sent[id]});
				auto payload = sent[id] == 0 ? prefix + zeros.substr(0, static_cast<size_t>(n - 5))
				                             : zeros.substr(0, static_cast<size_t>(n));
				transmit(Frame(0x0, 0, id, payload));
				sent[id] += n;
				puts.most_sent = std::max(puts.most_sent, sent[id]);
				w -= n;
				connection_window -= n;
			}
		}
		puts.resident_peak = std::max(puts.resident_peak, ResidentBytes(receiver.pid));
		pollfd ready {fd, POLLIN, 0};
		if (!closed && ::poll(&ready, 1, 20) > 0) {
			char buffer[65536];
			auto got = ::recv(fd, buffer, sizeof(buffer), 0);
			if (got > 0) {
				in.append(buffer, static_cast<size_t>(got));
			} else {
				puts.end = got == 0 ? "the receiver closed the connection"
				                    : std::string("a receive failed: ") + std::strerror(errno);
				closed = true;
			}
		}
		take(true);
	}
	// After a failed send, what the receiver wrote before it ended the connection (a GOAWAY and its reason among
	// it) can still wait in this socket.
	for (int i = 0; closed && i < 50; i++) {
		char buffer[65536];
		auto got = ::recv(fd, buffer, sizeof(buffer), MSG_DONTWAIT);
		if (got > 0) {
			in.append(buffer, static_cast<size_t>(got));
		} else if (got < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) {
			pollfd ready {fd, POLLIN, 0};
			::poll(&ready, 1, 20);
		} else {
			break;
		}
	}
	take(false);
	puts.milliseconds =
	    std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - started).count();
	for (auto &c : goaway_text) {
		c = c >= 0x20 && c < 0x7f ? c : '?';
	}
	auto goaway = goaway_code < 0 ? std::string("GOAWAY")
	                              : "GOAWAY, error code " + std::to_string(goaway_code) + ": \"" + goaway_text + "\"";
	if (!puts.end.empty()) {
		puts.end += puts.goaway ? "; the receiver had sent " + goaway : "";
	} else {
		puts.end = puts.goaway                            ? "the receiver sent " + goaway
		           : opened == streams && window.empty() ? "every stream ended"
		                                                 : "20 s passed";
	}
	::close(fd);
	return puts;
}

void ExpectRaw(const std::string &answer, const std::string &needle, const std::string &what) {
	if (needle.empty() ? !answer.empty() : answer.find(needle) == std::string::npos) {
		std::cerr << "FAIL: " << what << ": expected \"" << (needle.empty() ? "taken" : needle) << "\", got \""
		          << (answer.empty() ? "taken" : answer) << "\"" << std::endl;
		failures++;
	}
}

int TestMain() {
	Child a {"quack--acme--db--bi--1", std::string(32, '\x11')};
	Child b {"quack--acme--db--bi--2", std::string(32, '\x22')};
	Child c {"quack--acme--db--bi--3", std::string(32, '\x33')};
	a.Start(0);
	b.Start(0);
	c.Start(0);
	const std::string run = "11111111111111111111111111111111";

	// Every receiver opens the run: exchange 1 hashed over three partitions (one per node, every node sends),
	// exchange 2 broadcast from a, exchange 3 gathered on a from b and c.
	std::vector<std::string> everyone {a.id, b.id, c.id};
	Open(a, run, {{1, {0}, everyone}, {2, {0}, {a.id}}, {3, {0}, {b.id, c.id}}});
	Open(b, run, {{1, {1}, everyone}, {2, {0}, {a.id}}});
	Open(c, run, {{1, {2}, everyone}, {2, {0}, {a.id}}});

	// ---- a hash exchange: each producer streams each partition to its owner, its own included.
	std::map<std::string, std::pair<int64_t, int64_t>> ranges {{a.id, {0, 40000}}, {b.id, {40000, 70000}},
	                                                            {c.id, {70000, 90000}}};
	for (auto *producer : {&a, &b, &c}) {
		auto range = ranges[producer->id];
		Install(*producer, "u",
		        ProducerHandle(*producer, run, 1, 3,
		                       {To(a, *producer, run, 1, {0}), To(b, *producer, run, 1, {1}), To(c, *producer, run, 1, {2})}),
		        "producer " + producer->id);
		auto sent = Ok(*producer, "u", Send(run, 1, 3, range.first, range.second), "producer " + producer->id);
		Expect(sent.rows.size() == 3, "producer " + producer->id + " answers each partition");
		for (int64_t p = 0; p < 3 && p < static_cast<int64_t>(sent.rows.size()); p++) {
			Expect(sent.rows[p][2] == std::to_string(Expected(range.first, range.second, 3, p).first),
			       "producer " + producer->id + " counts partition " + std::to_string(p));
		}
	}
	// Each owner counts each producer's rows in its partition.
	auto hashed_from = [&](int64_t p) {
		std::vector<qod::StageSender> senders;
		for (auto *producer : {&a, &b, &c}) {
			auto range = ranges[producer->id];
			senders.push_back({producer->id, Expected(range.first, range.second, 3, p).first});
		}
		return senders;
	};
	Child *owners[] = {&a, &b, &c};
	for (int64_t p = 0; p < 3; p++) {
		ExpectRead(*owners[p], run, 1, p, hashed_from(p), Expected(0, 90000, 3, p),
		           "partition " + std::to_string(p) + " of a hash exchange");
	}

	// ---- a broadcast: partition 0 reaches every receiving node.
	Install(a, "u", ProducerHandle(a, run, 2, 1, {To(a, a, run, 2, {0}), To(b, a, run, 2, {0}), To(c, a, run, 2, {0})}),
	        "a broadcast producer");
	Ok(a, "u", Send(run, 2, 1, 0, 5000), "a broadcast");
	for (auto *receiver : {&a, &b, &c}) {
		ExpectRead(*receiver, run, 2, 0, {{a.id, 5000}}, Expected(0, 5000, 1, 0), "the broadcast on " + receiver->id);
	}

	// ---- a gather: two producers into a's single partition.
	Install(b, "u", ProducerHandle(b, run, 3, 1, {To(a, b, run, 3, {0})}), "a gather producer on b");
	Ok(b, "u", Send(run, 3, 1, 0, 3000), "b's part of the gather");
	Install(c, "u", ProducerHandle(c, run, 3, 1, {To(a, c, run, 3, {0})}), "a gather producer on c");
	Ok(c, "u", Send(run, 3, 1, 3000, 7000), "c's part of the gather");
	// A count that moves a row from b to c keeps the sum and is refused: each sender is held to its own count.
	ExpectIncomplete(a, run, 3, 0, {{b.id, 2999}, {c.id, 4001}}, "the gather counted with a row moved between senders");
	ExpectRead(a, run, 3, 0, {{b.id, 3000}, {c.id, 4000}}, Expected(0, 7000, 1, 0), "the gather on a");

	// ---- a column the exchange does not carry is refused before anything is sent.
	Install(a, "u", ProducerHandle(a, run, 2, 1, {To(b, a, run, 2, {0})}), "a producer of an ENUM");
	Refused(a, "u",
	        "SELECT * FROM system.main.qod_exchange_send((SELECT 'x'::ENUM('x', 'y') AS c0, 0::BIGINT AS p), " +
	            Quoted(run) + ", [2])",
	        "QoD: qod_exchange_send cannot carry a column of type ENUM('x', 'y') to another node", "an ENUM column");

	// ---- credentials over the wire: a stream is taken only with a credential this receiver admits.
	const std::string run2 = "22222222222222222222222222222222";
	Open(b, run2, {{1, {0, 1}, {a.id}}, {20, {0}, {a.id}}});
	// The last row overflows Arrow's interval; earlier batches of the same stream must be discarded.
	Install(a, "u", ProducerHandle(a, run2, 20, 1, {To(b, a, run2, 20, {0})}), "an interval producer");
	Refused(a, "u",
	        "SELECT * FROM system.main.qod_exchange_send((SELECT to_microseconds(CASE WHEN i = 4096 THEN "
	        "10000000000000000 ELSE i END) AS c0, 0::BIGINT AS p FROM range(4097) t(i)), " +
	            Quoted(run2) + ", [20])",
	        std::string(qod::kExchangeSendFailed) + ": " + b.id + ": QoD: INTERVAL time component",
	        "an interval outside the Arrow range triggers a failed send");
	Install(b, "u", ConsumerHandle(b, run2, 20, 0, {{a.id, 0}}), "the refused interval's consumer");
	auto empty = Ok(b, "u",
	                "SELECT count(*) FROM system.main.qod_input(" + Quoted(run2) +
	                    ", 20, 0, CAST(NULL AS STRUCT(c0 INTERVAL)))",
	                "the incomplete interval stream");
	Expect(empty.rows == std::vector<std::vector<std::string>> {{"0"}}, "the refused interval stream published no rows");
	LocalRows local;
	CredentialSpec granted {run2, 1, {0}};
	auto taken = TransportSend(local, b, Credential(b, a.id, granted), 0,
	                           "SELECT i::BIGINT AS c0, 'w' AS c1 FROM range(100) t(i)");
	Expect(taken.empty(), "a stream under a valid credential: " + taken);
	auto refused = std::string("QoD: exchange credential refused: ");
	ExpectTransportRefused(local, b, Credential(b, a.id, granted, a.key), 0,
	                       refused + "bad exchange token: MAC does not verify", "a credential under another key");
	ExpectTransportRefused(local, b, Credential(c, a.id, granted, b.key), 0,
	                       refused + "bad exchange token: for another node", "a credential for another node");
	// Expired a second ago: one that expires a millisecond after its mint can still be admitted, and is then
	// refused when its rows are delivered.
	const auto expired = Credential(b, a.id, {run2, 1, {0}, -1000});
	ExpectTransportRefused(local, b, expired, 0, refused + "bad exchange token: expired", "an expired credential");
	ExpectTransportRefused(local, b, Credential(b, a.id, granted), 1, refused + "it does not name the partition",
	                       "a partition the credential does not name");
	ExpectTransportRefused(local, b, Credential(b, a.id, {run2, 1, {2}}), 2,
	                       refused + "the partition is not one this node owns", "a partition the node does not own");
	ExpectTransportRefused(local, b, Credential(b, c.id, granted), 0,
	                       refused + "the sender is not one this exchange expects", "a sender the run does not expect");
	ExpectTransportRefused(local, b, Credential(b, a.id, {"33333333333333333333333333333333", 1, {0}}), 0,
	                       refused + "the run is not open on this node", "a run the node did not open");
	auto tampered = Credential(b, a.id, granted);
	tampered[tampered.size() - 1] = tampered.back() == '0' ? '1' : '0';
	ExpectTransportRefused(local, b, tampered, 0, refused + "bad exchange token: MAC does not verify", "a tampered MAC");

	// ---- a stream without a valid credential is refused at its headers, before any message is read, even when
	// its first message's prefix announces 1 GiB: the receiver advertises a 4 MiB stream window, opens it no
	// further and takes no more of the stream than that, however many such streams one connection carries.
	const int64_t stream_window = qod::kExchangeStreamWindowBytes;
	Expect(stream_window == 4 * 1024 * 1024, "the exchange's stream window is 4 MiB");
	const std::vector<std::pair<std::string, std::string>> unadmitted {
	    {"", "no credential"},
	    {tampered, "a tampered credential"},
	    {expired, "an expired credential"},
	    {Credential(c, a.id, granted, b.key), "a credential for another node"},
	    {Credential(b, a.id, {run2, 5, {0}}), "a credential for another exchange"}};
	for (auto &[credential, what] : unadmitted) {
		auto put = PutsAnnouncing1GiB(b, credential, 1, 1);
		Expect(put.ended == 1 && put.most_sent < (int64_t(1) << 30),
		       what + ": the stream is ended before its message arrived (after " + std::to_string(put.most_sent) +
		           " bytes)");
		Expect(put.refused == 1, what + ": refused as a credential");
		Expect(put.windows_set > 0 && put.smallest_window == stream_window && put.window == stream_window,
		       what + ": the stream window advertised is 4 MiB (" + std::to_string(put.window) + ")");
		Expect(put.stream_updates == 0, what + ": the stream's window is opened no further");
		Expect(put.most_sent <= stream_window, what + ": at most 4 MiB taken (" + std::to_string(put.most_sent) + ")");
	}
	// 512 on one connection, 16 open at once: every SETTINGS frame keeps the window at 4 MiB (gRPC's default
	// grows it with the connection's traffic), so no stream takes more. The receiver's resident memory is printed,
	// not pinned: how much the allocator keeps varies too much from run to run and from one libc to another.
	auto flood = PutsAnnouncing1GiB(b, "", 512, 16);
	Expect(flood.ended == 512 && !flood.goaway, "512 streams on one connection are each ended (" +
	                                                std::to_string(flood.ended) + " after " +
	                                                std::to_string(flood.milliseconds) + " ms: " + flood.end + ")");
	Expect(flood.windows_set > 0 && flood.smallest_window == stream_window && flood.window == stream_window,
	       "every stream window the connection's SETTINGS set is 4 MiB (" + std::to_string(flood.smallest_window) +
	           " to " + std::to_string(flood.window) + ")");
	Expect(flood.stream_updates == 0, "no window of those streams is opened further");
	Expect(flood.most_sent <= stream_window,
	       "no stream of those takes more than 4 MiB (" + std::to_string(flood.most_sent) + ")");
	std::cerr << "refused-stream flood: the receiver's resident memory rose by "
	          << (flood.resident_peak - flood.resident_before) / 1024 << " KiB" << std::endl;
	ExpectRead(b, run2, 1, 0, {{a.id, 100}}, Expected(0, 100, 1, 0), "refused streams appended nothing");

	// ---- streams cut short or malformed append nothing.
	Open(b, run2, {{7, {0}, {a.id}}});
	auto raw = Credential(b, a.id, {run2, 7, {0}});
	ExpectRaw(RawStream(b, raw, StreamCmd(0), 3, "none"),
	          "QoD: exchange stream incomplete: it ended without its row count", "a stream without its row count");
	ExpectRaw(RawStream(b, raw, StreamCmd(0), 3, "250"),
	          "QoD: exchange stream incomplete: 300 rows arrived, the sender counted 250", "a stream counting short");
	ExpectRaw(RawStream(b, raw, StreamCmd(0), 2, "after"),
	          "QoD: exchange stream refused: a message follows its row count", "a batch after the row count");
	ExpectRaw(RawStream(b, raw, "", 1, "100", true),
	          "QoD: exchange stream refused: its descriptor is not an exchange stream's", "a path descriptor");
	ExpectRaw(RawStream(b, raw, "{\"partition\":\"0\",\"v\":1}", 1, "100"),
	          "QoD: exchange stream refused: its descriptor is not an exchange stream's", "a malformed descriptor");
	ExpectRaw(RawStream(b, raw, StreamCmd(1), 1, "100"),
	          "QoD: exchange stream refused: its descriptor names another partition than its headers",
	          "a descriptor naming another partition than the headers");
	// An admitted sender's malformed batch is refused before any of it is read into DuckDB.
	Open(b, run2, {{12, {0}, {a.id}}, {13, {0}, {a.id}}});
	ExpectRaw(RawMalformed(b, Credential(b, a.id, {run2, 12, {0}}), "length"),
	          "QoD: exchange stream refused: a malformed batch: ", "a batch longer than its columns");
	ExpectIncomplete(b, run2, 12, 0, {{a.id, 1000}}, "a partition whose only batch was longer than its columns");
	// Refused in a fixed text: Arrow's own reason can quote a cell (a decimal past its precision).
	const std::string malformed =
	    "QoD: exchange stream refused: a malformed batch: its arrays do not match their declared layout";
	auto offsets = RawMalformed(b, Credential(b, a.id, {run2, 13, {0}}), "offsets");
	ExpectRaw(offsets, malformed, "a batch whose offsets point past its data");
	Expect(offsets.find("ffset") == std::string::npos,
	       "a malformed batch's refusal quotes nothing of Arrow's reason (" + offsets + ")");
	ExpectIncomplete(b, run2, 13, 0, {{a.id, 2}}, "a partition whose only batch had offsets past its data");
	// The partition is read only once the whole stream below arrived: a partition read takes no more rows.
	ExpectRaw(RawStream(b, raw, StreamCmd(0), 2, "200"), "", "a raw stream with its row count");
	Install(b, "u", ConsumerHandle(b, run2, 7, 0, {{a.id, 200}}), "a consumer of the whole raw stream");
	auto whole = Ok(b, "u", "SELECT count(*) FROM system.main.qod_input(" + Quoted(run2) +
	                            ", 7, 0, CAST(NULL AS STRUCT(\"c0\" BIGINT)))",
	                "the whole raw stream");
	Expect(whole.rows.size() == 1 && whole.rows[0][0] == "200",
	       "a whole stream is appended, and no cut stream appended a row");

	// ---- the message bound: an admitted sender's message past it is refused; the exchange's own sender splits a
	// batch past it and fails the send of a row past it cleanly, on its uncompressed size whatever the codec. An
	// admitted stream is not held to the stream window: its messages, each larger than the window, arrive whole, 80 MB
	// of them on one stream, sent uncompressed so that its messages are that large on the wire.
	Open(b, run2, {{8, {0}, {a.id}}, {9, {0}, {a.id}}, {10, {0}, {a.id}}, {11, {0}, {a.id}}});
	auto wide = TransportSend(local, b, Credential(b, a.id, {run2, 11, {0}}), 0,
	                          "SELECT i::BIGINT AS c0, repeat('x', 40000) AS c1 FROM range(2000) t(i)",
	                          qod::ExchangeCodec::NONE);
	Expect(wide.empty(), "80 MB on one admitted stream are sent: " + wide);
	ExpectRead(b, run2, 11, 0, {{a.id, 2000}}, Expected(0, 2000, 1, 0), "80 MB on one admitted stream");
	ExpectRaw(RawLarge(b, Credential(b, a.id, {run2, 10, {0}}), qod::kMaxExchangeMessageBytes + 1024),
	          "larger than max", "an admitted sender's message past the bound");
	ExpectIncomplete(b, run2, 10, 0, {{a.id, 1}}, "a partition whose only message was past the bound");
	auto split = TransportSend(local, b, Credential(b, a.id, {run2, 8, {0}}), 0,
	                           "SELECT i::BIGINT AS c0, repeat('x', 40000) AS c1 FROM range(2048) t(i)");
	Expect(split.empty(), "a batch past the message bound is sent: " + split);
	ExpectRead(b, run2, 8, 0, {{a.id, 2048}}, Expected(0, 2048, 1, 0), "a batch past the message bound");
	Install(a, "u", ProducerHandle(a, run2, 9, 1, {To(b, a, run2, 9, {0})}), "a producer of a row past the bound");
	auto past = Sql(a, "u",
	                "SELECT * FROM system.main.qod_exchange_send((SELECT 0::BIGINT AS c0, repeat('x', " +
	                    std::to_string(qod::kMaxExchangeMessageBytes) + ") AS c1, 0::BIGINT AS p), " + Quoted(run2) +
	                    ", [9])");
	Expect(past.error.find(std::string(qod::kExchangeSendFailed) + ": " + b.id + ": a row takes ") != std::string::npos &&
	           past.error.find(" bytes, past the exchange's bound of 67108864 bytes per message") != std::string::npos,
	       "a row past the message bound fails its send: " + (past.error.empty() ? "it was sent" : past.error));
	ExpectIncomplete(b, run2, 9, 0, {{a.id, 1}}, "a partition whose only row was past the bound");

	// ---- compressed streams: each codec's stream arrives whole and reads back as sent, and its send says the bytes it
	// put on the wire.
	Open(b, run2, {{14, {0}, {a.id}}, {15, {0}, {a.id}}, {16, {0}, {a.id}}});
	int64_t compressed = 14;
	int64_t wire[3] = {-1, -1, -1};
	for (auto &named : std::vector<std::pair<std::string, qod::ExchangeCodec>> {
	         {"lz4", qod::ExchangeCodec::LZ4}, {"zstd", qod::ExchangeCodec::ZSTD}, {"none", qod::ExchangeCodec::NONE}}) {
		auto sent = TransportSend(local, b, Credential(b, a.id, {run2, compressed, {0}}), 0,
		                          "SELECT i::BIGINT AS c0, repeat('x', 1000) AS c1 FROM range(2000) t(i)",
		                          named.second, &wire[compressed - 14]);
		Expect(sent.empty(), "a stream compressed with " + named.first + " is sent: " + sent);
		ExpectRead(b, run2, compressed, 0, {{a.id, 2000}}, Expected(0, 2000, 1, 0),
		           "a stream compressed with " + named.first);
		compressed++;
	}
	// The same 2 MB of repeated text: LZ4 and ZSTD put far fewer bytes on the wire than no compression, which puts
	// at least the rows' own bytes there, and ZSTD fewer than LZ4 (so a swapped codec mapping shows).
	Expect(wire[0] > 0 && wire[1] > 0 && wire[0] * 4 < wire[2] && wire[1] * 4 < wire[2] && wire[2] >= 2000 * 1000 &&
	           wire[1] < wire[0],
	       "wire bytes: lz4 " + std::to_string(wire[0]) + ", zstd " + std::to_string(wire[1]) + ", none " +
	           std::to_string(wire[2]));
	// A row past the bound uncompressed fails its send under every codec, however small it compresses: the receiver
	// allocates each message's uncompressed size.
	Open(b, run2, {{17, {0}, {a.id}}, {18, {0}, {a.id}}});
	int64_t bounded = 17;
	for (std::string codec : {"lz4", "zstd"}) {
		Install(a, "u", ProducerHandle(a, run2, bounded, 1, {To(b, a, run2, bounded, {0})}, codec),
		        "a producer of a row past the bound, compressed with " + codec);
		auto refused = Sql(a, "u",
		                   "SELECT * FROM system.main.qod_exchange_send((SELECT 0::BIGINT AS c0, repeat('x', " +
		                       std::to_string(qod::kMaxExchangeMessageBytes) + ") AS c1, 0::BIGINT AS p), " +
		                       Quoted(run2) + ", [" + std::to_string(bounded) + "])");
		Expect(refused.error.find(std::string(qod::kExchangeSendFailed) + ": " + b.id + ": a row takes ") !=
		               std::string::npos &&
		           refused.error.find(" bytes, past the exchange's bound of 67108864 bytes per message") !=
		               std::string::npos,
		       "a row past the uncompressed bound fails its send under " + codec + ": " +
		           (refused.error.empty() ? "it was sent" : refused.error));
		ExpectIncomplete(b, run2, bounded, 0, {{a.id, 1}},
		                 "a partition whose only row was past the uncompressed bound under " + codec);
		bounded++;
	}

	// ---- a receiver that restarts holds no run: its partitions read incomplete, streams to it are refused.
	const std::string run3 = "44444444444444444444444444444444";
	Open(c, run3, {{1, {0}, {a.id}}});
	Install(a, "u", ProducerHandle(a, run3, 1, 1, {To(c, a, run3, 1, {0})}), "a producer to c");
	Ok(a, "u", Send(run3, 1, 1, 0, 1000), "a send before c restarts");
	auto c_port = c.port;
	c.Kill();
	c.Start(c_port);
	Expect(c.port == c_port, "c serves on its port again");
	ExpectIncomplete(c, run3, 1, 0, {{a.id, 1000}}, "a restarted receiver's partition");
	Install(a, "u", ProducerHandle(a, run3, 1, 1, {To(c, a, run3, 1, {0})}), "a producer to the restarted c");
	Refused(a, "u", Send(run3, 1, 1, 0, 10),
	        std::string(qod::kExchangeSendFailed) + ": " + c.id +
	            ": QoD: exchange credential refused: the run is not open on this node",
	        "a send to a restarted receiver");

	// ---- expiry: the node's own sweeper drops a run whose directive expired, rows and all.
	const std::string run4 = "55555555555555555555555555555555";
	Open(c, run4, {{1, {0}, {a.id}}}, 1500);
	Install(a, "u", ProducerHandle(a, run4, 1, 1, {To(c, a, run4, 1, {0})}), "a producer of an expiring run");
	Ok(a, "u", Send(run4, 1, 1, 0, 10), "a send before the expiry");
	std::this_thread::sleep_for(std::chrono::milliseconds(2000));
	ExpectClosed(c, run4, 1, 0, {{a.id, 10}}, "an expired run's partition");
	Install(a, "u", ProducerHandle(a, run4, 1, 1, {To(c, a, run4, 1, {0})}), "a producer after the expiry");
	Refused(a, "u", Send(run4, 1, 1, 0, 10), "QoD: exchange credential refused: the run is not open on this node",
	        "a send into an expired run");

	// ---- close drops a run's rows on the node it runs on, and the run takes no task there afterwards.
	Install(a, "sys", HandleFor(a, "system", true), "the system principal on a");
	auto closed =
	    Ok(a, "sys", "SELECT * FROM system.main.qod_exchange_close(" + Quoted(run) + ")", "closing the run on a");
	Expect(closed.rows.size() == 1 && closed.rows[0][1] == "3", "a held three partitions of the run");
	ExpectClosed(a, run, 1, 0, hashed_from(0), "a closed run's partition");
	ExpectRead(b, run, 1, 1, hashed_from(1), Expected(0, 90000, 3, 1), "a close on one node leaves the others'");

	// ---- a node without the exchange refuses a send to another node when the task binds.
	Child d {"quack--acme--db--bi--4", std::string(32, '\x44')};
	d.Start(-1);
	Install(d, "u", ProducerHandle(d, run, 1, 3, {To(a, d, run, 1, {0, 1, 2})}), "a producer on a node without exchange");
	Refused(d, "u", Send(run, 1, 3, 0, 10), qod::kNoExchange, "a send from a node without the exchange");

	// ---- a send to a peer that holds its stream ends: on a cancel, whether it blocks writing (the peer reads
	// nothing) or waiting for the answer (it read everything and never answers), and at its credential's expiry.
	const std::string wide_rows = "SELECT i::BIGINT AS c0, repeat('x', 40000) AS c1 FROM range(2000) t(i)";
	const std::string few_rows = "SELECT i::BIGINT AS c0, 'w' AS c1 FROM range(10) t(i)";
	auto unread = SendToWedged(false, 300000, 500, wide_rows);
	Expect(unread.ended && unread.error == "interrupted" && unread.seconds < 5,
	       "a send blocked writing to a peer that reads nothing ends on a cancel (" + unread.error + " after " +
	           std::to_string(unread.seconds) + " s)");
	auto unanswered = SendToWedged(true, 300000, 500, few_rows);
	Expect(unanswered.ended && unanswered.error == "interrupted" && unanswered.seconds < 5,
	       "a send waiting for a peer that never answers ends on a cancel (" + unanswered.error + " after " +
	           std::to_string(unanswered.seconds) + " s)");
	auto expiring = SendToWedged(false, 1000, -1, wide_rows);
	Expect(expiring.ended && expiring.error == "the stream did not finish before its credential expired" &&
	           expiring.seconds < 15,
	       "a send blocked writing to a peer that reads nothing ends at its credential's expiry (" + expiring.error +
	           " after " + std::to_string(expiring.seconds) + " s)");

	// Past the 5 s floor the deadline is the credential's own: one expiring in 7 s ends the send then, not at 5 s.
	auto later = SendToWedged(false, 7000, -1, wide_rows);
	Expect(later.ended && later.error == "the stream did not finish before its credential expired" &&
	           later.seconds > 6.5 && later.seconds < 10,
	       "a send blocked writing ends at its credential's own expiry past the floor (" + later.error + " after " +
	           std::to_string(later.seconds) + " s)");

	std::cerr << "sends to wedged peers ended after " << unread.seconds << " s, " << unanswered.seconds << " s, "
	          << expiring.seconds << " s and " << later.seconds << " s" << std::endl;

	// ---- a node stops while an admitted stream's sender stalls: the server gives its calls a grace, then ends them.
	Child e {"quack--acme--db--bi--5", std::string(32, '\x55')};
	e.Start(0);
	const std::string run5 = "66666666666666666666666666666666";
	Open(e, run5, {{1, {0}, {a.id}}});
	{
		auto client = flight::FlightClient::Connect(flight::Location::ForGrpcTcp("127.0.0.1", e.port).ValueOrDie())
		                  .ValueOrDie();
		auto schema = arrow::schema({arrow::field("c0", arrow::int64())});
		auto put = client->DoPut(Admitted(Credential(e, a.id, {run5, 1, {0}})),
		                         flight::FlightDescriptor::Command(StreamCmd(0)), schema);
		Expect(put.ok(), "a stalling stream starts");
		if (put.ok()) {
			arrow::Int64Builder builder;
			(void)builder.Append(1);
			(void)put->writer->WriteRecordBatch(*arrow::RecordBatch::Make(schema, 1, {builder.Finish().ValueOrDie()}));
			std::this_thread::sleep_for(std::chrono::milliseconds(300));
		}
		auto stopping = std::chrono::steady_clock::now();
		fputs("QUIT\n", e.in);
		fflush(e.in);
		auto stopped = ExitsWithin(e.pid, 15);
		auto took = std::chrono::duration<double>(std::chrono::steady_clock::now() - stopping).count();
		Expect(stopped, "a node stops while an admitted stream's sender stalls (killed after " + std::to_string(took) +
		                    " s)");
		std::cerr << "a node with a stalled stream stopped after " << took << " s" << std::endl;
		fclose(e.in);
		fclose(e.out);
		e.pid = -1;
		if (put.ok()) {
			(void)put->writer->Close();
		}
	}

	a.Quit();
	b.Quit();
	c.Quit();
	d.Quit();
	if (failures != 0) {
		std::cerr << failures << " failure(s)" << std::endl;
		return 1;
	}
	std::cout << "exchange_flight: all passed" << std::endl;
	return 0;
}

} // namespace

int main(int argc, char **argv) {
	self_path = argv[0];
	if (argc == 6 && std::string(argv[1]) == "node") {
		return NodeMain(argv[2], argv[3], std::stoi(argv[4]), std::stoi(argv[5]));
	}
	signal(SIGPIPE, SIG_IGN);
	return TestMain();
}
