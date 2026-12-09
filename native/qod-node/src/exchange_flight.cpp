#include "exchange_flight.hpp"

#include "crypto.hpp"
#include "exchange_codec.hpp"
#include "json.hpp"
#include "json_writer.hpp"

#include "duckdb/common/types/column/column_data_collection.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/connection.hpp"

#include <arrow/buffer.h>
#include <arrow/c/bridge.h>
#include <arrow/flight/client.h>
#include <arrow/flight/server.h>
#include <arrow/flight/server_middleware.h>
#include <arrow/ipc/writer.h>
#include <arrow/record_batch.h>
#include <arrow/util/compression.h>
#include <grpc/impl/channel_arg_names.h>
#include <grpcpp/client_context.h>
#include <grpcpp/server_builder.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <map>
#include <mutex>
#include <stdexcept>
#include <thread>

namespace qod {

namespace flight = arrow::flight;

namespace {

//! The longest stream descriptor a receiver reads: two small members.
constexpr size_t kMaxDescriptorBytes = 256;

//! The key the admission middleware is registered and looked up under.
constexpr const char *kAdmissionKey = "qod-exchange-admission";

//! What a sender leaves of the bound for FlightData's own framing (its field tags and lengths), which Arrow's
//! write limit does not count.
constexpr int64_t kFlightDataFramingBytes = 1024;

//! How long a stopping server lets its calls run before gRPC cancels them: a handler blocked reading a stalled
//! sender's stream would otherwise hold the node at exit.
constexpr auto kShutdownGrace = std::chrono::seconds(3);

//! Keepalive, on both sides of every exchange connection: a ping after 30 s without a frame, the connection closed
//! (its streams failed) when no answer comes within 20 s, so a peer that vanished (a host down, a black-holed
//! route) ends its streams within a minute instead of at the run's expiry. Pings only while calls are open, and
//! no limit on pings without data, since a stalled stream sends none. A server takes a client's ping every 10 s
//! without data (gRPC's default, 5 minutes, would count the client's pings as strikes and close the connection).
constexpr int kKeepaliveTimeMs = 30000;
constexpr int kKeepaliveTimeoutMs = 20000;
constexpr int kMinPingIntervalMs = 10000;

//! How often a send looks for its statement's cancel or deadline while a call blocks.
constexpr auto kCancelPoll = std::chrono::milliseconds(50);

//! The least time a send is given whatever its credential says, so a credential already past its expiry still
//! reads the receiver's own refusal rather than a deadline.
constexpr int64_t kMinSendTimeoutMs = 5000;

//! The text of a failed status, without what Arrow and gRPC append after it.
std::string Message(const arrow::Status &status) {
	auto text = status.message();
	for (auto *tail : {". gRPC client debug context", ". Client context:", ". Detail:"}) {
		auto cut = text.find(tail);
		if (cut != std::string::npos) {
			text = text.substr(0, cut);
		}
	}
	return text;
}

void Check(const arrow::Status &status) {
	if (!status.ok()) {
		throw std::runtime_error(Message(status));
	}
}

template <class T>
T Check(arrow::Result<T> result) {
	Check(result.status());
	return std::move(result).ValueOrDie();
}

std::string RowCount(int64_t rows) {
	return CanonicalJson(JsonObject({{"rows", JsonInt(rows)}}));
}

//! Releases a C schema it was handed, whatever happens.
struct SchemaGuard {
	ArrowSchema schema;
	SchemaGuard() {
		schema.release = nullptr;
	}
	~SchemaGuard() {
		if (schema.release) {
			schema.release(&schema);
		}
	}
};

//! A refusal of the stream before or while reading it: never more than "QoD: ..." text.
[[noreturn]] void Refuse(const std::string &why) {
	throw std::invalid_argument("QoD: exchange stream refused: " + why);
}

//! The partition a stream's descriptor names.
int64_t ReadDescriptor(const flight::FlightDescriptor &descriptor) {
	if (descriptor.type != flight::FlightDescriptor::CMD || descriptor.cmd.size() > kMaxDescriptorBytes) {
		Refuse("its descriptor is not an exchange stream's");
	}
	try {
		auto json = ParseJson(descriptor.cmd);
		if (json.kind != JsonValue::Kind::OBJECT || json.object.size() != 2 ||
		    json.Get("v", JsonValue::Kind::INTEGER).integer != kExchangeStreamVersion) {
			Refuse("its descriptor is not an exchange stream's");
		}
		return json.Get("partition", JsonValue::Kind::INTEGER).integer;
	} catch (std::invalid_argument &error) {
		if (std::string(error.what()).rfind("QoD:", 0) == 0) {
			throw;
		}
		Refuse("its descriptor is not an exchange stream's");
	}
}

//! The one value of header `name`, or a refusal naming what the stream lacks.
std::string OneHeader(const flight::CallHeaders &headers, const char *name, const std::string &what) {
	auto [first, last] = headers.equal_range(name);
	if (first == last || std::next(first) != last) {
		throw std::invalid_argument(std::string(kCredentialRefused) + ": the stream does not carry one " + what);
	}
	return std::string(first->second);
}

//! What a stream's headers admitted, kept for its handler.
class Admission : public flight::ServerMiddleware {
public:
	Admission(ExchangeCredential credential, int64_t partition)
	    : credential(std::move(credential)), partition(partition) {
	}
	std::string name() const override {
		return kAdmissionKey;
	}
	void SendingHeaders(flight::AddCallHeaders *) override {
	}
	void CallCompleted(const arrow::Status &) override {
	}

	const ExchangeCredential credential;
	const int64_t partition;
};

//! Admits a call from its headers when it starts: before the handler runs and before any message is read, so a
//! refused peer's message stays in gRPC's stream window, unread, until the call ends.
class AdmissionFactory : public flight::ServerMiddlewareFactory {
public:
	explicit AdmissionFactory(std::shared_ptr<ExchangeNode> node) : node_(std::move(node)) {
	}

	arrow::Status StartCall(const flight::CallInfo &info, const flight::ServerCallContext &context,
	                        std::shared_ptr<flight::ServerMiddleware> *middleware) override {
		if (info.method != flight::FlightMethod::DoPut) {
			return Unauthenticated("QoD: exchange call refused: the exchange serves DoPut streams only");
		}
		try {
			auto &headers = context.incoming_headers();
			auto credential = OneHeader(headers, kExchangeCredentialHeader, "credential");
			auto partition_text = OneHeader(headers, kExchangePartitionHeader, "partition");
			if (partition_text.empty() || partition_text.size() > 18 ||
			    partition_text.find_first_not_of("0123456789") != std::string::npos) {
				throw std::invalid_argument(std::string(kCredentialRefused) + ": the stream does not carry one partition");
			}
			auto partition = std::stoll(partition_text);
			*middleware = std::make_shared<Admission>(node_->Admit(credential, partition), partition);
			return arrow::Status::OK();
		} catch (std::exception &error) {
			std::string text = error.what();
			return Unauthenticated(text.rfind("QoD:", 0) == 0 ? text : std::string(kCredentialRefused) + ": " + text);
		}
	}

private:
	static arrow::Status Unauthenticated(const std::string &text) {
		return flight::MakeFlightError(flight::FlightStatusCode::Unauthenticated, text);
	}

	std::shared_ptr<ExchangeNode> node_;
};

class Receiver : public flight::FlightServerBase {
public:
	Receiver(duckdb::DatabaseInstance &db, std::shared_ptr<ExchangeNode> node) : db_(db), node_(std::move(node)) {
	}

	arrow::Status DoPut(const flight::ServerCallContext &context, std::unique_ptr<flight::FlightMessageReader> reader,
	                    std::unique_ptr<flight::FlightMetadataWriter> writer) override {
		try {
			// Every call reaching a handler was admitted (AdmissionFactory refuses the others).
			auto *admission = static_cast<Admission *>(context.GetMiddleware(kAdmissionKey));
			if (!admission) {
				Refuse("it was not admitted");
			}
			Receive(*admission, *reader, *writer);
			return arrow::Status::OK();
		} catch (std::exception &error) {
			std::string text = error.what();
			if (text.rfind("QoD:", 0) != 0) {
				text = "QoD: exchange stream refused: " + text;
			}
			return arrow::Status::Invalid(text);
		}
	}

private:
	void Receive(const Admission &admission, flight::FlightMessageReader &reader, flight::FlightMetadataWriter &writer) {
		if (ReadDescriptor(reader.descriptor()) != admission.partition) {
			Refuse("its descriptor names another partition than its headers");
		}
		auto schema = Check(reader.GetSchema());
		SchemaGuard exported;
		Check(arrow::ExportSchema(*schema, &exported.schema));
		duckdb::Connection connection(db_);
		ArrowRowReader rows_reader(*connection.context, exported.schema);
		duckdb::ColumnDataCollection rows(node_->Store().Buffers(), rows_reader.Types());
		int64_t counted = -1;
		while (true) {
			// A stream cut short ends the reader; a message it cannot decode fails it (Arrow's IPC reader checks a
			// message's layout against the batch it declares). What it leaves, ValidateFull checks below: DuckDB's
			// Arrow scan trusts every length and offset it is handed.
			auto next = reader.Next();
			if (!next.ok()) {
				// Every failed read reads "a malformed batch", a server-side cancel and a message past the size limit
				// included, so callers match on the "QoD: exchange stream refused:" prefix, never on what follows.
				Refuse("a malformed batch: " + Message(next.status()));
			}
			auto chunk = Check(std::move(next));
			if (!chunk.data && !chunk.app_metadata) {
				break;
			}
			if (counted >= 0) {
				Refuse("a message follows its row count");
			}
			if (chunk.data) {
				if (chunk.app_metadata) {
					Refuse("a batch carries metadata");
				}
				// A fixed reason: ValidateFull's own can quote a cell ("Decimal value <v> does not fit ...").
				if (!chunk.data->ValidateFull().ok()) {
					Refuse("a malformed batch: its arrays do not match their declared layout");
				}
				ArrowArray array;
				array.release = nullptr;
				Check(arrow::ExportRecordBatch(*chunk.data, &array));
				rows_reader.Append(array, rows);
				continue;
			}
			try {
				auto json = ParseJson(chunk.app_metadata->ToString());
				counted = json.Get("rows", JsonValue::Kind::INTEGER).integer;
			} catch (std::invalid_argument &) {
				Refuse("its row count is malformed");
			}
			if (counted < 0) {
				Refuse("its row count is malformed");
			}
		}
		if (counted < 0) {
			throw std::invalid_argument("QoD: exchange stream incomplete: it ended without its row count");
		}
		auto arrived = static_cast<int64_t>(rows.Count());
		if (arrived != counted) {
			throw std::invalid_argument("QoD: exchange stream incomplete: " + std::to_string(arrived) +
			                            " rows arrived, the sender counted " + std::to_string(counted));
		}
		node_->Deliver(admission.credential, admission.partition, rows);
		Check(writer.WriteMetadata(*arrow::Buffer::FromString(RowCount(counted))));
	}

	duckdb::DatabaseInstance &db_;
	std::shared_ptr<ExchangeNode> node_;
};

class FlightExchangeServer : public ExchangeServer {
public:
	explicit FlightExchangeServer(std::unique_ptr<Receiver> receiver) : receiver_(std::move(receiver)) {
	}
	~FlightExchangeServer() override {
		Shutdown();
	}
	int Port() const override {
		return receiver_->port();
	}
	void Shutdown() override {
		std::lock_guard<std::mutex> lock(mutex_);
		if (!stopped_) {
			stopped_ = true;
			// Past the grace gRPC cancels the calls still running, so a handler blocked on a stalled sender
			// returns and Wait does too.
			auto deadline = std::chrono::system_clock::now() + kShutdownGrace;
			(void)receiver_->Shutdown(&deadline);
			(void)receiver_->Wait();
		}
	}

private:
	std::unique_ptr<Receiver> receiver_;
	std::mutex mutex_;
	bool stopped_ = false;
};

//! When `credential` expires: its payload's `expires`, read without checking its MAC (the receiver checks it), or
//! -1 when it does not read as a credential.
int64_t CredentialExpiry(const std::string &credential) {
	try {
		auto dot = credential.find('.');
		if (dot == std::string::npos) {
			return -1;
		}
		auto json = ParseJson(FromBase64Url(credential.substr(0, dot)));
		return json.kind == JsonValue::Kind::OBJECT ? json.Get("expires", JsonValue::Kind::INTEGER).integer : -1;
	} catch (std::exception &) {
		return -1;
	}
}

//! Whether `context`'s statement was cancelled or passed DuckDB's own deadline.
bool Interrupted(const duckdb::ClientContext &context) {
	try {
		context.BlockingInterruptCheck();
		return false;
	} catch (duckdb::InterruptException &) {
		return true;
	}
}

//! Where gRPC's constructor of a client call's context, on this thread, leaves it (CallCapture). Arrow's DoPut
//! exposes no cancel, and only ClientContext::TryCancel ends a call blocked writing (flow control) or reading.
//! This assumes Arrow 26's DoPut constructs exactly one grpc::ClientContext, on the calling thread (in its
//! ClientRpc), and only the first one constructed while the capture is armed is kept: re-check it at every Arrow
//! pin bump.
thread_local std::atomic<grpc::ClientContext *> *starting_call = nullptr;

class CallCapture : public grpc::ClientContext::GlobalCallbacks {
public:
	void DefaultConstructor(grpc::ClientContext *context) override {
		if (starting_call) {
			grpc::ClientContext *none = nullptr;
			starting_call->compare_exchange_strong(none, context);
		}
	}
	void Destructor(grpc::ClientContext *) override {
	}

	//! Registers the capture once per process (gRPC takes one set of global callbacks).
	static void Install() {
		static std::once_flag once;
		std::call_once(once, [] { grpc::ClientContext::SetGlobalCallbacks(new CallCapture()); });
	}
};

//! Arms the capture into `slot` for this thread while it lives, and disarms it however the scope ends.
class CaptureScope {
public:
	explicit CaptureScope(std::atomic<grpc::ClientContext *> &slot) {
		starting_call = &slot;
	}
	~CaptureScope() {
		starting_call = nullptr;
	}
	CaptureScope(const CaptureScope &) = delete;
	CaptureScope &operator=(const CaptureScope &) = delete;
};

//! Cancels `call` once `context`'s statement is cancelled or passes its deadline, polling every kCancelPoll from a
//! thread of its own, until destroyed. It must be destroyed before the call's context is.
class CancelWatch {
public:
	CancelWatch(const duckdb::ClientContext &context, grpc::ClientContext *call)
	    : thread_([this, &context, call] { Run(context, call); }) {
	}
	~CancelWatch() {
		{
			std::lock_guard<std::mutex> lock(mutex_);
			done_ = true;
		}
		wake_.notify_all();
		thread_.join();
	}

private:
	void Run(const duckdb::ClientContext &context, grpc::ClientContext *call) {
		std::unique_lock<std::mutex> lock(mutex_);
		while (!done_) {
			if (call && Interrupted(context)) {
				call->TryCancel();
				return;
			}
			wake_.wait_for(lock, kCancelPoll);
		}
	}

	std::mutex mutex_;
	std::condition_variable wake_;
	bool done_ = false;
	std::thread thread_;
};

class FlightTransport : public ExchangeTransport {
public:
	int64_t Send(duckdb::ClientContext &context, const std::string &address, const std::string &credential,
	             int64_t partition, duckdb::ColumnDataCollection &rows, ExchangeCodec codec) override {
		auto client = ClientFor(address);
		ArrowRowWriter writer(context, rows.Types());
		SchemaGuard exported;
		writer.Schema(exported.schema);
		auto schema = Check(arrow::ImportSchema(&exported.schema));
		auto descriptor = flight::FlightDescriptor::Command(
		    CanonicalJson(JsonObject({{"partition", JsonInt(partition)}, {"v", JsonInt(kExchangeStreamVersion)}})));
		// The receiver admits the stream from these headers before it reads a message.
		flight::FlightCallOptions call;
		call.headers.emplace_back(kExchangeCredentialHeader, credential);
		call.headers.emplace_back(kExchangePartitionHeader, std::to_string(partition));
		// Arrow IPC body compression of every record batch; the receiver's reader decompresses whatever it reads.
		if (codec != ExchangeCodec::NONE) {
			auto compression = codec == ExchangeCodec::ZSTD ? arrow::Compression::ZSTD : arrow::Compression::LZ4_FRAME;
			call.write_options.codec = std::shared_ptr<arrow::util::Codec>(Check(arrow::util::Codec::Create(compression)));
		}
		// The stream ends by the credential's expiry (the run's) at the latest, whatever the receiver does.
		auto expires = CredentialExpiry(credential);
		auto now = std::chrono::duration_cast<std::chrono::milliseconds>(
		               std::chrono::system_clock::now().time_since_epoch())
		               .count();
		auto left = expires < 0 ? kMaxExchangeLifetimeMs : expires - now;
		call.timeout = std::chrono::milliseconds(std::max(left, kMinSendTimeoutMs));
		std::atomic<grpc::ClientContext *> started {nullptr};
		CallCapture::Install();
		auto opened = [&] {
			CaptureScope capture(started);
			return client->DoPut(call, descriptor, schema);
		}();
		auto put = Check(std::move(opened));
		// A cancel ends the call wherever it blocks; destroyed before `put`, which holds the call's context.
		CancelWatch watch(context, started.load());
		// The text a failure reads as: an interrupt when the statement was cancelled, the receiver's own status
		// otherwise (a failed write means the receiver ended the stream).
		auto failed = [&](const arrow::Status &status) {
			context.BlockingInterruptCheck();
			auto detail = flight::FlightStatusDetail::UnwrapStatus(status);
			if (detail && detail->code() == flight::FlightStatusCode::TimedOut) {
				return std::runtime_error("the stream did not finish before its credential expired");
			}
			return std::runtime_error(Message(status));
		};
		auto fail = [&](const arrow::Status &status) {
			auto closed = put.writer->Close();
			throw failed(closed.ok() ? status : closed);
		};
		duckdb::ColumnDataScanState scan;
		rows.InitializeScan(scan);
		duckdb::DataChunk chunk;
		rows.InitializeScanChunk(chunk);
		while (rows.Scan(scan, chunk)) {
			if (context.IsInterrupted()) {
				(void)put.writer->Close();
				throw duckdb::InterruptException();
			}
			ArrowArray array;
			array.release = nullptr;
			try {
				writer.Rows(chunk, array);
			} catch (...) {
				// Without the final row count the receiver discards this stream, including earlier batches.
				(void)put.writer->Close();
				throw;
			}
			auto batch = arrow::ImportRecordBatch(&array, schema);
			if (!batch.ok()) {
				fail(batch.status());
			}
			int64_t past = 0;
			auto wrote = WriteBounded(*put.writer, **batch, past);
			if (past > 0) {
				// Nothing of the row was written: the stream ends without its row count, so the receiver
				// appends none of it.
				(void)put.writer->Close();
				throw std::runtime_error("a row takes " + std::to_string(past) + " bytes, past the exchange's bound of " +
				                         std::to_string(kMaxExchangeMessageBytes) + " bytes per message");
			}
			if (!wrote.ok()) {
				fail(wrote);
			}
		}
		auto counted = static_cast<int64_t>(rows.Count());
		auto status = put.writer->WriteMetadata(arrow::Buffer::FromString(RowCount(counted)));
		if (status.ok()) {
			status = put.writer->DoneWriting();
		}
		if (!status.ok()) {
			fail(status);
		}
		std::shared_ptr<arrow::Buffer> ack;
		auto read = put.reader->ReadMetadata(&ack);
		// The record batches' IPC bodies as written, after compression (the schema and metadata messages left out).
		auto wire = put.writer->stats().total_serialized_body_size;
		auto closed = put.writer->Close();
		if (!closed.ok() || !read.ok()) {
			throw failed(closed.ok() ? read : closed);
		}
		if (!ack || ack->ToString() != RowCount(counted)) {
			context.BlockingInterruptCheck();
			throw std::runtime_error("the receiver did not acknowledge the stream's rows");
		}
		return wire;
	}

private:
	//! Writes `batch`, in halves while a half is past the client's write limit, on its uncompressed IPC message
	//! (which the receiver allocates whatever the codec) or on its wire message. A single row past either is not
	//! written: `past` is then that message's size.
	static arrow::Status WriteBounded(flight::FlightStreamWriter &writer, const arrow::RecordBatch &batch,
	                                  int64_t &past) {
		int64_t uncompressed = 0;
		auto sized = arrow::ipc::GetRecordBatchSize(batch, &uncompressed);
		if (!sized.ok()) {
			return sized;
		}
		if (uncompressed > kMaxExchangeMessageBytes - kFlightDataFramingBytes) {
			if (batch.num_rows() <= 1) {
				past = uncompressed;
				return arrow::Status::Invalid("a row past the exchange's message bound");
			}
			return WriteHalves(writer, batch, past);
		}
		auto status = writer.WriteRecordBatch(batch);
		auto too_large = flight::FlightWriteSizeStatusDetail::UnwrapStatus(status);
		if (!too_large) {
			return status;
		}
		if (batch.num_rows() <= 1) {
			past = too_large->actual();
			return status;
		}
		return WriteHalves(writer, batch, past);
	}

	static arrow::Status WriteHalves(flight::FlightStreamWriter &writer, const arrow::RecordBatch &batch,
	                                 int64_t &past) {
		auto half = batch.num_rows() / 2;
		auto first = WriteBounded(writer, *batch.Slice(0, half), past);
		if (!first.ok()) {
			return first;
		}
		return WriteBounded(writer, *batch.Slice(half), past);
	}

	std::shared_ptr<flight::FlightClient> ClientFor(const std::string &address) {
		std::lock_guard<std::mutex> lock(mutex_);
		auto found = clients_.find(address);
		if (found != clients_.end()) {
			return found->second;
		}
		auto colon = address.rfind(':');
		auto location = Check(flight::Location::ForGrpcTcp(address.substr(0, colon), std::stoi(address.substr(colon + 1))));
		auto options = flight::FlightClientOptions::Defaults();
		options.write_size_limit_bytes = kMaxExchangeMessageBytes - kFlightDataFramingBytes;
		options.generic_options.emplace_back(GRPC_ARG_KEEPALIVE_TIME_MS, kKeepaliveTimeMs);
		options.generic_options.emplace_back(GRPC_ARG_KEEPALIVE_TIMEOUT_MS, kKeepaliveTimeoutMs);
		options.generic_options.emplace_back(GRPC_ARG_KEEPALIVE_PERMIT_WITHOUT_CALLS, 0);
		options.generic_options.emplace_back(GRPC_ARG_HTTP2_MAX_PINGS_WITHOUT_DATA, 0);
		std::shared_ptr<flight::FlightClient> client = Check(flight::FlightClient::Connect(location, options));
		clients_.emplace(address, client);
		return client;
	}

	std::mutex mutex_;
	//! One client per peer address: gRPC keeps one connection per client and multiplexes its streams.
	std::map<std::string, std::shared_ptr<flight::FlightClient>> clients_;
};

} // namespace

std::unique_ptr<ExchangeServer> StartExchangeServer(duckdb::DatabaseInstance &db, std::shared_ptr<ExchangeNode> node,
                                                    const std::string &host, int port) {
	auto receiver = std::make_unique<Receiver>(db, node);
	try {
		auto location = Check(flight::Location::ForGrpcTcp(host, port));
		flight::FlightServerOptions options(location);
		options.middleware.emplace_back(kAdmissionKey, std::make_shared<AdmissionFactory>(node));
		options.builder_hook = [](void *hooked) {
			auto *builder = static_cast<grpc::ServerBuilder *>(hooked);
			// Arrow lifts gRPC's receive limit; the exchange bounds the messages of the streams it admitted again.
			builder->SetMaxReceiveMessageSize(static_cast<int>(kMaxExchangeMessageBytes));
			// Every stream's window is fixed. With BDP probing on, gRPC sizes the window of each new stream of a
			// connection from that connection's traffic, so a peer could grow it on its own connection with
			// streams the middleware refuses.
			builder->AddChannelArgument(GRPC_ARG_HTTP2_BDP_PROBE, 0);
			builder->AddChannelArgument(GRPC_ARG_HTTP2_STREAM_LOOKAHEAD_BYTES,
			                            static_cast<int>(kExchangeStreamWindowBytes));
			// A sender that vanished ends its streams (kKeepaliveTimeMs), and a live sender's pings are taken.
			builder->AddChannelArgument(GRPC_ARG_KEEPALIVE_TIME_MS, kKeepaliveTimeMs);
			builder->AddChannelArgument(GRPC_ARG_KEEPALIVE_TIMEOUT_MS, kKeepaliveTimeoutMs);
			builder->AddChannelArgument(GRPC_ARG_HTTP2_MAX_PINGS_WITHOUT_DATA, 0);
			builder->AddChannelArgument(GRPC_ARG_HTTP2_MIN_RECV_PING_INTERVAL_WITHOUT_DATA_MS, kMinPingIntervalMs);
		};
		Check(receiver->Init(options));
	} catch (std::runtime_error &error) {
		throw std::runtime_error("cannot serve the exchange on " + host + ":" + std::to_string(port) + ": " +
		                         error.what());
	}
	return std::make_unique<FlightExchangeServer>(std::move(receiver));
}

std::shared_ptr<ExchangeTransport> MakeFlightTransport() {
	return std::make_shared<FlightTransport>();
}

} // namespace qod
