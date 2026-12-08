#include "stage_functions.hpp"

#include "exchange_codec.hpp"
#include "node_hooks.hpp"

#include "duckdb/common/error_data.hpp"
#include "duckdb/common/optional.hpp"
#include "duckdb/common/types/column/column_data_collection.hpp"
#include "duckdb/common/types/column/column_data_scan_states.hpp"
#include "duckdb/common/types/hugeint.hpp"
#include "duckdb/common/vector_operations/ternary_executor.hpp"
#include "duckdb/function/scalar_function.hpp"
#include "duckdb/function/table_function.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/client_context_state.hpp"

#include <algorithm>
#include <set>
#include <stdexcept>

namespace qod {

using namespace duckdb;

namespace {

constexpr const char *kStageCheckKey = "qod_stage_check";

struct StageCheckState : public ClientContextState {};

struct StageFunctionInfo : public TableFunctionInfo {
	StageFunctionInfo(std::shared_ptr<NodeAuthz> authz_p, std::shared_ptr<ExchangeNode> exchange_p)
	    : authz(std::move(authz_p)), exchange(std::move(exchange_p)) {
	}
	std::shared_ptr<NodeAuthz> authz;
	std::shared_ptr<ExchangeNode> exchange;
};

bool InCheck(ClientContext &context) {
	return context.registered_state->Get<ClientContextState>(kStageCheckKey) != nullptr;
}

//! The current stage task's directive when it is one for `run`, the run then held on this node for the task's
//! principal (ExchangeStore::Claim): a run another principal holds, or a closed one, is not this task's.
bool DirectiveFor(ClientContext &context, NodeAuthz &authz, ExchangeStore &store, const std::string &run,
                  StageDirective &out) {
	Installed installed;
	if (!SessionSnapshot(context, authz.Now(), installed) || installed.task != "stage" ||
	    installed.stage.run != run || !store.Claim(run, installed.principal)) {
		return false;
	}
	out = installed.stage;
	return true;
}

std::string RunOf(const Value &value, const std::string &function) {
	if (value.IsNull() || value.type().id() != LogicalTypeId::VARCHAR) {
		throw InvalidInputException("QoD: " + function + " needs its run id");
	}
	return StringValue::Get(value);
}

int64_t NumberOf(const Value &value, const std::string &function, const std::string &what) {
	if (value.IsNull() || !value.type().IsIntegral()) {
		throw InvalidInputException("QoD: " + function + " needs its " + what);
	}
	return value.GetValue<int64_t>();
}

// ---- qod_exchange_send --------------------------------------------------------------------------------

struct SendBindData : public TableFunctionData {
	std::string run;
	std::vector<int64_t> exchanges;
	//! Each exchange's partition count, from the directive (0 under a StageCheck, which never runs).
	std::vector<int64_t> partitions;
	//! Each exchange's receivers, from the directive; none: the rows stay in this node's store (plan 3).
	std::vector<std::vector<StageTarget>> targets;
	vector<LogicalType> row_types;
	std::shared_ptr<ExchangeNode> exchange;
	//! How the streams to other nodes are compressed, from the directive; rows this node delivers to itself never
	//! are.
	ExchangeCodec codec = ExchangeCodec::LZ4;

	unique_ptr<FunctionData> Copy() const override {
		auto copy = make_uniq<SendBindData>();
		copy->run = run;
		copy->exchanges = exchanges;
		copy->partitions = partitions;
		copy->targets = targets;
		copy->row_types = row_types;
		copy->exchange = exchange;
		copy->codec = codec;
		return std::move(copy);
	}
	bool Equals(const FunctionData &other_p) const override {
		auto &other = other_p.Cast<SendBindData>();
		return run == other.run && exchanges == other.exchanges && partitions == other.partitions &&
		       targets == other.targets && row_types == other.row_types && exchange == other.exchange &&
		       codec == other.codec;
	}
};

//! Whether any receiver of `targets` is another node than `self`.
bool ReachesAnother(const std::vector<std::vector<StageTarget>> &targets, const std::string &self) {
	for (auto &exchange : targets) {
		for (auto &target : exchange) {
			if (target.node != self) {
				return true;
			}
		}
	}
	return false;
}

unique_ptr<FunctionData> SendBind(ClientContext &context, TableFunctionBindInput &input,
                                  vector<LogicalType> &return_types, vector<Identifier> &names) {
	auto &info = input.info->Cast<StageFunctionInfo>();
	// The stage holds the place of its subquery: Value(LogicalType::TABLE), then the run id and the exchanges.
	if (input.inputs.size() != 3) {
		throw InvalidInputException("QoD: qod_exchange_send needs its stage, its run id and its exchanges");
	}
	auto data = make_uniq<SendBindData>();
	data->run = RunOf(input.inputs[1], kExchangeSendFunction);
	if (input.inputs[2].IsNull() || input.inputs[2].type().id() != LogicalTypeId::LIST) {
		throw InvalidInputException("QoD: qod_exchange_send needs the list of its exchanges");
	}
	std::set<int64_t> seen;
	for (auto &exchange : ListValue::GetChildren(input.inputs[2])) {
		auto id = NumberOf(exchange, kExchangeSendFunction, "exchanges");
		if (!seen.insert(id).second) {
			throw InvalidInputException("QoD: qod_exchange_send names an exchange twice");
		}
		data->exchanges.push_back(id);
	}
	auto columns = input.input_table_types.size();
	if (data->exchanges.empty() || columns <= data->exchanges.size()) {
		throw InvalidInputException("QoD: qod_exchange_send needs rows and one partition column per exchange");
	}
	auto row_columns = columns - data->exchanges.size();
	for (idx_t i = 0; i < columns; i++) {
		if (i < row_columns) {
			data->row_types.push_back(input.input_table_types[i]);
		} else if (input.input_table_types[i].id() != LogicalTypeId::BIGINT) {
			throw InvalidInputException("QoD: qod_exchange_send's partition columns are BIGINT");
		}
	}
	if (InCheck(context)) {
		data->partitions.assign(data->exchanges.size(), 0);
		data->targets.resize(data->exchanges.size());
	} else {
		StageDirective directive;
		if (!DirectiveFor(context, *info.authz, info.exchange->Store(), data->run, directive)) {
			throw PermissionException(StageFunctionRefusal(kExchangeSendFunction));
		}
		data->codec = directive.codec;
		for (auto exchange : data->exchanges) {
			const StageSend *found = nullptr;
			for (auto &send : directive.sends) {
				if (send.exchange == exchange) {
					found = &send;
				}
			}
			if (!found) {
				throw PermissionException(StageFunctionRefusal(kExchangeSendFunction));
			}
			data->partitions.push_back(found->partitions);
			data->targets.push_back(found->targets);
		}
		if (ReachesAnother(data->targets, info.exchange->NodeId())) {
			if (!info.exchange->Transport()) {
				throw InvalidInputException(kNoExchange);
			}
			for (auto &type : data->row_types) {
				if (!ExchangeCarries(context, type)) {
					throw InvalidInputException("QoD: qod_exchange_send cannot carry a column of type " +
					                            type.ToString() + " to another node");
				}
			}
		}
		int64_t answers = 0;
		for (auto partitions : data->partitions) {
			answers += partitions;
		}
		if (answers > kMaxSendPartitions) {
			throw InvalidInputException("QoD: qod_exchange_send feeds too many partitions at once");
		}
	}
	data->exchange = info.exchange;
	for (auto name : {"exchange", "partition", "rows", "bytes", "wire"}) {
		return_types.push_back(LogicalType::BIGINT);
		names.emplace_back(name);
	}
	return std::move(data);
}

//! One thread's rows, per exchange and partition, until the thread ends: then they move to the store, or go to their
//! receivers. Without receivers each collection allocates from its partition's shared allocator
//! (ExchangeStore::Allocator), so the threads that send to one partition fill its blocks together; with receivers each
//! is the thread's own and goes out, as one stream per receiver, whenever it reaches its flush (SendTo), then again
//! at the thread's end.
struct SendLocalState : public LocalTableFunctionState {
	std::vector<std::vector<unique_ptr<ColumnDataCollection>>> rows;
	std::vector<std::vector<unique_ptr<ColumnDataAppendState>>> appends;
	//! What went out of each partition already: rows, bytes, and the bytes of those the transport put on the wire
	//! (after compression; none for rows that stayed on this node).
	std::vector<std::vector<int64_t>> sent;
	std::vector<std::vector<int64_t>> bytes;
	std::vector<std::vector<int64_t>> wire;
	//! A partition with receivers streams once it holds this many bytes and a whole vector of rows: its share of
	//! kExchangeThreadFlushBytes, at most kExchangeFlushBytes.
	idx_t flush_bytes = kExchangeFlushBytes;
	//! The input's row columns (the partition columns left off), referenced per chunk, and one partition's slice.
	vector<column_t> row_columns;
	DataChunk row_chunk;
	DataChunk slice;
	//! The routing of one chunk to one exchange's partitions, kept across chunks and exchanges: each row's partition,
	//! each partition's row count and start, the partitions the chunk reached in the order it reached them, and the
	//! rows ordered by partition (a counting sort, as PartitionedColumnData builds its selection).
	std::vector<idx_t> partition_of;
	std::vector<idx_t> counts;
	std::vector<idx_t> starts;
	std::vector<idx_t> reached;
	SelectionVector order;
	bool finished = false;
};

//! The send runs on as many threads as its input does: an in-out function's pipeline takes the least of its source's
//! and its global state's MaxThreads (Pipeline::TryGetMaxThreads), and a GlobalTableFunctionState answers 1.
struct SendGlobalState : public GlobalTableFunctionState {
	idx_t MaxThreads() const override {
		return GlobalTableFunctionState::MAX_THREADS;
	}
};

//! Delivers `rows` of partition `partition` of exchange `e` to each node owning it: over the transport to
//! another node, compressed with the directive's codec, through this node's own admission to itself (last, as that
//! moves the rows), uncompressed. Returns the bytes the transport put on the wire, 0 for this node's own delivery.
int64_t Deliver(ClientContext &context, const SendBindData &data, idx_t e, int64_t partition,
                ColumnDataCollection &rows) {
	auto &node = *data.exchange;
	const StageTarget *self = nullptr;
	int64_t wire = 0;
	for (auto &target : data.targets[e]) {
		if (std::find(target.partitions.begin(), target.partitions.end(), partition) == target.partitions.end()) {
			continue;
		}
		if (target.node == node.NodeId()) {
			self = &target;
			continue;
		}
		auto transport = node.Transport();
		if (!transport) {
			throw InvalidInputException(kNoExchange);
		}
		// A cancel (or DuckDB's own statement deadline) stays an interrupt, never a failed send, which a run reruns;
		// a DuckDB exception's what() is its JSON, so its raw message goes after the prefix.
		try {
			wire += transport->Send(context, target.address, target.credential, partition, rows, data.codec);
		} catch (InterruptException &) {
			throw;
		} catch (Exception &error) {
			throw IOException(std::string(kExchangeSendFailed) + ": " + target.node + ": " +
			                  ErrorData(error).RawMessage());
		} catch (std::exception &error) {
			throw IOException(std::string(kExchangeSendFailed) + ": " + target.node + ": " + error.what());
		}
	}
	if (self) {
		try {
			auto credential = node.Admit(self->credential, partition);
			node.Deliver(credential, partition, rows);
		} catch (std::invalid_argument &error) {
			throw InvalidInputException(std::string(kExchangeSendFailed) + ": " + self->node + ": " + error.what());
		}
	}
	return wire;
}

//! Sends what partition `p` of exchange `e` holds on this thread and starts it afresh.
void Flush(ClientContext &context, const SendBindData &data, SendLocalState &local, idx_t e, idx_t p) {
	auto &collection = local.rows[e][p];
	if (!collection) {
		return;
	}
	local.appends[e][p].reset();
	local.sent[e][p] += static_cast<int64_t>(collection->Count());
	// The bytes of this thread's own chunks: SizeInBytes would read a shared allocator, which other threads may still
	// fill.
	ColumnDataChunkCursor chunks(*collection);
	while (chunks.Next()) {
		local.bytes[e][p] += static_cast<int64_t>(chunks.AllocationSize());
	}
	if (data.targets[e].empty()) {
		data.exchange->Store().Append(data.run, data.exchanges[e], static_cast<int64_t>(p), data.exchange->NodeId(),
		                              *collection);
	} else if (collection->Count() > 0) {
		local.wire[e][p] += Deliver(context, data, e, static_cast<int64_t>(p), *collection);
	}
	collection.reset();
}

unique_ptr<GlobalTableFunctionState> SendInitGlobal(ClientContext &context, TableFunctionInitInput &input) {
	return make_uniq<SendGlobalState>();
}

unique_ptr<LocalTableFunctionState> SendInitLocal(ExecutionContext &context, TableFunctionInitInput &input,
                                                  GlobalTableFunctionState *global) {
	auto &data = input.bind_data->Cast<SendBindData>();
	auto local = make_uniq<SendLocalState>();
	idx_t most = 0;
	idx_t received = 0;
	for (idx_t e = 0; e < data.partitions.size(); e++) {
		auto partitions = data.partitions[e];
		if (!data.targets[e].empty()) {
			received += static_cast<idx_t>(partitions);
		}
		local->rows.emplace_back(static_cast<size_t>(partitions));
		local->appends.emplace_back(static_cast<size_t>(partitions));
		most = MaxValue<idx_t>(most, static_cast<idx_t>(partitions));
		local->sent.emplace_back(static_cast<size_t>(partitions), 0);
		local->bytes.emplace_back(static_cast<size_t>(partitions), 0);
		local->wire.emplace_back(static_cast<size_t>(partitions), 0);
	}
	for (idx_t c = 0; c < data.row_types.size(); c++) {
		local->row_columns.push_back(c);
	}
	local->row_chunk.InitializeEmpty(data.row_types);
	local->slice.InitializeEmpty(data.row_types);
	local->partition_of.resize(STANDARD_VECTOR_SIZE);
	local->counts.assign(most, 0);
	local->starts.assign(most, 0);
	local->reached.reserve(most);
	local->order.Initialize(STANDARD_VECTOR_SIZE);
	if (received > 0) {
		local->flush_bytes = MinValue<idx_t>(kExchangeFlushBytes, kExchangeThreadFlushBytes / received);
	}
	return std::move(local);
}

//! Appends `rows` to this thread's collection for partition `partition` of the exchange at `e`; with receivers,
//! streams the collection once it holds kExchangeFlushBytes, or its flush and a whole vector of rows.
void SendTo(ClientContext &context, const SendBindData &data, SendLocalState &local, idx_t e, idx_t partition,
            DataChunk &rows) {
	auto &target = local.rows[e][partition];
	auto received = !data.targets[e].empty();
	if (!target) {
		if (received) {
			target = make_uniq<ColumnDataCollection>(data.exchange->Store().Buffers(), data.row_types);
		} else {
			auto allocator =
			    data.exchange->Store().Allocator(data.run, data.exchanges[e], static_cast<int64_t>(partition));
			target = make_uniq<ColumnDataCollection>(std::move(allocator), data.row_types);
		}
		local.appends[e][partition] = make_uniq<ColumnDataAppendState>();
		target->InitializeAppend(*local.appends[e][partition]);
	}
	target->Append(*local.appends[e][partition], rows);
	if (received) {
		auto held = target->SizeInBytes();
		if (held >= kExchangeFlushBytes || (held >= local.flush_bytes && target->Count() >= STANDARD_VECTOR_SIZE)) {
			Flush(context, data, local, e, partition);
		}
	}
}

OperatorResultType SendRows(ExecutionContext &context, TableFunctionInput &input_p, DataChunk &input,
                            DataChunk &output) {
	auto &data = input_p.bind_data->Cast<SendBindData>();
	auto &local = input_p.local_state->Cast<SendLocalState>();
	auto count = input.size();
	local.row_chunk.ReferenceColumns(input, local.row_columns);
	for (idx_t e = 0; e < data.exchanges.size(); e++) {
		auto partitions = static_cast<idx_t>(data.partitions[e]);
		auto &column = input.data[data.row_types.size() + e];
		UnifiedVectorFormat format;
		column.ToUnifiedFormat(format);
		auto values = UnifiedVectorFormat::GetData<int64_t>(format);
		// The last chunk's counts, cleared here: a refused chunk leaves its own behind.
		for (auto partition : local.reached) {
			local.counts[partition] = 0;
		}
		local.reached.clear();
		for (idx_t row = 0; row < count; row++) {
			auto index = format.sel->get_index(row);
			if (!format.validity.RowIsValid(index) || values[index] < 0 ||
			    values[index] >= static_cast<int64_t>(partitions)) {
				throw InvalidInputException("QoD: qod_exchange_send got a partition number out of range");
			}
			auto partition = static_cast<idx_t>(values[index]);
			local.partition_of[row] = partition;
			if (local.counts[partition]++ == 0) {
				local.reached.push_back(partition);
			}
		}
		if (local.reached.size() == 1) {
			SendTo(context.client, data, local, e, local.reached[0], local.row_chunk);
			continue;
		}
		idx_t start = 0;
		for (auto partition : local.reached) {
			local.starts[partition] = start;
			start += local.counts[partition];
		}
		for (idx_t row = 0; row < count; row++) {
			local.order.set_index(local.starts[local.partition_of[row]]++, row);
		}
		start = 0;
		for (auto partition : local.reached) {
			auto size = local.counts[partition];
			SelectionVector selection(local.order.data() + start, size);
			local.slice.Slice(local.row_chunk, selection, size);
			SendTo(context.client, data, local, e, partition, local.slice);
			start += size;
		}
	}
	return OperatorResultType::NEED_MORE_INPUT;
}

OperatorFinalizeResultType SendFinal(ExecutionContext &context, TableFunctionInput &input_p, DataChunk &output) {
	auto &data = input_p.bind_data->Cast<SendBindData>();
	auto &local = input_p.local_state->Cast<SendLocalState>();
	if (local.finished) {
		return OperatorFinalizeResultType::FINISHED;
	}
	local.finished = true;
	idx_t row = 0;
	for (idx_t e = 0; e < data.exchanges.size(); e++) {
		for (idx_t p = 0; p < local.rows[e].size(); p++) {
			Flush(context.client, data, local, e, p);
			output.data[0].Append(Value::BIGINT(data.exchanges[e]));
			output.data[1].Append(Value::BIGINT(static_cast<int64_t>(p)));
			output.data[2].Append(Value::BIGINT(local.sent[e][p]));
			output.data[3].Append(Value::BIGINT(local.bytes[e][p]));
			output.data[4].Append(Value::BIGINT(local.wire[e][p]));
			row++;
		}
	}
	output.CheckCardinality(row);
	return OperatorFinalizeResultType::FINISHED;
}

// ---- qod_input ----------------------------------------------------------------------------------------

struct InputBindData : public TableFunctionData {
	std::string run;
	int64_t exchange = 0;
	int64_t partition = 0;
	//! Whether a directive named the partition: not under a StageCheck, which never runs.
	bool directed = false;
	//! The rows the directive says each sending node sent.
	std::vector<StageSender> expected;
	vector<LogicalType> types;
	std::shared_ptr<ExchangeNode> exchange_node;

	unique_ptr<FunctionData> Copy() const override {
		auto copy = make_uniq<InputBindData>();
		copy->run = run;
		copy->exchange = exchange;
		copy->partition = partition;
		copy->directed = directed;
		copy->expected = expected;
		copy->types = types;
		copy->exchange_node = exchange_node;
		return std::move(copy);
	}
	bool Equals(const FunctionData &other_p) const override {
		auto &other = other_p.Cast<InputBindData>();
		return run == other.run && exchange == other.exchange && partition == other.partition &&
		       directed == other.directed && expected == other.expected && types == other.types &&
		       exchange_node == other.exchange_node;
	}
};

unique_ptr<FunctionData> InputBind(ClientContext &context, TableFunctionBindInput &input,
                                   vector<LogicalType> &return_types, vector<Identifier> &names) {
	auto &info = input.info->Cast<StageFunctionInfo>();
	if (input.inputs.size() != 4) {
		throw InvalidInputException("QoD: qod_input needs its run id, exchange, partition and columns");
	}
	auto data = make_uniq<InputBindData>();
	data->run = RunOf(input.inputs[0], kInputFunction);
	data->exchange = NumberOf(input.inputs[1], kInputFunction, "exchange");
	data->partition = NumberOf(input.inputs[2], kInputFunction, "partition");
	auto &schema = input.inputs[3].type();
	if (schema.id() != LogicalTypeId::STRUCT || StructType::GetChildCount(schema) == 0) {
		throw InvalidInputException("QoD: qod_input declares its columns as a STRUCT");
	}
	if (!InCheck(context)) {
		StageDirective directive;
		if (!DirectiveFor(context, *info.authz, info.exchange->Store(), data->run, directive)) {
			throw PermissionException(StageFunctionRefusal(kInputFunction));
		}
		for (auto &receive : directive.receives) {
			if (receive.exchange == data->exchange && receive.partition == data->partition) {
				data->directed = true;
				data->expected = receive.senders;
			}
		}
		if (!data->directed) {
			throw PermissionException(StageFunctionRefusal(kInputFunction));
		}
	}
	for (auto &child : StructType::GetChildTypes(schema)) {
		data->types.push_back(child.second);
		return_types.push_back(child.second);
		names.emplace_back(child.first);
	}
	data->exchange_node = info.exchange;
	return std::move(data);
}

struct InputGlobalState : public GlobalTableFunctionState {
	shared_ptr<ColumnDataCollection> rows;
	ColumnDataParallelScanState scan;
	idx_t threads = 1;

	idx_t MaxThreads() const override {
		return threads;
	}
};

struct InputLocalState : public LocalTableFunctionState {
	ColumnDataLocalScanState scan;
};

unique_ptr<GlobalTableFunctionState> InputInitGlobal(ClientContext &context, TableFunctionInitInput &input) {
	auto &data = input.bind_data->Cast<InputBindData>();
	auto state = make_uniq<InputGlobalState>();
	auto &store = data.exchange_node->Store();
	state->rows = store.Partition(data.run, data.exchange, data.partition);
	if (!data.directed || !store.Complete(data.run, data.exchange, data.partition, data.expected)) {
		throw InvalidInputException(kExchangeIncomplete);
	}
	if (state->rows && state->rows->Types() != data.types) {
		throw InvalidInputException(std::string(kExchangeIncomplete) + ": the rows held differ in their columns");
	}
	if (state->rows) {
		state->rows->InitializeScan(state->scan);
		state->threads = MaxValue<idx_t>(1, state->rows->ChunkCount());
	}
	return std::move(state);
}

unique_ptr<LocalTableFunctionState> InputInitLocal(ExecutionContext &context, TableFunctionInitInput &input,
                                                   GlobalTableFunctionState *global) {
	return make_uniq<InputLocalState>();
}

void InputScan(ClientContext &context, TableFunctionInput &input, DataChunk &output) {
	auto &global = input.global_state->Cast<InputGlobalState>();
	if (!global.rows) {
		return;
	}
	global.rows->Scan(global.scan, input.local_state->Cast<InputLocalState>().scan, output);
}

// ---- qod_exchange_open, qod_exchange_close ----------------------------------------------------------------

struct ControlBindData : public TableFunctionData {
	std::string argument;
	std::shared_ptr<ExchangeNode> exchange;
};

struct ControlState : public GlobalTableFunctionState {
	bool done = false;
};

//! Binds `function`'s one VARCHAR argument for the system principal; every other principal is refused.
unique_ptr<ControlBindData> ControlBind(ClientContext &context, TableFunctionBindInput &input,
                                        const std::string &function) {
	auto &info = input.info->Cast<StageFunctionInfo>();
	Installed installed;
	if (!SessionSnapshot(context, info.authz->Now(), installed) || !installed.principal.system) {
		throw PermissionException("QoD: function " + function + " is internal");
	}
	if (input.inputs.size() != 1 || input.inputs[0].IsNull()) {
		throw InvalidInputException("QoD: " + function + " needs its argument");
	}
	auto data = make_uniq<ControlBindData>();
	data->argument = StringValue::Get(input.inputs[0]);
	data->exchange = info.exchange;
	return data;
}

unique_ptr<FunctionData> OpenBind(ClientContext &context, TableFunctionBindInput &input,
                                  vector<LogicalType> &return_types, vector<Identifier> &names) {
	auto data = ControlBind(context, input, kExchangeOpenFunction);
	return_types = {LogicalType::VARCHAR, LogicalType::BIGINT};
	names = {Identifier("run"), Identifier("exchanges")};
	return std::move(data);
}

unique_ptr<FunctionData> CloseBind(ClientContext &context, TableFunctionBindInput &input,
                                   vector<LogicalType> &return_types, vector<Identifier> &names) {
	auto data = ControlBind(context, input, kExchangeCloseFunction);
	return_types = {LogicalType::VARCHAR, LogicalType::BIGINT};
	names = {Identifier("run"), Identifier("partitions")};
	return std::move(data);
}

unique_ptr<GlobalTableFunctionState> ControlInit(ClientContext &context, TableFunctionInitInput &input) {
	return make_uniq<ControlState>();
}

//! The work runs when the statement runs, not when it binds: a prepared call that never runs opens or closes
//! nothing.
void OpenScan(ClientContext &context, TableFunctionInput &input, DataChunk &output) {
	auto &state = input.global_state->Cast<ControlState>();
	if (state.done) {
		return;
	}
	state.done = true;
	auto &data = input.bind_data->Cast<ControlBindData>();
	ExchangeNode::Opened opened;
	try {
		opened = data.exchange->Open(data.argument);
	} catch (std::invalid_argument &error) {
		throw InvalidInputException(error.what());
	}
	output.data[0].Append(Value(opened.run));
	output.data[1].Append(Value::BIGINT(static_cast<int64_t>(opened.exchanges)));
	output.CheckCardinality(1);
}

void CloseScan(ClientContext &context, TableFunctionInput &input, DataChunk &output) {
	auto &state = input.global_state->Cast<ControlState>();
	if (state.done) {
		return;
	}
	state.done = true;
	auto &data = input.bind_data->Cast<ControlBindData>();
	auto dropped = data.exchange->Close(data.argument);
	output.data[0].Append(Value(data.argument));
	output.data[1].Append(Value::BIGINT(static_cast<int64_t>(dropped)));
	output.CheckCardinality(1);
}

} // namespace

std::string StageFunctionRefusal(const std::string &function) {
	return "QoD: " + function + " runs only in the stage task its run's directive names";
}

StageCheck::StageCheck(ClientContext &context) : context_(context) {
	context_.registered_state->Insert(kStageCheckKey, make_shared_ptr<StageCheckState>());
}

StageCheck::~StageCheck() {
	context_.registered_state->Remove(kStageCheckKey);
}

namespace {

void AvgFinalize(DataChunk &args, ExpressionState &, Vector &result) {
	auto &sum_type = args.data[0].GetType();
	auto decimal = sum_type.id() == LogicalTypeId::DECIMAL;
	if (sum_type.InternalType() != PhysicalType::INT128 || (!decimal && sum_type.id() != LogicalTypeId::HUGEINT)) {
		throw InvalidInputException("%s: the sum is a HUGEINT or a DECIMAL(38, s), not %s", kAvgFinalizeFunction,
		                            sum_type.ToString());
	}
	// GetAverageDivident's factor: the decimal average's bind data holds the scale as a double.
	optional<double> scale;
	if (decimal) {
		scale = Hugeint::Cast<double>(Hugeint::POWERS_OF_TEN[DecimalType::GetScale(sum_type)]);
	}
	TernaryExecutor::Execute<hugeint_t, hugeint_t, int32_t, double>(
	    args.data[0], args.data[1], args.data[2], result,
	    [&](hugeint_t sum, hugeint_t count, int32_t bits) -> optional<double> {
		    uint64_t n = 0;
		    if (!Hugeint::TryCast<uint64_t>(count, n)) {
			    throw InvalidInputException("%s: a count out of range", kAvgFinalizeFunction);
		    }
		    if (n == 0) {
			    return {};
		    }
		    if (bits == 16) {
			    // IntegerAverageOperation: an int64 state, divided in double.
			    int64_t value = 0;
			    if (!Hugeint::TryCast<int64_t>(sum, value)) {
				    throw OutOfRangeException("%s: a 16-bit average's sum past an int64", kAvgFinalizeFunction);
			    }
			    double divident = double(n);
			    if (scale) {
				    divident *= *scale;
			    }
			    return double(value) / divident;
		    }
		    if (bits != 32 && bits != 64 && bits != 128) {
			    throw InvalidInputException("%s: bits is 16, 32, 64 or 128, not %d", kAvgFinalizeFunction, bits);
		    }
		    // IntegerAverageOperationHugeint and HugeintAverageOperation: a 128-bit state, divided in long double.
		    long double divident = static_cast<long double>(n);
		    if (scale) {
			    divident *= *scale;
		    }
		    return static_cast<double>(Hugeint::Cast<long double>(sum) / divident);
	    });
}

} // namespace

void RegisterStageFunctions(ExtensionLoader &loader, std::shared_ptr<NodeAuthz> authz,
                            std::shared_ptr<ExchangeNode> exchange) {
	auto info = make_shared_ptr<StageFunctionInfo>(std::move(authz), std::move(exchange));

	TableFunction send(kExchangeSendFunction,
	                   {LogicalType::TABLE, LogicalType::VARCHAR, LogicalType::LIST(LogicalType::BIGINT)}, nullptr,
	                   SendBind, SendInitGlobal, SendInitLocal);
	send.in_out_function = SendRows;
	send.in_out_function_final = SendFinal;
	send.function_info = info;
	loader.RegisterFunction(send);

	TableFunction input(kInputFunction, {LogicalType::VARCHAR, LogicalType::BIGINT, LogicalType::BIGINT, LogicalType::ANY},
	                    InputScan, InputBind, InputInitGlobal, InputInitLocal);
	input.function_info = info;
	loader.RegisterFunction(input);

	TableFunction open(kExchangeOpenFunction, {LogicalType::VARCHAR}, OpenScan, OpenBind, ControlInit);
	open.function_info = info;
	loader.RegisterFunction(open);

	TableFunction close(kExchangeCloseFunction, {LogicalType::VARCHAR}, CloseScan, CloseBind, ControlInit);
	close.function_info = info;
	loader.RegisterFunction(close);

	// ANY keeps the sum's own type (a HUGEINT or a DECIMAL(38, s)), whose scale the function reads.
	ScalarFunction finalize(kAvgFinalizeFunction, {LogicalType::ANY, LogicalType::HUGEINT, LogicalType::INTEGER},
	                        LogicalType::DOUBLE, AvgFinalize);
	loader.RegisterFunction(finalize);
}

} // namespace qod
