#include "exchange_codec.hpp"

#include "duckdb/common/arrow/arrow_converter.hpp"
#include "duckdb/common/arrow/arrow_wrapper.hpp"
#include "duckdb/function/table/arrow/arrow_duck_schema.hpp"
#include "duckdb/main/client_context.hpp"

#include <stdexcept>

namespace qod {

using namespace duckdb;

namespace {

ClientProperties ExchangeProperties(ClientContext &context) {
	auto properties = context.GetClientProperties();
	properties.arrow_lossless_conversion = true;
	properties.arrow_offset_size = ArrowOffsetSize::REGULAR;
	properties.arrow_use_list_view = false;
	properties.produce_arrow_string_view = false;
	properties.client_context = &context;
	return properties;
}

vector<string> ColumnNames(idx_t count) {
	vector<string> names;
	for (idx_t i = 0; i < count; i++) {
		names.push_back("c" + std::to_string(i));
	}
	return names;
}

} // namespace

ArrowRowWriter::ArrowRowWriter(ClientContext &context, const vector<LogicalType> &types)
    : properties_(ExchangeProperties(context)), types_(types),
      extensions_(ArrowTypeExtensionData::GetExtensionTypes(context, types)) {
}

void ArrowRowWriter::Schema(ArrowSchema &out) {
	ArrowConverter::ToArrowSchema(&out, types_, ColumnNames(types_.size()), properties_);
}

void ArrowRowWriter::Rows(DataChunk &chunk, ArrowArray &out) {
	ArrowConverter::ToArrowArray(chunk, &out, properties_, extensions_);
}

ArrowRowReader::ArrowRowReader(ClientContext &context, const ArrowSchema &schema) : context_(context) {
	if (!schema.format || std::string(schema.format) != "+s" || schema.n_children <= 0) {
		throw std::invalid_argument("the stream's schema is not a struct of columns");
	}
	try {
		ArrowTableFunction::PopulateArrowTableSchema(context, table_, schema);
	} catch (std::exception &) {
		throw std::invalid_argument("the stream's schema has a column of a type DuckDB does not read");
	}
	types_ = table_.GetTypes();
}

void ArrowRowReader::Append(ArrowArray &array, ColumnDataCollection &rows) {
	auto wrapper = make_uniq<ArrowArrayWrapper>();
	wrapper->arrow_array = array;
	array.release = nullptr;
	auto &held = wrapper->arrow_array;
	if (held.n_children != static_cast<int64_t>(types_.size()) || held.length < 0 || held.offset != 0) {
		throw std::invalid_argument("a batch does not have the stream's columns");
	}
	ArrowScanLocalState state(std::move(wrapper), context_);
	DataChunk chunk;
	chunk.Initialize(Allocator::DefaultAllocator(), types_);
	ColumnDataAppendState append;
	rows.InitializeAppend(append);
	auto length = static_cast<idx_t>(state.chunk->arrow_array.length);
	for (idx_t offset = 0; offset < length; offset += STANDARD_VECTOR_SIZE) {
		chunk.Reset();
		state.chunk_offset = offset;
		chunk.SetCardinality(MinValue<idx_t>(STANDARD_VECTOR_SIZE, length - offset));
		ArrowTableFunction::ArrowToDuckDB(state, table_.GetColumns(), chunk, false);
		chunk.Verify(context_);
		rows.Append(append, chunk);
	}
}

bool ExchangeCarries(ClientContext &context, const LogicalType &type) {
	ArrowSchema schema;
	schema.release = nullptr;
	auto carried = false;
	try {
		ArrowRowWriter writer(context, {type});
		writer.Schema(schema);
		ArrowRowReader reader(context, schema);
		carried = reader.Types().size() == 1 && reader.Types()[0] == type;
	} catch (std::exception &) {
		carried = false;
	}
	if (schema.release) {
		schema.release(&schema);
	}
	return carried;
}

} // namespace qod
