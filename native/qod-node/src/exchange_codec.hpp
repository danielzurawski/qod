#pragma once

// DuckDB rows in the Arrow C data interface and back, as the Flight exchange carries them (the distributed
// SELECT engine, plan 4): DuckDB's own Arrow export with lossless conversion (so HUGEINT, UUID, TIME WITH
// TIME ZONE and the like travel as DuckDB's Arrow extension types and come back as themselves), and DuckDB's
// own Arrow scan conversion on the way in. Columns are named c0, c1, ... on the wire. A type whose rows would
// come back as another type is not carried (ExchangeCarries): qod_exchange_send refuses it at bind.

#include "duckdb.hpp"
#include "duckdb/common/arrow/arrow.hpp"
#include "duckdb/common/types/column/column_data_collection.hpp"
#include "duckdb/function/table/arrow.hpp"
#include "duckdb/main/client_properties.hpp"

namespace qod {

//! Writes DuckDB chunks of fixed column types as Arrow.
class ArrowRowWriter {
public:
	ArrowRowWriter(duckdb::ClientContext &context, const duckdb::vector<duckdb::LogicalType> &types);

	//! The stream's schema, columns c0..cN-1; the caller releases it.
	void Schema(ArrowSchema &out);
	//! `chunk`'s rows as one struct array of the schema's columns; the caller releases it.
	void Rows(duckdb::DataChunk &chunk, ArrowArray &out);

private:
	duckdb::ClientProperties properties_;
	duckdb::vector<duckdb::LogicalType> types_;
	duckdb::vector<duckdb::idx_t> interval_columns_;
	duckdb::unordered_map<duckdb::idx_t, const duckdb::shared_ptr<duckdb::ArrowTypeExtensionData>> extensions_;
};

//! Reads Arrow arrays of one schema into DuckDB rows.
class ArrowRowReader {
public:
	//! Reads arrays of `schema` (read here; the caller still releases it). Throws std::invalid_argument when a
	//! column's type has no DuckDB form.
	ArrowRowReader(duckdb::ClientContext &context, const ArrowSchema &schema);

	const duckdb::vector<duckdb::LogicalType> &Types() const {
		return types_;
	}
	//! Appends the rows of `array` (a struct array of the schema's columns) to `rows`, whose types are Types(),
	//! and releases `array`. Throws std::invalid_argument when its shape is not the schema's.
	void Append(ArrowArray &array, duckdb::ColumnDataCollection &rows);

private:
	duckdb::ClientContext &context_;
	duckdb::ArrowTableSchema table_;
	duckdb::vector<duckdb::LogicalType> types_;
};

//! Whether rows of `type` come back from their Arrow form as `type` exactly.
bool ExchangeCarries(duckdb::ClientContext &context, const duckdb::LogicalType &type);

} // namespace qod
