//===----------------------------------------------------------------------===//
//                         DuckDB
//
// common/parquet_file_scanner.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/multi_file/multi_file_data.hpp"
#include "duckdb/common/types/data_chunk.hpp"
#include "duckdb/function/table_function.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/parallel/thread_context.hpp"
#include "duckdb/planner/table_filter.hpp"
#include "duckdb/planner/table_filter_set.hpp"
#include "storage/ducklake_metadata_info.hpp"

namespace duckdb {

//! Utility class for scanning parquet files directly
class ParquetFileScanner {
public:
	//! use_file_metadata avoids a HEAD request
	ParquetFileScanner(ClientContext &context, const DuckLakeFileData &file, bool use_file_metadata = false);

	const vector<LogicalType> &GetTypes() const;
	const vector<Identifier> &GetNames() const;
	//! The columns as the file holds them, each with its field id, read before the scan starts
	const vector<MultiFileColumnDefinition> &GetColumns() const;

	//! Find a column by name, returns invalid index if not found
	optional_idx FindColumn(const Identifier &name) const;

	//! Set filters to push down to the scan
	void SetFilters(unique_ptr<TableFilterSet> filters);

	//! Set which columns to read (by index). If not called, reads all columns.
	void SetColumnIds(vector<column_t> column_ids);

	//! Initialize the scan
	void InitializeScan();

	//! Scan the next chunk. Returns false when done.
	bool Scan(DataChunk &chunk);

	static Value EncryptionConfig(const string &encryption_key);

private:
	ClientContext &context;
	TableFunction parquet_scan;
	unique_ptr<FunctionData> bind_data;
	vector<LogicalType> return_types;
	vector<Identifier> return_names;

	unique_ptr<TableFilterSet> filters;
	vector<column_t> column_ids;

	unique_ptr<ThreadContext> thread_context;
	unique_ptr<ExecutionContext> execution_context;
	unique_ptr<GlobalTableFunctionState> global_state;
	unique_ptr<LocalTableFunctionState> local_state;

	bool initialized = false;
};

} // namespace duckdb
