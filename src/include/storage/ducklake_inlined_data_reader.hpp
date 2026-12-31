//===----------------------------------------------------------------------===//
//                         DuckDB
//
// storage/ducklake_inlined_data_reader.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/multi_file/base_file_reader.hpp"
#include "storage/ducklake_inlined_data.hpp"
#include "storage/ducklake_metadata_info.hpp"
#include "common/ducklake_snapshot.hpp"
#include "duckdb/execution/expression_executor.hpp"

namespace duckdb {
class DuckLakeFieldData;
class DuckLakeMetadataManager;
struct DuckLakeFunctionInfo;
struct DuckLakeInlinedColNames;

enum class InlinedVirtualColumn { NONE, COLUMN_ROW_ID, COLUMN_FILE_ROW_NUMBER, COLUMN_EMPTY };

class DuckLakeInlinedDataReader : public BaseFileReader {
public:
	//! Initialize an inlined data reader over a set of data stored within a table in the metadata catalog, without its
	//! columns
	DuckLakeInlinedDataReader(DuckLakeFunctionInfo &read_info, const OpenFileInfo &info,
	                          DuckLakeInlinedTableInfo inlined_table);
	//! Initialize an inlined data reader over a set of data
	DuckLakeInlinedDataReader(DuckLakeFunctionInfo &read_info, const OpenFileInfo &info,
	                          shared_ptr<DuckLakeInlinedData> data, vector<MultiFileColumnDefinition> columns);

public:
	bool TryInitializeScan(ClientContext &context, GlobalTableFunctionState &gstate,
	                       LocalTableFunctionState &lstate) override;
	//! Runs the metadata query without the lock of the scan, which the open tasks on the async pool also take
	void PrepareScan(ClientContext &context, GlobalTableFunctionState &gstate,
	                 LocalTableFunctionState &lstate) override;
	AsyncResult Scan(ClientContext &context, GlobalTableFunctionState &global_state,
	                 LocalTableFunctionState &local_state, DataChunk &chunk) override;

	string GetReaderType() const override;

	void AddVirtualColumn(column_t virtual_column_id) override;

	//! Scan rows read before instead of querying the inlined table
	void SetCommittedRows(shared_ptr<DuckLakeCommittedInlinedRows> rows);

	//! Read the columns of a committed inlined table, with its rows the file counter the attach checks files against
	static shared_ptr<DuckLakeCommittedInlinedRows> ReadCommittedRows(DuckLakeFunctionInfo &read_info,
	                                                                  const DuckLakeInlinedTableInfo &inlined_table,
	                                                                  const vector<MultiFileColumnDefinition> &columns,
	                                                                  optional_idx &next_file_id);

private:
	static void GetColumnToRead(const DuckLakeFunctionInfo &read_info, DuckLakeMetadataManager &metadata_manager,
	                            const DuckLakeInlinedColNames &col_names, const MultiFileColumnDefinition &col,
	                            string &column, LogicalType &type);
	bool TryEvaluateExpression(ClientContext &context, idx_t virtual_col_idx, Vector &input_vector,
	                           const LogicalType &input_type, Vector &output_vector);

	mutex lock;
	DuckLakeFunctionInfo &read_info;
	DuckLakeInlinedTableInfo inlined_table;
	shared_ptr<DuckLakeInlinedData> data;
	shared_ptr<DuckLakeCommittedInlinedRows> committed_rows;
	bool initialized_scan = false;
	vector<InlinedVirtualColumn> virtual_columns;
	int64_t file_row_number = 0;
	vector<column_t> scan_column_ids;
	ColumnDataScanState state;
	DataChunk scan_chunk;
	//! Expression executors for expression_map entries, keyed by column_t (from column_ids)
	unordered_map<column_t, unique_ptr<ExpressionExecutor>> expression_executors;
};

} // namespace duckdb
