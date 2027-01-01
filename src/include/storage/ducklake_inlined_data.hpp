//===----------------------------------------------------------------------===//
//                         DuckDB
//
// storage/ducklake_inlined_data.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/types/column/column_data_collection.hpp"
#include "storage/ducklake_stats.hpp"
#include "common/index.hpp"

namespace duckdb {
class DuckLakeFieldData;

struct DuckLakeInlinedData {
	unique_ptr<ColumnDataCollection> data;
	//! The fields of the table version that the rows were written for, not set for committed rows and staged rows
	shared_ptr<const DuckLakeFieldData> fields;
	//! Explicit row count used when `data` is null.
	idx_t external_row_count = 0;
	map<FieldIndex, DuckLakeColumnStats> column_stats;
	//! Row Ids for update inlining
	vector<int64_t> row_ids;
	//! Set when rows were deleted, the column_stats are recomputed before the commit
	bool outdated_stats = false;

	//! A collection for rows that a transaction keeps, they outlive the connection that writes them
	static unique_ptr<ColumnDataCollection> CreateCollection(ClientContext &context, vector<LogicalType> types);
	//! Whether two keys of a map became equal because they lost the field in which they differed
	static bool HasEqualMapKeys(Vector &vector, idx_t offset, idx_t count);
	//! Row count of the inlined collection.
	idx_t Count() const;
	bool HasPreservedRowIds() const;
	//! Get the output row_id for a surviving (non-deleted) row
	int64_t GetOutputRowId(idx_t position) const;
	//! Merge preserved row_ids from update inlining
	void MergeRowIds(const DuckLakeInlinedData &new_data, idx_t new_data_count);
	//! Turn the rows into rows of another version of the table, which has the given fields. The (nested) fields are
	//! matched by their field ids, as when a data file is read. Unlike a file, the rows do not keep the old values
	void EvolveTo(ClientContext &context, shared_ptr<const DuckLakeFieldData> new_fields);
};

//! The committed rows of an inlined table, read before the file list of a scan
struct DuckLakeCommittedInlinedRows {
	//! The column each inlined data reader selects, in the order of the columns of the rows
	vector<string> columns;
	shared_ptr<DuckLakeInlinedData> rows;
};

struct DuckLakeInlinedDataDeletes {
	set<idx_t> rows;
};

//! Stores inlined file deletions for a table
struct DuckLakeInlinedFileDeletes {
	map<idx_t, set<idx_t>> file_deletes;
};

} // namespace duckdb
