//===----------------------------------------------------------------------===//
//                         DuckDB
//
// storage/ducklake_branch_stubs.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "common/index.hpp"
#include "duckdb/common/common.hpp"

namespace duckdb {

//! Stand ins for the id, table statistics and row id rules of a branch, which every commit calls
struct DuckLakeBranchStubs {
	//! The first catalog and file id of the id range of a branch, 0 for main
	static idx_t AllocatorBase(idx_t branch_id);
	//! Whether a commit on the branch reads and writes table statistics, main alone does
	static bool KeepsTableStats(idx_t branch_id);
	//! The query for the end of the row ids of the data files the branch added to the table, 0 without one
	static string NextRowIdSql(idx_t branch_id, TableIndex table_id);
	//! The next row id of a table on the branch, given what the query read
	static idx_t NextRowId(idx_t read_value, idx_t branch_id);
};

} // namespace duckdb
