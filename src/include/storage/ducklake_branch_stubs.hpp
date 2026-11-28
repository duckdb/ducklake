//===----------------------------------------------------------------------===//
//                         DuckDB
//
// storage/ducklake_branch_stubs.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/common.hpp"

namespace duckdb {

//! Stand ins for the id rules of a branch, which every commit calls
struct DuckLakeBranchStubs {
	//! The first catalog and file id of the id range of a branch, 0 for main
	static idx_t AllocatorBase(idx_t branch_id);
};

} // namespace duckdb
