#include "storage/ducklake_branch_stubs.hpp"

#include "duckdb/common/exception.hpp"

namespace duckdb {

//! The id range of a higher branch passes 10^18, the bound of the row ids
static constexpr idx_t MAXIMUM_BRANCH_ID = 909493;

idx_t DuckLakeBranchStubs::AllocatorBase(idx_t branch_id) {
	if (branch_id > MAXIMUM_BRANCH_ID) {
		throw InvalidInputException("Branch id %llu exceeds the maximum of %llu", branch_id, MAXIMUM_BRANCH_ID);
	}
	return branch_id << 40;
}

} // namespace duckdb
