#include "storage/ducklake_branch_stubs.hpp"

#include "duckdb/common/exception.hpp"
#include "duckdb/common/string_util.hpp"

namespace duckdb {

//! The id range of a higher branch passes 10^18, the bound of the row ids
static constexpr idx_t MAXIMUM_BRANCH_ID = 909493;

idx_t DuckLakeBranchStubs::AllocatorBase(idx_t branch_id) {
	if (branch_id > MAXIMUM_BRANCH_ID) {
		throw InvalidInputException("Branch id %llu exceeds the maximum of %llu", branch_id, MAXIMUM_BRANCH_ID);
	}
	return branch_id << 40;
}

bool DuckLakeBranchStubs::KeepsTableStats(idx_t branch_id) {
	return branch_id == 0;
}

string DuckLakeBranchStubs::NextRowIdSql(idx_t branch_id, TableIndex table_id) {
	return StringUtil::Format(R"(
SELECT COALESCE(MAX(f.row_id_start + f.record_count), 0)
FROM {METADATA_CATALOG}.ducklake_data_file f
JOIN {METADATA_CATALOG}.ducklake_file_visibility v ON v.data_file_id = f.data_file_id
WHERE v.branch_id = %llu AND NOT v.is_delete AND f.table_id = %llu;)",
	                          branch_id, table_id.index);
}

idx_t DuckLakeBranchStubs::NextRowId(idx_t read_value, idx_t branch_id) {
	// the row ids of a branch start at the base of its id range
	return MaxValue(read_value, AllocatorBase(branch_id));
}

} // namespace duckdb
