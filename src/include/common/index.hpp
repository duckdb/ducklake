//===----------------------------------------------------------------------===//
//                         DuckDB
//
// common/index.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/common.hpp"
#include "duckdb/common/unordered_set.hpp"
#include "duckdb/common/table_index.hpp"
#include "duckdb/common/typed_index.hpp"

namespace duckdb {

struct DuckLakeConstants {
	static constexpr const idx_t TRANSACTION_LOCAL_ID_START = 9223372036854775808ULL;
	static constexpr const idx_t TRANSACTION_LOCAL_ROW_ID_START = 1000000000000000000ULL;
	//! A branch gives out the ids [branch << 40, (branch + 1) << 40), main keeps its plain ids
	static constexpr const idx_t BRANCH_ID_RANGE_BITS = 40;
	//! Branch ids stay below this, so no id a branch gives out is a transaction local id
	static constexpr const idx_t BRANCH_ID_LIMIT = TRANSACTION_LOCAL_ROW_ID_START >> BRANCH_ID_RANGE_BITS;
	//! The ducklake_metadata key of the highest id a dropped branch held
	static constexpr const char *MAX_DROPPED_BRANCH_ID_KEY = "max_dropped_branch_id";

	static bool IsTransactionLocalRowId(int64_t rid) {
		return rid >= 0 && static_cast<idx_t>(rid) >= TRANSACTION_LOCAL_ROW_ID_START;
	}
};

static_assert(DuckLakeConstants::BRANCH_ID_LIMIT <=
                  (DuckLakeConstants::TRANSACTION_LOCAL_ID_START >> DuckLakeConstants::BRANCH_ID_RANGE_BITS),
              "The id range of a branch below the limit must not reach the transaction local ids");

struct SchemaIndex : public TypedIndex<SchemaIndex> {
	using TypedIndex::TypedIndex;

	bool IsTransactionLocal() const {
		D_ASSERT(IsValid());
		return index >= DuckLakeConstants::TRANSACTION_LOCAL_ID_START;
	}
};

inline bool IsTransactionLocal(const TableIndex &idx) {
	D_ASSERT(idx.IsValid());
	return idx.index >= DuckLakeConstants::TRANSACTION_LOCAL_ID_START;
}

struct MacroIndex : public TypedIndex<MacroIndex> {
	using TypedIndex::TypedIndex;
};

struct FieldIndex : public TypedIndex<FieldIndex> {
	using TypedIndex::TypedIndex;
};

//! A column that a scan reads, with the fields of a struct that it reads: all fields if there are none
struct DuckLakeProjectedColumn {
	explicit DuckLakeProjectedColumn(FieldIndex field_index_p) : field_index(field_index_p) {
	}

	FieldIndex field_index;
	vector<DuckLakeProjectedColumn> children;
};

struct DataFileIndex : public TypedIndex<DataFileIndex> {
	using TypedIndex::TypedIndex;
};

struct MappingIndex : public TypedIndex<MappingIndex> {
	using TypedIndex::TypedIndex;
};

} // namespace duckdb
