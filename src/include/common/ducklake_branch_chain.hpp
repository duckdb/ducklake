//===----------------------------------------------------------------------===//
//                         DuckDB
//
// common/ducklake_branch_chain.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/common.hpp"
#include "duckdb/common/optional_idx.hpp"
#include "duckdb/common/string.hpp"
#include "duckdb/common/vector.hpp"
#include "common/index.hpp"

namespace duckdb {

struct DuckLakeBranchInfo;

//! A branch of the chain with the last snapshot of it the chain reads, unset for the attached branch
struct DuckLakeBranchSegment {
	idx_t branch_id;
	optional_idx last_snapshot;
};

//! The range of catalog ids, file ids and row ids of each table that a branch gives out
struct DuckLakeIdRange {
	//! Fails on a branch id without an id range, before it shifts the id
	explicit constexpr DuckLakeIdRange(idx_t branch_id_p)
	    : branch_id(VerifyBranchId(branch_id_p)), base(branch_id << DuckLakeConstants::BRANCH_ID_RANGE_BITS),
	      end(base + (idx_t(1) << DuckLakeConstants::BRANCH_ID_RANGE_BITS)) {
	}
	//! The branch id, fails when it is at or above the limit
	static constexpr idx_t VerifyBranchId(idx_t branch_id) {
		return branch_id < DuckLakeConstants::BRANCH_ID_LIMIT ? branch_id : ThrowBranchIdLimit(branch_id);
	}
	//! The next id of a lineage as the branch continues it, at least the first id of the branch
	constexpr idx_t Raise(idx_t next_id) const {
		return MaxValue(next_id, base);
	}

	idx_t branch_id;
	//! The first id of the branch
	idx_t base;
	//! The first id of the next branch
	idx_t end;

private:
	[[noreturn]] static idx_t ThrowBranchIdLimit(idx_t branch_id);
};

static_assert(DuckLakeConstants::BRANCH_ID_LIMIT == 909494, "the number of branch ids");
static_assert(DuckLakeIdRange(DuckLakeConstants::BRANCH_ID_LIMIT - 1).end <=
                  DuckLakeConstants::TRANSACTION_LOCAL_ROW_ID_START,
              "the ids of the last branch end below the transaction local row ids");
static_assert(DuckLakeConstants::TRANSACTION_LOCAL_ROW_ID_START < DuckLakeConstants::TRANSACTION_LOCAL_ID_START,
              "and so below the transaction local ids");
static_assert(DuckLakeIdRange(0).base == 0 && DuckLakeIdRange(0).end == 1099511627776ULL &&
                  DuckLakeIdRange(0).Raise(7) == 7,
              "main keeps its plain ids");
static_assert(DuckLakeIdRange(1).base == 1099511627776ULL && DuckLakeIdRange(1).end == 2199023255552ULL &&
                  DuckLakeIdRange(1).Raise(7) == 1099511627776ULL &&
                  DuckLakeIdRange(1).Raise(1099511627780ULL) == 1099511627780ULL &&
                  DuckLakeIdRange(1).Raise(2199023255560ULL) == 2199023255560ULL,
              "a branch starts at its base and a raise never lowers a counter");
static_assert(DuckLakeIdRange(909493).base == 999998128880877568ULL &&
                  DuckLakeIdRange(909493).end == 999999228392505344ULL,
              "the last branch");

//! The branches a branch reads through, from the root to the branch itself
class DuckLakeBranchChain {
public:
	//! The chain of main alone, one segment without a cap
	static DuckLakeBranchChain Main();
	//! Walks the parents of the branch to the root, fails on a cycle or a missing parent
	static DuckLakeBranchChain Resolve(const vector<DuckLakeBranchInfo> &branches, idx_t branch_id);

	//! The attached branch
	idx_t BranchId() const;
	bool OnBranch() const;
	//! The segments from the root to the attached branch
	const vector<DuckLakeBranchSegment> &Segments() const;
	//! The cap of the segment at the position, unset for the attached branch
	optional_idx SegmentCap(idx_t position) const;
	//! The read snapshot clamped to the cap of the segment at the position, unclamped without a position or a cap
	idx_t SnapshotBound(optional_idx position, idx_t read_snapshot) const;
	//! The predicate selecting the rows of the chain view, each segment capped by its cap
	//! Prefix "" gives bare column names, "v" gives v.branch_id and v.snapshot_id, both columns can be renamed
	string Predicate(const string &prefix, const string &snapshot_column = "snapshot_id",
	                 const string &branch_column = "branch_id") const;
	//! The CASE mapping the branch column of a row to the position of its segment, root first
	string SegmentPosition(const string &prefix, const string &branch_column = "branch_id") const;
	//! Whether the view of the chain holds the snapshot of the branch
	bool Contains(idx_t branch_id, idx_t snapshot_id) const;
	//! The branch whose segment holds the snapshot id
	idx_t OwnerOf(idx_t snapshot_id) const;
	//! Fails when a branch of the chain has an id without an id range
	void VerifyBranchIds() const;

private:
	explicit DuckLakeBranchChain(vector<DuckLakeBranchSegment> segments);
	const DuckLakeBranchSegment &SegmentOf(idx_t snapshot_id) const;

	vector<DuckLakeBranchSegment> segments;
};

} // namespace duckdb
