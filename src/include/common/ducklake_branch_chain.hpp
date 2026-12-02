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
#include "duckdb/common/optional_ptr.hpp"
#include "duckdb/common/string.hpp"
#include "duckdb/common/vector.hpp"
#include "common/index.hpp"

namespace duckdb {

struct DuckLakeBranchInfo;

//! A branch of the chain with the last snapshot of it the chain reads, unset for the attached branch
struct DuckLakeBranchSegment {
	idx_t branch_id;
	optional_idx last_snapshot;

	bool operator==(const DuckLakeBranchSegment &other) const {
		return branch_id == other.branch_id && last_snapshot == other.last_snapshot;
	}
};

//! The range of catalog ids, file ids and row ids of each table that a branch gives out
struct DuckLakeIdRange {
	//! Fails on a branch id without an id range, before it shifts the id
	explicit constexpr DuckLakeIdRange(idx_t branch_id_p)
	    : branch_id(VerifyBranchId(branch_id_p)), base(branch_id << DuckLakeConstants::BRANCH_ID_RANGE_BITS),
	      end(base + (idx_t(1) << DuckLakeConstants::BRANCH_ID_RANGE_BITS)) {
	}
	static constexpr idx_t VerifyBranchId(idx_t branch_id) {
		return branch_id < DuckLakeConstants::BRANCH_ID_LIMIT ? branch_id : ThrowBranchIdLimit(branch_id);
	}
	//! The next id of a lineage as the branch continues it, at least the first id of the branch
	constexpr idx_t Raise(idx_t next_id) const {
		return MaxValue(next_id, base);
	}

	idx_t branch_id;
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
              "the transaction local row ids begin below the transaction local ids");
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

//! The column ids one branch gives the fields it adds to one table, from begin to end exclusive
struct DuckLakeColumnIdBlock {
	//! The branch that created the table numbers its fields from 1
	static constexpr const idx_t HOME_BEGIN = 1;
	static constexpr const idx_t HOME_END = idx_t(1) << 24;
	//! Main numbers from HOME_END in a table another branch created, branch B from here plus B slots of 2^11 ids
	static constexpr const idx_t GUEST_BEGIN = idx_t(1) << 25;
	//! A branch numbers 2^11 fields of a table it did not create
	static constexpr const idx_t GUEST_BITS = 11;

	idx_t begin;
	idx_t end;

	//! Whether this is the block of a catalog before 2.0, which holds every id
	constexpr bool IsUnbounded() const {
		return end == DuckLakeConstants::COLUMN_ID_END;
	}
	static constexpr DuckLakeColumnIdBlock Unbounded() {
		return {HOME_BEGIN, DuckLakeConstants::COLUMN_ID_END};
	}
	static constexpr DuckLakeColumnIdBlock Home() {
		return {HOME_BEGIN, HOME_END};
	}
	//! The block of the branch in a table it did not create, fails on a branch id without an id range
	static constexpr DuckLakeColumnIdBlock Guest(idx_t branch_id) {
		if (branch_id == 0) {
			return {HOME_END, GUEST_BEGIN};
		}
		return GuestSlot(DuckLakeIdRange::VerifyBranchId(branch_id)); // LCOV_EXCL_LINE: no branch numbers a field yet
	}
	//! The branch whose id range holds the table id
	static constexpr idx_t HomeBranch(idx_t table_id) {
		return table_id >> DuckLakeConstants::BRANCH_ID_RANGE_BITS;
	}
	//! Whether the branch created the table, or creates it in the running transaction
	static constexpr bool IsHome(idx_t branch_id, idx_t table_id) {
		return table_id >= DuckLakeConstants::TRANSACTION_LOCAL_ID_START || HomeBranch(table_id) == branch_id;
	}
	//! The block of the branch for the table
	static constexpr DuckLakeColumnIdBlock Get(idx_t branch_id, idx_t table_id) {
		return IsHome(branch_id, table_id) ? Home() : Guest(branch_id);
	}
	//! The block that holds the column id, the first 2048 guest ids and the ids past the last branch are of no branch
	static constexpr DuckLakeColumnIdBlock GetBlockOf(idx_t column_id) {
		if (column_id < HOME_END) {
			// 0 lies below the first id and counts to the creating branch
			return Home();
		}
		if (column_id < GUEST_BEGIN) {
			return Guest(0);
		}
		return GuestSlot((column_id - GUEST_BEGIN) >> GUEST_BITS);
	}

private:
	//! The 2^11 guest ids of the slot, a branch has the slot of its id
	static constexpr DuckLakeColumnIdBlock GuestSlot(idx_t slot) {
		return {GUEST_BEGIN + (slot << GUEST_BITS), GUEST_BEGIN + ((slot + 1) << GUEST_BITS)};
	}
};

static_assert(DuckLakeColumnIdBlock::Home().begin == 1 && DuckLakeColumnIdBlock::Home().end == 16777216ULL,
              "the creating branch");
static_assert(DuckLakeColumnIdBlock::Guest(0).begin == 16777216ULL &&
                  DuckLakeColumnIdBlock::Guest(0).end == 33554432ULL,
              "main in a table another branch created");
static_assert(DuckLakeColumnIdBlock::Guest(1).begin == 33556480ULL &&
                  DuckLakeColumnIdBlock::Guest(1).end == 33558528ULL,
              "the first branch");
static_assert(DuckLakeColumnIdBlock::Guest(909493).begin == 1896196096ULL &&
                  DuckLakeColumnIdBlock::Guest(909493).end == 1896198144ULL,
              "the last branch");
static_assert(DuckLakeColumnIdBlock::Guest(DuckLakeConstants::BRANCH_ID_LIMIT - 1).end <=
                  DuckLakeConstants::COLUMN_ID_END,
              "the block of the last branch ends below the reserved field ids");
static_assert(DuckLakeColumnIdBlock::Get(0, 1).begin == 1 && DuckLakeColumnIdBlock::Get(0, 1).end == 16777216ULL,
              "main is home on a table of its id range");
static_assert(DuckLakeColumnIdBlock::Get(1, 1).begin == 33556480ULL &&
                  DuckLakeColumnIdBlock::Get(1, 1).end == 33558528ULL,
              "a branch is a guest on a table of main");
static_assert(DuckLakeColumnIdBlock::Get(1, 1099511627777ULL).begin == 1 &&
                  DuckLakeColumnIdBlock::Get(1, 1099511627777ULL).end == 16777216ULL,
              "a branch is home on a table of its id range");
static_assert(DuckLakeColumnIdBlock::Get(0, 1099511627777ULL).begin == 16777216ULL &&
                  DuckLakeColumnIdBlock::Get(0, 1099511627777ULL).end == 33554432ULL,
              "main is a guest on a table of the id range of a branch");
static_assert(DuckLakeColumnIdBlock::Get(2, 1099511627777ULL).begin == 33558528ULL,
              "a branch is a guest on a table another branch created");
static_assert(DuckLakeColumnIdBlock::Get(1, DuckLakeConstants::TRANSACTION_LOCAL_ID_START).end == 16777216ULL,
              "a table of the running transaction is a home table");
static_assert(DuckLakeColumnIdBlock::GetBlockOf(0).end == 16777216ULL &&
                  DuckLakeColumnIdBlock::GetBlockOf(16777216).begin == 16777216ULL &&
                  DuckLakeColumnIdBlock::GetBlockOf(33554431).end == 33554432ULL,
              "an id below the guest slots lies in the home block or in the guest block of main");
static_assert(DuckLakeColumnIdBlock::GetBlockOf(33558527).begin == 33556480ULL &&
                  DuckLakeColumnIdBlock::GetBlockOf(1896196096).end == 1896198144ULL,
              "a guest id lies in the block of its branch");
static_assert(DuckLakeColumnIdBlock::GetBlockOf(33554432).end == 33556480ULL &&
                  DuckLakeColumnIdBlock::GetBlockOf(1896198144).begin == 1896198144ULL,
              "the ids before the first branch and past the last lie in blocks of no branch");

//! The branches a branch reads through, from the root to the branch itself
class DuckLakeBranchChain {
public:
	//! The chain of main alone, one segment without a cap
	static DuckLakeBranchChain Main();
	//! Walks the parents of the branch to the root, fails on a cycle or a missing parent
	static DuckLakeBranchChain Resolve(const vector<DuckLakeBranchInfo> &branches, idx_t branch_id);
	//! The branch with the id, if any
	static optional_ptr<const DuckLakeBranchInfo> FindBranch(const vector<DuckLakeBranchInfo> &branches,
	                                                         idx_t branch_id);
	//! The last branch of that name, case ignored
	static optional_ptr<const DuckLakeBranchInfo> FindBranch(const vector<DuckLakeBranchInfo> &branches,
	                                                         const string &name);
	//! The last branch of that name outside the ignored ones
	static optional_ptr<const DuckLakeBranchInfo> FindBranch(const vector<DuckLakeBranchInfo> &branches,
	                                                         const string &name,
	                                                         const vector<DuckLakeBranchInfo> &ignored);
	//! The first branch outside the ignored ones that continues from the branch
	static optional_ptr<const DuckLakeBranchInfo> FindChild(const vector<DuckLakeBranchInfo> &branches, idx_t branch_id,
	                                                        const vector<DuckLakeBranchInfo> &ignored);
	//! The highest snapshot a child forks the branch at, unset when no branch forks from it
	static optional_idx YoungestFork(const vector<DuckLakeBranchInfo> &branches, idx_t branch_id = 0);

	//! The attached branch
	idx_t BranchId() const;
	bool OnBranch() const;
	//! The snapshot of its parent the attached branch forks at, unset for a chain of one segment
	optional_idx ForkSnapshot() const;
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
