//===----------------------------------------------------------------------===//
//                         DuckDB
//
// storage/ducklake_deletes_with_snapshots.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/algorithm.hpp"
#include "duckdb/common/operator/numeric_cast.hpp"
#include "storage/ducklake_deleted_rows.hpp"

namespace duckdb {

//! A deletion position with the snapshot ID from which it became valid
struct PositionWithSnapshot {
	int64_t position;
	int64_t snapshot_id;

	bool operator<(const PositionWithSnapshot &other) const {
		return position < other.position || (position == other.position && snapshot_id < other.snapshot_id);
	}
};

//! The deleted positions of one data file with the snapshot that deleted each, sorted by position.
//! Memory comes from the buffer allocator so it counts against memory_limit. Finalize() before reading.
class DuckLakeDeletesWithSnapshots {
public:
	explicit DuckLakeDeletesWithSnapshots(ClientContext &context, idx_t expected = 0)
	    : entries(BufferAllocator::Get(context)) {
		entries.reserve(expected);
	}

	void Add(idx_t position, idx_t snapshot_id) {
		entries.push_back(PositionWithSnapshot {static_cast<int64_t>(position), static_cast<int64_t>(snapshot_id)});
		finalized = false;
	}

	//! Sorts by position and keeps the earliest snapshot of each
	void Finalize() {
		if (finalized) {
			return;
		}
		SortCounted(entries);
		auto same_position = [](const PositionWithSnapshot &left, const PositionWithSnapshot &right) {
			return left.position == right.position;
		};
		entries.erase(std::unique(entries.begin(), entries.end(), same_position), entries.end());
		finalized = true;
	}

	idx_t Count() const {
		D_ASSERT(finalized);
		return entries.size();
	}

	//! One past the highest position
	idx_t RowBound() const {
		D_ASSERT(finalized);
		return entries.empty() ? 0 : NumericCast<idx_t>(entries.back().position) + 1;
	}

	idx_t MaxSnapshot() const {
		idx_t result = 0;
		ForEach([&](const PositionWithSnapshot &entry) {
			result = MaxValue(result, NumericCast<idx_t>(entry.snapshot_id));
		});
		return result;
	}

	//! Calls the callback with every PositionWithSnapshot, by ascending position
	template <class F>
	void ForEach(F &&callback) const {
		D_ASSERT(finalized);
		for (auto &entry : entries) {
			callback(entry);
		}
	}

private:
	counted_vector<PositionWithSnapshot> entries;
	bool finalized = true;
};

} // namespace duckdb
