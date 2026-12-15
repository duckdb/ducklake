//===----------------------------------------------------------------------===//
//                         DuckDB
//
// storage/ducklake_deletes_with_snapshots.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/algorithm.hpp"
#include "duckdb/common/allocator.hpp"
#include "duckdb/common/operator/numeric_cast.hpp"
#include "duckdb/common/set.hpp"
#include "duckdb/common/vector.hpp"

namespace duckdb {

//! A deletion position with the snapshot ID from which it became valid
struct PositionWithSnapshot {
	int64_t position;
	int64_t snapshot_id;
};

//! The deleted positions of one data file with the snapshot that deleted each, sorted by position.
class DuckLakeDeletesWithSnapshots {
public:
	explicit DuckLakeDeletesWithSnapshots(ClientContext &context, idx_t expected = 0)
	    : allocator(BufferAllocator::Get(context)) {
		Reserve(expected);
	}

	//! Add a position/snapshot_id pair. When a position is added twice, the first one wins. Call Finalize()
	//! after adding before reading.
	void Add(idx_t position, idx_t snapshot_id) {
		if (count == Capacity()) {
			Reserve(MaxValue<idx_t>(count * 2, 64));
		}
		Entries()[count++] = PositionWithSnapshot {static_cast<int64_t>(position), static_cast<int64_t>(snapshot_id)};
		finalized = false;
	}

	//! Sorts by position and drops the later of duplicates
	void Finalize() {
		if (finalized) {
			return;
		}
		StableSortByPosition();
		auto entries = Entries();
		idx_t unique_count = 0;
		for (idx_t i = 0; i < count; i++) {
			if (unique_count > 0 && entries[unique_count - 1].position == entries[i].position) {
				continue;
			}
			entries[unique_count++] = entries[i];
		}
		count = unique_count;
		// a set, not a vector of every row's snapshot sorted after, that'd be another 8 bytes per row
		set<idx_t> distinct;
		for (idx_t i = 0; i < count; i++) {
			distinct.insert(NumericCast<idx_t>(entries[i].snapshot_id));
		}
		snapshots.assign(distinct.begin(), distinct.end());
		finalized = true;
	}

	idx_t Count() const {
		D_ASSERT(finalized);
		return count;
	}

	//! The distinct snapshots, ascending. There are few of them, one per transaction that deleted from the file.
	const vector<idx_t> &Snapshots() const {
		D_ASSERT(finalized);
		return snapshots;
	}

	idx_t MinSnapshot() const {
		return Snapshots().empty() ? 0 : Snapshots().front();
	}

	idx_t MaxSnapshot() const {
		return Snapshots().empty() ? 0 : Snapshots().back();
	}

	//! Calls the callback with every PositionWithSnapshot, by ascending position
	template <class F>
	void ForEach(F &&callback) const {
		D_ASSERT(finalized);
		auto entries = Entries();
		for (idx_t i = 0; i < count; i++) {
			callback(entries[i]);
		}
	}

	//! Calls the callback with every position deleted by snapshot_id or an earlier snapshot, ascending
	template <class F>
	void ForEachPositionUpTo(idx_t snapshot_id, F &&callback) const {
		ForEach([&](const PositionWithSnapshot &entry) {
			if (NumericCast<idx_t>(entry.snapshot_id) <= snapshot_id) {
				callback(NumericCast<idx_t>(entry.position));
			}
		});
	}

	//! How many positions ForEachPositionUpTo(snapshot_id) gives
	idx_t CountUpTo(idx_t snapshot_id) const {
		idx_t result = 0;
		ForEachPositionUpTo(snapshot_id, [&](idx_t) { result++; });
		return result;
	}

private:
	PositionWithSnapshot *Entries() {
		return reinterpret_cast<PositionWithSnapshot *>(storage.get());
	}
	const PositionWithSnapshot *Entries() const {
		return reinterpret_cast<const PositionWithSnapshot *>(storage.get());
	}
	idx_t Capacity() const {
		return storage.GetSize() / sizeof(PositionWithSnapshot);
	}

	void Reserve(idx_t entries) {
		if (entries <= Capacity()) {
			return;
		}
		auto grown = allocator.Allocate(entries * sizeof(PositionWithSnapshot));
		if (count > 0) {
			memcpy(grown.get(), storage.get(), count * sizeof(PositionWithSnapshot));
		}
		storage = std::move(grown);
	}

	//! Bottom up merge sort over the runs that are already sorted. The callers mostly add a few sorted runs, the
	//! deletes a file has and then the new ones, so that's a pass or two. It's stable, which keeps the first of
	//! duplicates first, and its scratch comes from the buffer allocator too. std::stable_sort would take its scratch
	//! from plain new.
	void StableSortByPosition() {
		auto entries = Entries();
		vector<idx_t> run_starts;
		for (idx_t i = 0; i < count; i++) {
			if (i == 0 || entries[i].position < entries[i - 1].position) {
				run_starts.push_back(i);
			}
		}
		if (run_starts.size() <= 1) {
			return;
		}
		run_starts.push_back(count);
		auto scratch = allocator.Allocate(count * sizeof(PositionWithSnapshot));
		auto src = entries;
		auto dst = reinterpret_cast<PositionWithSnapshot *>(scratch.get());
		while (run_starts.size() > 2) {
			vector<idx_t> merged_starts;
			for (idx_t r = 0; r + 1 < run_starts.size(); r += 2) {
				auto left = run_starts[r];
				auto mid = run_starts[r + 1];
				auto right = r + 2 < run_starts.size() ? run_starts[r + 2] : mid;
				merged_starts.push_back(left);
				// ties take the left one, it was added first
				auto l = left, m = mid, out = left;
				while (l < mid && m < right) {
					dst[out++] = src[m].position < src[l].position ? src[m++] : src[l++];
				}
				memcpy(dst + out, src + l, (mid - l) * sizeof(PositionWithSnapshot));
				out += mid - l;
				memcpy(dst + out, src + m, (right - m) * sizeof(PositionWithSnapshot));
			}
			merged_starts.push_back(count);
			run_starts = std::move(merged_starts);
			std::swap(src, dst);
		}
		if (src != entries) {
			memcpy(entries, src, count * sizeof(PositionWithSnapshot));
		}
	}

	Allocator &allocator;
	AllocatedData storage;
	idx_t count = 0;
	bool finalized = true;
	vector<idx_t> snapshots;
};

} // namespace duckdb
