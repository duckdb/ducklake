//===----------------------------------------------------------------------===//
//                         DuckDB
//
// storage/ducklake_deleted_rows.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/algorithm.hpp"
#include "duckdb/common/allocator.hpp"
#include "duckdb/common/bit_utils.hpp"
#include "duckdb/common/set.hpp"
#include "duckdb/common/sorting/buffered_merge.hpp"
#include "duckdb/common/stl_allocator.hpp"
#include "duckdb/common/types/validity_mask.hpp"
#include "duckdb/common/vector.hpp"
#include "vergesort.h"

namespace duckdb {

//! A vector with memory from the buffer allocator, so that it counts against memory_limit
template <class T>
using counted_vector = vector<T, true, stl_allocator<T>>;

//! Sorts as DuckDB does, the buffer that merges sorted runs counts against memory_limit too
template <class T>
void SortCounted(counted_vector<T> &entries) {
	auto sort_unordered = [](T *begin, T *end) {
		std::sort(begin, end);
	};
	SortMergeBuffer buffer(entries.get_allocator().GetAllocator(), entries.size(), sizeof(T));
	duckdb_vergesort::vergesort(entries.data(), entries.data() + entries.size(), std::less<T>(), sort_unordered,
	                            BufferedMergePolicy<T>(buffer));
}

//! Deleted positions of one data file, as a sorted list or a row mask, whichever is smaller.
//! Memory comes from the buffer allocator so it counts against memory_limit. Finalize() before reading.
class DuckLakeDeletedRows {
public:
	//! row_count_p is the rows of the data file, zero if unknown. expected is the number of deletes about to be added.
	explicit DuckLakeDeletedRows(ClientContext &context, idx_t row_count_p = 0, idx_t expected = 0)
	    : row_count(row_count_p), storage(BufferAllocator::Get(context)) {
		if (row_count > 0 && expected > ValidityMask::EntryCount(row_count)) {
			StartMask();
		} else {
			storage.reserve(expected);
		}
	}
	//! The mask points into the storage
	DuckLakeDeletedRows(const DuckLakeDeletedRows &) = delete;
	DuckLakeDeletedRows &operator=(const DuckLakeDeletedRows &) = delete;

	void Add(idx_t position) {
		finalized = false;
		if (use_mask) {
			if (position >= mask.Capacity()) {
				GrowMask(MaxValue<idx_t>(position + 1, mask.Capacity() * 2));
			}
			if (mask.RowIsValid(position)) {
				mask.SetInvalid(position);
				count++;
			}
			return;
		}
		storage.push_back(position);
		// only past the end when the row count is unknown or too low, StartMask sizes the mask from it
		row_count = MaxValue(row_count, position + 1);
		if (storage.size() > ValidityMask::EntryCount(row_count)) {
			// enough deletes that the mask is smaller now, duplicates go away as they are added again
			auto positions = std::move(storage);
			StartMask();
			for (auto listed_position : positions) {
				Add(listed_position);
			}
		}
	}

	//! Adds other deletes of the same data file
	void Add(const DuckLakeDeletedRows &other) {
		row_count = MaxValue(row_count, other.row_count);
		other.ForEach([&](idx_t position) { Add(position); });
	}

	//! Sorts and drops duplicates
	void Finalize() {
		if (!use_mask && !finalized) {
			SortCounted(storage);
			storage.erase(std::unique(storage.begin(), storage.end()), storage.end());
			count = storage.size();
		}
		finalized = true;
	}

	idx_t Count() const {
		D_ASSERT(finalized);
		return count;
	}

	//! Calls the callback with every deleted position, in ascending order
	template <class F>
	void ForEach(F &&callback) const {
		D_ASSERT(finalized);
		if (!use_mask) {
			for (auto position : storage) {
				callback(position);
			}
			return;
		}
		auto entry_count = ValidityMask::EntryCount(mask.Capacity());
		for (idx_t entry_idx = 0; entry_idx < entry_count; entry_idx++) {
			auto deleted = ~mask.GetValidityEntry(entry_idx);
			while (deleted) {
				auto bit = CountZeros<uint64_t>::Trailing(deleted);
				callback(entry_idx * ValidityMask::BITS_PER_VALUE + bit);
				deleted &= deleted - 1;
			}
		}
	}

	//! The inlined delete paths still take a set, they hold at most the data inlining row limit
	set<idx_t> ToSet() const {
		set<idx_t> result;
		ForEach([&](idx_t position) { result.insert(result.end(), position); });
		return result;
	}

private:
	void StartMask() {
		use_mask = true;
		count = 0;
		GrowMask(MaxValue<idx_t>(row_count, 1));
	}

	//! Grows the mask to `rows`, the new rows aren't deleted
	void GrowMask(idx_t rows) {
		storage.resize(ValidityMask::EntryCount(rows), ValidityMask::ValidityBuffer::MAX_ENTRY);
		mask.Initialize(storage.data(), rows);
	}

	//! Rows of the file or one past the highest position, whichever is more. Only kept up in list mode.
	idx_t row_count;
	bool use_mask = false;
	bool finalized = false;
	//! The positions or the mask words, depending on use_mask
	counted_vector<uint64_t> storage;
	ValidityMask mask;
	idx_t count = 0;
};

} // namespace duckdb
