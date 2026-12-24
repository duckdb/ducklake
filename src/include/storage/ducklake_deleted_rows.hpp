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
#include "duckdb/common/types/validity_mask.hpp"
#include "duckdb/common/vector.hpp"

namespace duckdb {

//! Deleted positions of one data file, as a sorted list or a row mask, whichever is smaller.
//! Memory comes from the buffer allocator so it counts against memory_limit. Finalize() before reading.
class DuckLakeDeletedRows {
public:
	//! row_count_p is the rows of the data file, zero if unknown. expected is the number of deletes about to be added.
	explicit DuckLakeDeletedRows(ClientContext &context, idx_t row_count_p = 0, idx_t expected = 0)
	    : allocator(BufferAllocator::Get(context)), row_count(row_count_p) {
		if (row_count > 0 && expected > ValidityMask::EntryCount(row_count)) {
			StartMask();
		} else {
			Reserve(expected * sizeof(idx_t));
		}
	}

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
		if ((position_count + 1) * sizeof(idx_t) > storage.GetSize()) {
			Reserve(MaxValue<idx_t>(storage.GetSize() * 2, 64 * sizeof(idx_t)));
		}
		Positions()[position_count++] = position;
		// only past the end when we didn't know the row count, StartMask sizes the mask from it
		row_count = MaxValue(row_count, position + 1);
		if (position_count > ValidityMask::EntryCount(row_count)) {
			// enough deletes that the mask is smaller now, duplicates go away as we copy
			auto positions = std::move(storage);
			auto data = reinterpret_cast<const idx_t *>(positions.get());
			StartMask();
			for (idx_t i = 0; i < position_count; i++) {
				if (mask.RowIsValid(data[i])) {
					mask.SetInvalid(data[i]);
					count++;
				}
			}
			position_count = 0;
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
			auto begin = Positions();
			// the positions up to count are sorted since the last call
			std::sort(begin + count, begin + position_count);
			std::inplace_merge(begin, begin + count, begin + position_count);
			position_count = NumericCast<idx_t>(std::unique(begin, begin + position_count) - begin);
			count = position_count;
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
			auto data = reinterpret_cast<const idx_t *>(storage.get());
			for (idx_t i = 0; i < position_count; i++) {
				callback(data[i]);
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
	idx_t *Positions() {
		return reinterpret_cast<idx_t *>(storage.get());
	}

	//! Grows the positions to at least `bytes`, keeping the ones we have
	void Reserve(idx_t bytes) {
		if (bytes <= storage.GetSize() || bytes == 0) {
			return;
		}
		auto grown = allocator.Allocate(bytes);
		if (position_count > 0) {
			memcpy(grown.get(), storage.get(), position_count * sizeof(idx_t));
		}
		storage = std::move(grown);
	}

	void StartMask() {
		use_mask = true;
		count = 0;
		storage = AllocatedData();
		GrowMask(MaxValue<idx_t>(row_count, 1));
	}

	//! Grows the mask to `rows`, the new rows aren't deleted
	void GrowMask(idx_t rows) {
		auto old_bytes = storage.GetSize();
		auto grown = allocator.Allocate(ValidityMask::EntryCount(rows) * sizeof(validity_t));
		if (old_bytes > 0) {
			memcpy(grown.get(), storage.get(), old_bytes);
		}
		memset(grown.get() + old_bytes, 0xFF, grown.GetSize() - old_bytes);
		storage = std::move(grown);
		mask.Initialize(reinterpret_cast<validity_t *>(storage.get()), rows);
	}

	Allocator &allocator;
	//! Rows of the file or one past the highest position, whichever is more. Only kept up in list mode.
	idx_t row_count;
	bool use_mask = false;
	bool finalized = false;
	//! The positions or the mask words, depending on use_mask
	AllocatedData storage;
	idx_t position_count = 0;
	ValidityMask mask;
	idx_t count = 0;
};

} // namespace duckdb
