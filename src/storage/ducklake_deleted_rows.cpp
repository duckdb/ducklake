#include "storage/ducklake_deleted_rows.hpp"
#include "storage/ducklake_deletes_with_snapshots.hpp"

#include "duckdb/common/algorithm.hpp"
#include "duckdb/common/sorting/buffered_merge.hpp"
#include "vergesort.h"

namespace duckdb {

//! Sorts as DuckDB does, the buffer that merges sorted runs counts against memory_limit too
template <class T>
static void SortCounted(counted_vector<T> &entries) {
	auto sort_unordered = [](T *begin, T *end) {
		std::sort(begin, end);
	};
	SortMergeBuffer buffer(entries.get_allocator().GetAllocator(), entries.size(), sizeof(T));
	duckdb_vergesort::vergesort(entries.data(), entries.data() + entries.size(), std::less<T>(), sort_unordered,
	                            BufferedMergePolicy<T>(buffer));
}

void DuckLakeDeletedRows::Finalize() {
	if (!use_mask && !finalized) {
		SortCounted(storage);
		storage.erase(std::unique(storage.begin(), storage.end()), storage.end());
		count = storage.size();
	}
	finalized = true;
}

void DuckLakeDeletesWithSnapshots::Finalize() {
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

} // namespace duckdb
