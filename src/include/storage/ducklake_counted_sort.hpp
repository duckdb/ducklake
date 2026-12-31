//===----------------------------------------------------------------------===//
//                         DuckDB
//
// storage/ducklake_counted_sort.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/algorithm.hpp"
#include "duckdb/common/sorting/buffered_merge.hpp"
#include "storage/ducklake_deleted_rows.hpp"
#include "vergesort.h"

namespace duckdb {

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

} // namespace duckdb
