#include "storage/ducklake_deleted_rows.hpp"
#include "storage/ducklake_deletes_with_snapshots.hpp"
#include "storage/ducklake_counted_sort.hpp"

namespace duckdb {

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
