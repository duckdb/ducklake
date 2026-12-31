#include "storage/ducklake_inlined_data.hpp"
#include "storage/ducklake_counted_sort.hpp"

#include "duckdb/main/client_context.hpp"
#include "duckdb/storage/buffer_manager.hpp"

#include <algorithm>
#include <numeric>
#include <tuple>

namespace duckdb {

unique_ptr<ColumnDataCollection> DuckLakeInlinedData::CreateCollection(ClientContext &context,
                                                                       vector<LogicalType> types) {
	// the buffer manager of the context ends with its connection
	return make_uniq<ColumnDataCollection>(BufferManager::GetBufferManager(*context.db), std::move(types));
}

//! What a row is ordered by and where it is stored, rows with the same keys stay in the order they are stored in
struct StoredRow {
	int64_t first_key;
	int64_t last_key;
	uint32_t chunk_idx;
	uint32_t row_idx;

	bool operator<(const StoredRow &other) const {
		return std::tie(first_key, last_key, chunk_idx, row_idx) <
		       std::tie(other.first_key, other.last_key, other.chunk_idx, other.row_idx);
	}
};

//! Calls the callback with each row, in the order they are stored in
template <class F>
static void ForEachStoredRow(const ColumnDataCollection &rows, const vector<column_t> &order_columns, F &&callback) {
	uint32_t chunk_idx = 0;
	for (auto &chunk : rows.Chunks(order_columns)) {
		auto first_keys = chunk.data.front().Values<int64_t>();
		auto last_keys = chunk.data.back().Values<int64_t>();
		for (uint32_t row_idx = 0; row_idx < chunk.size(); row_idx++) {
			callback(StoredRow {first_keys[row_idx].GetValue(), last_keys[row_idx].GetValue(), chunk_idx, row_idx});
		}
		chunk_idx++;
	}
}

unique_ptr<ColumnDataCollection> DuckLakeInlinedData::OrderRows(ClientContext &context,
                                                                unique_ptr<ColumnDataCollection> rows,
                                                                const vector<column_t> &order_columns) {
	// rows are stored in this order unless they were updated or the catalog reused the space of deleted rows
	bool ordered = true;
	StoredRow previous {NumericLimits<int64_t>::Minimum(), NumericLimits<int64_t>::Minimum(), 0, 0};
	ForEachStoredRow(*rows, order_columns, [&](const StoredRow &row) {
		ordered = ordered && !(row < previous);
		previous = row;
	});
	if (ordered) {
		return rows;
	}
	counted_vector<StoredRow> stored_rows(BufferAllocator::Get(context));
	stored_rows.reserve(rows->Count());
	ForEachStoredRow(*rows, order_columns, [&](const StoredRow &row) { stored_rows.push_back(row); });
	SortCounted(stored_rows);

	vector<ColumnDataChunkPosition> chunk_positions;
	ColumnDataChunkCursor cursor(*rows);
	while (cursor.Next()) {
		chunk_positions.push_back(cursor.Position());
	}
	auto result = make_uniq<ColumnDataCollection>(context, rows->Types());
	ColumnDataAppendState append_state;
	result->InitializeAppend(append_state);
	ColumnDataScanState scan_state;
	rows->InitializeScan(scan_state);
	DataChunk chunk;
	rows->InitializeScanChunk(chunk);

	// the rows are gathered in parts that take a small share of the memory, and every part can read all chunks again
	static constexpr idx_t MAX_PART_BYTES = 64ULL << 20ULL;
	static constexpr idx_t MAX_MEMORY_FRACTION = 16;
	auto max_memory = BufferManager::GetBufferManager(context).GetMaxMemory();
	auto max_part_bytes = MinValue<idx_t>(max_memory / MAX_MEMORY_FRACTION, MAX_PART_BYTES);
	auto row_bytes = rows->SizeInBytes() / rows->Count() + 1;
	auto part_size = ClampValue<idx_t>(max_part_bytes / row_bytes, 1, rows->Count());
	DataChunk part;
	part.Initialize(context, rows->Types(), part_size);
	SelectionVector part_order(part_size);
	SelectionVector chunk_rows(STANDARD_VECTOR_SIZE);
	vector<idx_t> by_chunk;
	for (idx_t offset = 0; offset < stored_rows.size(); offset += part_size) {
		auto count = MinValue<idx_t>(stored_rows.size() - offset, part_size);
		// a part is gathered chunk by chunk, so that each chunk is read once for it
		by_chunk.resize(count);
		std::iota(by_chunk.begin(), by_chunk.end(), offset);
		std::sort(by_chunk.begin(), by_chunk.end(),
		          [&](idx_t left, idx_t right) { return stored_rows[left].chunk_idx < stored_rows[right].chunk_idx; });
		part.Reset();
		for (idx_t i = 0; i < count;) {
			auto chunk_idx = stored_rows[by_chunk[i]].chunk_idx;
			idx_t chunk_count = 0;
			for (; i < count && stored_rows[by_chunk[i]].chunk_idx == chunk_idx; i++) {
				part_order.set_index(by_chunk[i] - offset, i);
				chunk_rows.set_index(chunk_count++, stored_rows[by_chunk[i]].row_idx);
			}
			rows->SeekScan(scan_state, chunk_positions[chunk_idx]);
			rows->Scan(scan_state, chunk);
			part.Append(chunk, chunk_rows, chunk_count);
		}
		for (idx_t i = 0; i < count; i += STANDARD_VECTOR_SIZE) {
			auto vector_count = MinValue<idx_t>(count - i, STANDARD_VECTOR_SIZE);
			SelectionVector vector_order(part_order.data() + i, vector_count);
			result->Append(append_state, part, vector_order, vector_count);
		}
	}
	return result;
}

idx_t DuckLakeInlinedData::Count() const {
	if (data) {
		return data->Count();
	}
	return external_row_count;
}

bool DuckLakeInlinedData::HasPreservedRowIds() const {
	return !row_ids.empty();
}

int64_t DuckLakeInlinedData::GetOutputRowId(idx_t position) const {
	if (HasPreservedRowIds()) {
		return row_ids[position];
	}
	return NumericCast<int64_t>(DuckLakeConstants::TRANSACTION_LOCAL_ROW_ID_START + position);
}

void DuckLakeInlinedData::MergeRowIds(const DuckLakeInlinedData &new_data, idx_t new_data_count) {
	if (!new_data.HasPreservedRowIds() && !HasPreservedRowIds()) {
		return;
	}
	if (!HasPreservedRowIds()) {
		// if the existing data doesnt have preserved row ids, we assign them sequentially from
		// transaction local id
		idx_t existing_count = data->Count() - new_data_count;
		row_ids.reserve(existing_count + new_data.row_ids.size());
		row_ids.resize(existing_count);
		std::iota(row_ids.begin(), row_ids.end(),
		          NumericCast<int64_t>(DuckLakeConstants::TRANSACTION_LOCAL_ROW_ID_START));
	}
	if (new_data.HasPreservedRowIds()) {
		// if this is already preserved we can just insert it
		row_ids.insert(row_ids.end(), new_data.row_ids.begin(), new_data.row_ids.end());
	} else {
		// new data doesnt preserve row_ids, we need to use the TRANSACTION_LOCAL_ROW_ID_START
		int64_t next_id = NumericCast<int64_t>(DuckLakeConstants::TRANSACTION_LOCAL_ROW_ID_START);
		if (!row_ids.empty()) {
			// we only use max_id if it's guaranteed to be transactional (over next_id)
			auto max_id = *std::max_element(row_ids.begin(), row_ids.end());
			if (max_id >= next_id) {
				next_id = max_id + 1;
			}
		}
		auto new_start = row_ids.size();
		row_ids.resize(new_start + new_data_count);
		std::iota(row_ids.begin() + NumericCast<int64_t>(new_start), row_ids.end(), next_id);
	}
}

} // namespace duckdb
