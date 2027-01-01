#include "storage/ducklake_inlined_data.hpp"

#include "duckdb/common/types/column/column_data_consumer.hpp"
#include "duckdb/execution/operator/persistent/copy_batch_slicer.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/connection.hpp"
#include "duckdb/parser/parser.hpp"
#include "duckdb/parser/query_node/select_node.hpp"
#include "duckdb/parser/statement/select_statement.hpp"
#include "duckdb/parser/tableref/column_data_ref.hpp"
#include "duckdb/storage/buffer_manager.hpp"

#include <algorithm>
#include <numeric>

namespace duckdb {

unique_ptr<ColumnDataCollection> DuckLakeInlinedData::CreateCollection(ClientContext &context,
                                                                       vector<LogicalType> types) {
	// the buffer manager of the context ends with its connection
	return make_uniq<ColumnDataCollection>(BufferManager::GetBufferManager(*context.db), std::move(types));
}

//! One key per row that orders the rows of a chunk by one or two BIGINT columns
static vector<hugeint_t> GetOrderKeys(const DataChunk &chunk, column_t first_column, column_t last_column) {
	auto first_values = chunk.data[first_column].Values<int64_t>();
	auto last_values = chunk.data[last_column].Values<int64_t>();
	vector<hugeint_t> keys;
	keys.reserve(chunk.size());
	for (idx_t i = 0; i < chunk.size(); i++) {
		keys.emplace_back(first_values[i].GetValue(), static_cast<uint64_t>(last_values[i].GetValue()));
	}
	return keys;
}

//! Sorts the rows of a single chunk, which takes less time than a query
static unique_ptr<ColumnDataCollection> SortChunk(ClientContext &context, ColumnDataCollection &rows,
                                                  const vector<column_t> &order_columns) {
	auto result = make_uniq<ColumnDataCollection>(context, rows.Types());
	ColumnDataAppendState append_state;
	result->InitializeAppend(append_state);
	for (auto &chunk : rows.Chunks()) {
		auto keys = GetOrderKeys(chunk, order_columns.front(), order_columns.back());
		vector<sel_t> positions(keys.size());
		std::iota(positions.begin(), positions.end(), 0);
		std::sort(positions.begin(), positions.end(),
		          [&](sel_t left, sel_t right) { return keys[left] < keys[right]; });
		result->Append(append_state, chunk, SelectionVector(positions.data(), positions.size()), positions.size());
	}
	return result;
}

//! Sorts rows in DuckDB, which holds up to a row group of them in memory
static unique_ptr<ColumnDataCollection> SortRows(Connection &connection, ColumnDataCollection &rows,
                                                 const vector<column_t> &order_columns) {
	vector<string> order;
	for (auto &column : order_columns) {
		order.push_back("col" + to_string(column + 1) + " ASC");
	}
	auto statement = make_uniq<SelectStatement>();
	statement->query = "FROM inlined_data ORDER BY " + StringUtil::Join(order, ", ");
	statement->node = Parser::GetBuiltinParser().ParseSelectNode(statement->query);
	auto &from_table = statement->node->Cast<SelectNode>().from_table;
	from_table = make_uniq<ColumnDataRef>(rows);
	from_table->alias = "inlined_data";
	auto result = connection.Query(std::move(statement), ChunkFormat::BufferManaged());
	result->ThrowIfError("Failed to order inlined rows: ");
	return result->TakeCollection();
}

//! Moves rows into parts, each holds the rows of one range of keys
static vector<unique_ptr<ColumnDataCollection>> SplitRows(ClientContext &context, unique_ptr<ColumnDataCollection> rows,
                                                          const vector<column_t> &order_columns, hugeint_t first_key,
                                                          hugeint_t range_size, idx_t part_count) {
	vector<unique_ptr<ColumnDataCollection>> parts;
	for (idx_t i = 0; i < part_count; i++) {
		parts.push_back(make_uniq<ColumnDataCollection>(context, rows->Types()));
	}
	vector<column_t> column_ids(rows->ColumnCount());
	std::iota(column_ids.begin(), column_ids.end(), 0);
	// rows that were read do not spill to disk again
	ColumnDataConsumer consumer(*rows, std::move(column_ids));
	consumer.InitializeScan();
	ColumnDataConsumerScanState scan_state;
	scan_state.current_chunk_state.properties = ColumnDataScanProperties::ALLOW_ZERO_COPY;
	DataChunk chunk;
	rows->InitializeScanChunk(chunk);
	while (consumer.AssignChunk(scan_state)) {
		consumer.ScanChunk(scan_state, chunk);
		vector<vector<sel_t>> part_rows(part_count);
		auto keys = GetOrderKeys(chunk, order_columns.front(), order_columns.back());
		for (idx_t i = 0; i < keys.size(); i++) {
			auto part_idx = Hugeint::Cast<idx_t>((keys[i] - first_key) / range_size);
			part_rows[part_idx].push_back(NumericCast<sel_t>(i));
		}
		for (idx_t i = 0; i < part_count; i++) {
			auto &selected = part_rows[i];
			if (selected.empty()) {
				continue;
			}
			// a part is only pinned while rows are added to it
			ColumnDataAppendState append_state;
			parts[i]->InitializeAppend(append_state);
			parts[i]->Append(append_state, chunk, SelectionVector(selected.data(), selected.size()), selected.size());
		}
		consumer.FinishChunk(scan_state);
	}
	return parts;
}

unique_ptr<ColumnDataCollection> DuckLakeInlinedData::OrderRows(Connection &connection,
                                                                unique_ptr<ColumnDataCollection> rows,
                                                                const vector<column_t> &order_columns) {
	static constexpr idx_t MAX_MEMORY_FRACTION = 8;
	auto &context = *connection.context;
	auto &buffer_manager = BufferManager::GetBufferManager(context);
	auto max_bytes = MaxValue<idx_t>(buffer_manager.GetMaxMemory() / MAX_MEMORY_FRACTION, 1);
	// a sort holds every value of its rows, a collection can store repeated values once
	CopyBatchSlicer slicer(rows->Types(), max_bytes);
	idx_t total_bytes = 0;
	bool is_ordered = true;
	auto first_key = NumericLimits<hugeint_t>::Maximum();
	auto last_key = NumericLimits<hugeint_t>::Minimum();
	for (auto &chunk : rows->Chunks()) {
		for (auto row_size : slicer.ComputeRowSizes(chunk).Values<idx_t>()) {
			total_bytes += row_size.GetValue();
		}
		for (auto &key : GetOrderKeys(chunk, order_columns.front(), order_columns.back())) {
			is_ordered = is_ordered && key >= last_key;
			first_key = MinValue(first_key, key);
			last_key = MaxValue(last_key, key);
		}
	}
	// rows that were never updated are usually read in this order
	if (is_ordered) {
		return rows;
	}
	if (total_bytes <= max_bytes) {
		return rows->ChunkCount() == 1 ? SortChunk(context, *rows, order_columns)
		                               : SortRows(connection, *rows, order_columns);
	}
	// the last chunks of all parts have to fit in memory, a part that is still too large is split again
	auto chunk_bytes = MaxValue(total_bytes / rows->Count() * STANDARD_VECTOR_SIZE, buffer_manager.GetBlockAllocSize());
	auto part_count = MaxValue<idx_t>(2 * MinValue(total_bytes / max_bytes, max_bytes / chunk_bytes), 2);
	auto range_size = (last_key - first_key) / Hugeint::Convert(part_count) + 1;
	auto result = make_uniq<ColumnDataCollection>(context, rows->Types());
	for (auto &part : SplitRows(context, std::move(rows), order_columns, first_key, range_size, part_count)) {
		result->Combine(*OrderRows(connection, std::move(part), order_columns));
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
