#include "storage/ducklake_inlined_data.hpp"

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

//! Whether rows are stored in the order of one or two BIGINT columns
static bool IsOrdered(const ColumnDataCollection &rows, const vector<column_t> &order_columns) {
	auto previous = make_pair(NumericLimits<int64_t>::Minimum(), NumericLimits<int64_t>::Minimum());
	for (auto &chunk : rows.Chunks(order_columns)) {
		auto first_keys = chunk.data.front().Values<int64_t>();
		auto last_keys = chunk.data.back().Values<int64_t>();
		for (idx_t i = 0; i < chunk.size(); i++) {
			auto keys = make_pair(first_keys[i].GetValue(), last_keys[i].GetValue());
			if (keys < previous) {
				return false;
			}
			previous = keys;
		}
	}
	return true;
}

//! The positions of rows in the order of some columns
static unique_ptr<ColumnDataCollection> OrderPositions(Connection &connection, ColumnDataCollection &rows,
                                                       const vector<column_t> &order_columns) {
	vector<string> order;
	for (auto &column : order_columns) {
		order.push_back("col" + to_string(column + 1) + " ASC");
	}
	auto parser = Parser::GetBuiltinParser();
	auto select = make_uniq<SelectNode>();
	select->select_list = parser.ParseExpressionList("row_number() OVER () - 1 AS position");
	select->from_table = make_uniq<ColumnDataRef>(rows);
	select->from_table->alias = "inlined_data";
	auto modifier = make_uniq<OrderModifier>();
	modifier->orders = parser.ParseOrderList(StringUtil::Join(order, ", "));
	select->modifiers.push_back(std::move(modifier));
	auto statement = make_uniq<SelectStatement>();
	statement->node = std::move(select);
	auto result = connection.Query(std::move(statement), ChunkFormat::BufferManaged());
	result->ThrowIfError("Failed to order inlined rows: ");
	return result->TakeCollection();
}

//! The positions of the next rows of the result with their places in it, in the order in which the rows are stored
static vector<pair<idx_t, idx_t>> StoredOrder(const ColumnDataCollection &positions, ColumnDataScanState &state,
                                              DataChunk &chunk, idx_t offset, idx_t count) {
	vector<pair<idx_t, idx_t>> stored_rows;
	stored_rows.reserve(count);
	while (stored_rows.size() < count) {
		auto row = offset + stored_rows.size();
		positions.Seek(row, state, chunk);
		auto chunk_positions = chunk.data[0].Values<int64_t>();
		for (; row < MinValue(state.next_row_index, offset + count); row++) {
			auto position = chunk_positions[row - state.current_row_index].GetValue();
			stored_rows.emplace_back(NumericCast<idx_t>(position), row - offset);
		}
	}
	std::sort(stored_rows.begin(), stored_rows.end());
	return stored_rows;
}

//! Copies rows to a part of the result, returns false when they need more than a number of bytes
static bool GatherRows(const ColumnDataCollection &rows, ColumnDataScanState &state, DataChunk &chunk,
                       const vector<pair<idx_t, idx_t>> &stored_rows, DataChunk &part, idx_t max_bytes) {
	SelectionVector chunk_rows(STANDARD_VECTOR_SIZE);
	while (part.size() < stored_rows.size()) {
		auto row = part.size();
		rows.Seek(stored_rows[row].first, state, chunk);
		idx_t chunk_count = 0;
		for (; row < stored_rows.size() && stored_rows[row].first < state.next_row_index; row++) {
			chunk_rows.set_index(chunk_count++, stored_rows[row].first - state.current_row_index);
		}
		part.Append(chunk, chunk_rows, chunk_count);
		if (part.GetAllocationSize() > max_bytes) {
			return false;
		}
	}
	return true;
}

unique_ptr<ColumnDataCollection> DuckLakeInlinedData::OrderRows(Connection &connection,
                                                                unique_ptr<ColumnDataCollection> rows,
                                                                const vector<column_t> &order_columns) {
	// rows are stored in this order unless they were updated or the catalog reused the space of deleted rows
	if (IsOrdered(*rows, order_columns)) {
		return rows;
	}
	auto &context = *connection.context;
	auto positions = OrderPositions(connection, *rows, order_columns);
	ColumnDataScanState position_state;
	DataChunk position_chunk;
	positions->InitializeScan(position_state);
	positions->InitializeScanChunk(position_chunk);
	ColumnDataScanState row_state;
	DataChunk row_chunk;
	rows->InitializeScan(row_state);
	rows->InitializeScanChunk(row_chunk);
	auto result = make_uniq<ColumnDataCollection>(context, rows->Types());
	ColumnDataAppendState append_state;
	result->InitializeAppend(append_state);

	// a part of the result reads each stored chunk once, its size follows the size of the rows before it
	static constexpr idx_t MAX_MEMORY_FRACTION = 8;
	auto max_part_bytes = BufferManager::GetBufferManager(context).GetMaxMemory() / MAX_MEMORY_FRACTION;
	idx_t part_size = 1;
	idx_t offset = 0;
	while (offset < rows->Count()) {
		auto count = MinValue(part_size, rows->Count() - offset);
		auto stored_rows = StoredOrder(*positions, position_state, position_chunk, offset, count);
		DataChunk part;
		part.Initialize(BufferAllocator::Get(context), rows->Types(), count);
		if (!GatherRows(*rows, row_state, row_chunk, stored_rows, part, max_part_bytes) && count > 1) {
			part_size = count / 2;
			continue;
		}
		SelectionVector part_order(count);
		for (idx_t i = 0; i < count; i++) {
			part_order.set_index(stored_rows[i].second, i);
		}
		for (idx_t i = 0; i < count; i += STANDARD_VECTOR_SIZE) {
			auto append_count = MinValue<idx_t>(count - i, STANDARD_VECTOR_SIZE);
			result->Append(append_state, part, SelectionVector(part_order.data() + i, append_count), append_count);
		}
		offset += count;
		if (part.GetAllocationSize() < max_part_bytes / 4) {
			part_size = MinValue<idx_t>(2 * part_size, DEFAULT_ROW_GROUP_SIZE);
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
