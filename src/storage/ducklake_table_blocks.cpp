#include "storage/ducklake_table_blocks.hpp"

#include "duckdb/common/algorithm.hpp"
#include "duckdb/common/limits.hpp"
#include "storage/ducklake_schema_entry.hpp"
#include "storage/ducklake_table_entry.hpp"

namespace duckdb {

DuckLakeTableBlocks::DuckLakeTableBlocks(DuckLakeSnapshot snapshot, DuckLakeTableRowKinds row_kinds)
    : snapshot(snapshot), row_kinds(row_kinds) {
}

DuckLakeTableBlocks::~DuckLakeTableBlocks() {
}

idx_t DuckLakeTableBlocks::GetFurtherBlocks(idx_t earlier_loads, bool is_lookup) const {
	idx_t single_block_loads = 2;
	if (is_lookup) {
		// a load takes about as long as the tables of one block, so in a big lake more of them can read only their own
		single_block_loads = MaxValue<idx_t>(tables.size() / (16 * BLOCK_SIZE), single_block_loads);
	}
	if (earlier_loads < single_block_loads) {
		return 0;
	}
	// a query that goes on mostly reads tables of many more blocks
	static constexpr idx_t LOAD_SIZES[] = {4, 16, MAX_BLOCKS_PER_LOAD};
	return LOAD_SIZES[MinValue<idx_t>(earlier_loads - single_block_loads, 2)] - 1;
}

idx_t DuckLakeTableBlocks::AddTable(TableIndex table_id, DuckLakeSchemaEntry &schema) {
	D_ASSERT(tables.empty() || tables.back().id < table_id);
	auto position = tables.size();
	if (position % BLOCK_SIZE == 0) {
		block_loads.emplace_back();
	}
	tables.push_back(Table {table_id, schema});
	return position;
}

optional_idx DuckLakeTableBlocks::FindTable(TableIndex table_id) const {
	auto entry = std::lower_bound(tables.begin(), tables.end(), table_id,
	                              [](const Table &table, TableIndex id) { return table.id < id; });
	if (entry == tables.end() || entry->id != table_id) {
		return optional_idx();
	}
	return NumericCast<idx_t>(entry - tables.begin());
}

idx_t DuckLakeTableBlocks::FirstPosition(const BlockRange &range) const {
	return range.first * BLOCK_SIZE;
}

idx_t DuckLakeTableBlocks::EndPosition(const BlockRange &range) const {
	return MinValue<idx_t>((range.last + 1) * BLOCK_SIZE, tables.size());
}

DuckLakeTableRange DuckLakeTableBlocks::GetTableRange(const BlockRange &range) const {
	return DuckLakeTableRange {tables[FirstPosition(range)].id, tables[EndPosition(range) - 1].id};
}

vector<TableIndex> DuckLakeTableBlocks::GetTableIds(const BlockRange &range) const {
	vector<TableIndex> table_ids;
	for (auto position = FirstPosition(range); position < EndPosition(range); position++) {
		table_ids.push_back(tables[position].id);
	}
	return table_ids;
}

map<SchemaIndex, string> DuckLakeTableBlocks::GetSchemaPaths(const BlockRange &range) const {
	map<SchemaIndex, string> schema_paths;
	for (auto position = FirstPosition(range); position < EndPosition(range); position++) {
		auto &schema = GetSchema(position);
		schema_paths.emplace(schema.GetSchemaId(), schema.DataPath());
	}
	return schema_paths;
}

bool DuckLakeTableBlocks::BlockLoad::CanServe(const MetadataView &reader) const {
	if (view.id == reader.id) {
		return true;
	}
	if (view.has_own_expiry && !found_all_rows) {
		// all others see the rows that this expiry removed, for good if it rolls back
		return false;
	}
	if (reader.newest_snapshot_id.IsValid() &&
	    view.newest_snapshot_id.GetIndex() > reader.newest_snapshot_id.GetIndex()) {
		return false;
	}
	if (number <= reader.ended_loads) {
		// the metadata transaction of the reader began after the load
		return true;
	}
	return view.expired_snapshots.IsValid() && reader.expired_snapshots.IsValid() &&
	       view.expired_snapshots.GetIndex() <= reader.expired_snapshots.GetIndex();
}

optional_ptr<const DuckLakeTableBlocks::BlockLoad> DuckLakeTableBlocks::FindLoad(idx_t block,
                                                                                 const MetadataView &view) const {
	for (auto &load : block_loads[block]) {
		if (load.CanServe(view)) {
			return load;
		}
	}
	return nullptr;
}

shared_ptr<DuckLakeTableEntry> DuckLakeTableBlocks::FindSameEntry(idx_t position,
                                                                  const DuckLakeTableEntry &entry) const {
	for (auto &load : block_loads[position / BLOCK_SIZE]) {
		auto &other_entry = load.entries[position % BLOCK_SIZE];
		// a flush can remove inlined data tables, and only an expiry removes other rows
		if (other_entry && load.found_all_rows && other_entry->GetInlinedDataTables() == entry.GetInlinedDataTables()) {
			return other_entry;
		}
	}
	return nullptr;
}

vector<reference<DuckLakeTableEntry>> DuckLakeTableBlocks::GetEntries(const vector<idx_t> &positions,
                                                                      const MetadataView &view) const {
	vector<reference<DuckLakeTableEntry>> result;
	lock_guard<mutex> guard(lock);
	for (auto position : positions) {
		auto load = FindLoad(position / BLOCK_SIZE, view);
		auto entry = load ? load->entries[position % BLOCK_SIZE].get() : nullptr;
		if (entry) {
			result.push_back(*entry);
		}
	}
	return result;
}

optional_ptr<DuckLakeTableEntry> DuckLakeTableBlocks::GetAnyEntry(idx_t position) const {
	lock_guard<mutex> guard(lock);
	for (auto &load : block_loads[position / BLOCK_SIZE]) {
		auto &entry = load.entries[position % BLOCK_SIZE];
		if (entry) {
			return entry.get();
		}
	}
	return nullptr;
}

bool DuckLakeTableBlocks::FindMissingBlocks(const vector<idx_t> &positions, const MetadataView &view,
                                            idx_t further_blocks, BlockRange &missing) const {
	set<idx_t> missing_blocks;
	lock_guard<mutex> guard(lock);
	for (auto position : positions) {
		auto block = position / BLOCK_SIZE;
		if (!FindLoad(block, view)) {
			missing_blocks.insert(block);
		}
	}
	if (missing_blocks.empty()) {
		return false;
	}
	auto first_block = *missing_blocks.begin();
	auto last_block = first_block;
	auto add_block = [&](idx_t block) {
		if (last_block - first_block + 1 == MAX_BLOCKS_PER_LOAD || FindLoad(block, view)) {
			return false;
		}
		if (missing_blocks.find(block) != missing_blocks.end()) {
			return true;
		}
		if (further_blocks == 0) {
			return false;
		}
		further_blocks--;
		return true;
	};
	while (last_block + 1 < block_loads.size() && add_block(last_block + 1)) {
		last_block++;
	}
	while (first_block > 0 && add_block(first_block - 1)) {
		first_block--;
	}
	missing = BlockRange {first_block, last_block};
	return true;
}

bool DuckLakeTableBlocks::IsLoaded(const BlockRange &range, const MetadataView &view) const {
	lock_guard<mutex> guard(lock);
	for (auto block = range.first; block <= range.last; block++) {
		if (!FindLoad(block, view)) {
			return false;
		}
	}
	return true;
}

void DuckLakeTableBlocks::AddLoad(const BlockRange &range, const MetadataView &view, idx_t load_number,
                                  bool found_all_rows, map<TableIndex, LoadedTable> loaded_tables) {
	lock_guard<mutex> guard(lock);
	for (auto block = range.first; block <= range.last; block++) {
		if (FindLoad(block, view)) {
			// another transaction loaded the block together with other ones
			continue;
		}
		BlockLoad load {view, load_number, range, found_all_rows, {}};
		BlockRange single_block {block, block};
		for (auto position = FirstPosition(single_block); position < EndPosition(single_block); position++) {
			auto &table = loaded_tables[tables[position].id];
			auto entry = table.entry ? FindSameEntry(position, *table.entry) : nullptr;
			if (!entry) {
				loaded_memory += table.estimated_memory;
				entry = std::move(table.entry);
			}
			load.entries.push_back(std::move(entry));
		}
		loaded_memory += sizeof(BlockLoad) + load.entries.size() * sizeof(shared_ptr<DuckLakeTableEntry>);
		block_loads[block].push_back(std::move(load));
	}
}

DuckLakeTableBlocks::BlockRange DuckLakeTableBlocks::GetLoadedBlocks(TableIndex table_id,
                                                                     const MetadataView &view) const {
	auto block = FindTable(table_id).GetIndex() / BLOCK_SIZE;
	lock_guard<mutex> guard(lock);
	auto load = FindLoad(block, view);
	return load ? load->blocks : BlockRange {block, block};
}

idx_t DuckLakeTableBlocks::GetMemory() const {
	lock_guard<mutex> guard(lock);
	return tables.size() * sizeof(Table) + loaded_memory;
}

} // namespace duckdb
