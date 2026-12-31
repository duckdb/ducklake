//===----------------------------------------------------------------------===//
//                         DuckDB
//
// storage/ducklake_table_blocks.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "common/ducklake_snapshot.hpp"
#include "common/index.hpp"
#include "duckdb/common/constants.hpp"
#include "duckdb/common/map.hpp"
#include "duckdb/common/mutex.hpp"
#include "duckdb/common/optional_idx.hpp"
#include "duckdb/common/set.hpp"
#include "duckdb/common/shared_ptr.hpp"
#include "duckdb/common/vector.hpp"
#include "storage/ducklake_metadata_info.hpp"

namespace duckdb {
class DuckLakeSchemaEntry;
class DuckLakeTableEntry;

//! The tables of a catalog set whose entries load when they are read, in blocks of tables with consecutive ids
//! Transactions share what they load, a loaded entry lives as long as the set
class DuckLakeTableBlocks {
public:
	//! A lake with more tables loads them in blocks
	static constexpr idx_t MAX_TABLES_LOADED_AT_ONCE = 1000;
	//! Loading this many tables takes little longer than loading one, smaller blocks need more loads for many tables
	static constexpr idx_t BLOCK_SIZE = 256;
	//! Bounds the memory that the rows of a load take next to the entries they become
	static constexpr idx_t MAX_BLOCKS_PER_LOAD = 64;

	//! The blocks from the first to the last one, both included
	struct BlockRange {
		idx_t first;
		idx_t last;
	};
	struct LoadedTable {
		shared_ptr<DuckLakeTableEntry> entry;
		idx_t estimated_memory = 0;
	};
	//! What a transaction sees of the metadata, which decides whether it can use what another one loaded
	//! A flush or an expiry removes rows for the transactions after it that those before it still see
	//! It commits a snapshot or deletes one along with them, without which no transaction can tell that they are gone
	struct MetadataView {
		//! Differs for every metadata transaction
		idx_t id = 0;
		//! How many loads of any transaction had ended when the metadata transaction began
		idx_t ended_loads = 0;
		//! The newest snapshot and its schema version, not set before the transaction reads it
		optional_idx newest_snapshot_id;
		optional_idx newest_schema_version;
		//! How many older snapshots a committed expiry removed, 0 if the newest one shows every expiry
		//! Not set before a load needs it, and unknown behind an expiry of the transaction itself
		optional_idx expired_snapshots;
		//! Whether the transaction expired snapshots that all others still see
		bool has_own_expiry = false;

		void SetNewestSnapshot(const DuckLakeSnapshot &snapshot) {
			newest_snapshot_id = snapshot.snapshot_id;
			newest_schema_version = snapshot.schema_version;
		}
	};

	DuckLakeTableBlocks(DuckLakeSnapshot snapshot, DuckLakeTableRowKinds row_kinds);
	~DuckLakeTableBlocks();

	//! How many blocks a load can read that the query does not need yet, given how many loads it has made before
	idx_t GetFurtherBlocks(idx_t earlier_loads, bool is_lookup) const;

	//! Adds a table and returns its position, the tables are added in the order of their ids
	idx_t AddTable(TableIndex table_id, DuckLakeSchemaEntry &schema);

	//! The snapshot that every block is loaded at
	const DuckLakeSnapshot &GetSnapshot() const {
		return snapshot;
	}
	const DuckLakeTableRowKinds &GetRowKinds() const {
		return row_kinds;
	}
	//! The position of the table, invalid if the set does not have it
	optional_idx FindTable(TableIndex table_id) const;
	TableIndex GetTableId(idx_t position) const {
		return tables[position].id;
	}
	DuckLakeSchemaEntry &GetSchema(idx_t position) const {
		return tables[position].schema;
	}
	//! The ids of the first and the last table of the blocks
	DuckLakeTableRange GetTableRange(const BlockRange &blocks) const;
	vector<TableIndex> GetTableIds(const BlockRange &blocks) const;
	//! The data paths of the schemas that have tables in the blocks
	map<SchemaIndex, string> GetSchemaPaths(const BlockRange &blocks) const;

	//! The entries of the tables whose blocks are loaded for a transaction with the view, without tables that are gone
	vector<reference<DuckLakeTableEntry>> GetEntries(const vector<idx_t> &positions, const MetadataView &view) const;
	//! The entry of any load that found the table, for what never changes
	optional_ptr<DuckLakeTableEntry> GetAnyEntry(idx_t position) const;
	//! Finds what to load next before a transaction with the view reads the tables at the positions, false if nothing
	//! One load reads blocks that follow each other, up to further_blocks of them before the tables need them
	bool FindMissingBlocks(const vector<idx_t> &positions, const MetadataView &view, idx_t further_blocks,
	                       BlockRange &missing) const;
	bool IsLoaded(const BlockRange &blocks, const MetadataView &view) const;
	//! Adds the tables of the blocks that a transaction with the view loaded, the number is that of the ended loads
	void AddLoad(const BlockRange &blocks, const MetadataView &view, idx_t load_number, bool found_all_rows,
	             map<TableIndex, LoadedTable> loaded_tables);
	//! The blocks that one load read together with the block of the table
	BlockRange GetLoadedBlocks(TableIndex table_id, const MetadataView &view) const;
	//! The estimated memory of the tables and their loaded entries
	idx_t GetMemory() const;

private:
	struct Table {
		TableIndex id;
		reference<DuckLakeSchemaEntry> schema;
	};
	//! What a transaction loaded of a block
	struct BlockLoad {
		MetadataView view;
		idx_t number;
		//! The blocks that it loaded together
		BlockRange blocks;
		//! Whether no expiry had removed a row of the tables
		bool found_all_rows;
		//! One entry for each table of the block, nullptr if the transaction did not find the table
		vector<shared_ptr<DuckLakeTableEntry>> entries;

		//! Whether the load found every row that a transaction with the view sees
		bool CanServe(const MetadataView &reader) const;
	};
	idx_t FirstPosition(const BlockRange &blocks) const;
	//! One past the last position
	idx_t EndPosition(const BlockRange &blocks) const;
	//! The first load of the block that the view can use, so a transaction keeps to one
	optional_ptr<const BlockLoad> FindLoad(idx_t block, const MetadataView &view) const;
	//! The entry that another load built from the same rows as this one, nullptr if none did
	shared_ptr<DuckLakeTableEntry> FindSameEntry(idx_t position, const DuckLakeTableEntry &entry) const;

private:
	const DuckLakeSnapshot snapshot;
	const DuckLakeTableRowKinds row_kinds;
	vector<Table> tables;
	//! Guards the members below, not held while blocks load
	mutable mutex lock;
	//! The loads of each block, more than one if a transaction could not use what another one loaded
	vector<vector<BlockLoad>> block_loads;
	idx_t loaded_memory = 0;
};

} // namespace duckdb
