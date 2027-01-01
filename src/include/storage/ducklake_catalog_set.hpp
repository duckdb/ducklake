//===----------------------------------------------------------------------===//
//                         DuckDB
//
// storage/ducklake_catalog_set.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/catalog/catalog.hpp"
#include "duckdb/common/case_insensitive_map.hpp"
#include "duckdb/catalog/catalog_entry.hpp"
#include "common/ducklake_snapshot.hpp"
#include "common/index.hpp"
#include "storage/ducklake_table_blocks.hpp"

namespace duckdb {
class DuckLakeTransaction;
class DuckLakeSchemaEntry;
class DuckLakeTableEntry;

using ducklake_entries_map_t = case_insensitive_map_t<unique_ptr<CatalogEntry>>;
//! The oid of an entry by its type and id
using ducklake_entry_oids_t = map<pair<CatalogType, idx_t>, idx_t>;

//! The DuckLakeCatalogSet contains a set of catalog entries for a given schema version of the DuckLake
//! Note that we don't need any locks to access this - the catalog set is constant for a given snapshot, except for the
//! entries of tables that load in blocks, which have their own lock
class DuckLakeCatalogSet {
public:
	DuckLakeCatalogSet();
	explicit DuckLakeCatalogSet(ducklake_entries_map_t catalog_entries_p);

	void CreateEntry(unique_ptr<CatalogEntry> entry);
	void CreateEntry(const string &key, unique_ptr<CatalogEntry> entry);
	//! Entries are keyed by their name, except in the set of schemas created by a transaction, which holds schemas of
	//! every depth and so keys them by their path key
	optional_ptr<CatalogEntry> GetEntry(const string &key);
	optional_ptr<CatalogEntry> GetEntry(const Identifier &name) {
		return GetEntry(name.GetIdentifierName());
	}
	unique_ptr<CatalogEntry> DropEntry(const string &key);
	unique_ptr<CatalogEntry> DropEntry(const Identifier &name) {
		return DropEntry(name.GetIdentifierName());
	}
	optional_ptr<CatalogEntry> GetEntryById(SchemaIndex index);
	//! The table or view of the id, nullptr for a table that loads in blocks
	optional_ptr<CatalogEntry> GetEntryOutsideBlocks(TableIndex index);
	//! The table or view of the id if any transaction loaded it, for what never changes
	optional_ptr<CatalogEntry> GetLoadedEntryById(TableIndex index);
	optional_ptr<CatalogEntry> GetEntryById(MacroIndex index);
	void AddEntry(DuckLakeSchemaEntry &schema, TableIndex id, unique_ptr<CatalogEntry> entry);
	void AddEntry(DuckLakeSchemaEntry &schema, MacroIndex id, unique_ptr<CatalogEntry> entry);
	void MoveEntriesTo(vector<unique_ptr<CatalogEntry>> &result);

	const ducklake_entries_map_t &GetEntries() const {
		return catalog_entries;
	}
	const map<SchemaIndex, reference<DuckLakeSchemaEntry>> &GetSchemaIdMap() {
		return schema_entry_map;
	}
	//! The tables and views without the tables that load in blocks, also once they are loaded
	const map<TableIndex, reference<CatalogEntry>> &GetEntriesOutsideBlocks() const {
		return table_entry_map;
	}
	void SetTableBlocks(unique_ptr<DuckLakeTableBlocks> blocks);
	//! The tables if they load in blocks, nullptr if the set was loaded with them
	optional_ptr<DuckLakeTableBlocks> GetTableBlocks() const {
		return table_blocks.get();
	}
	//! Whether the set has a table or view of the id, loaded or not
	bool HasTable(TableIndex index) const;
	idx_t TotalEntryCount() const {
		return catalog_entries.size() + table_entry_map.size() + macro_entry_map.size();
	}
	//! An entry of a transaction with the entries it replaced, newest first
	template <class ENTRY>
	static vector<reference<ENTRY>> EntryChain(CatalogEntry &newest) {
		vector<reference<ENTRY>> chain;
		reference<CatalogEntry> entry = newest;
		while (true) {
			chain.push_back(entry.get().Cast<ENTRY>());
			if (!entry.get().HasChild()) {
				return chain;
			}
			entry = entry.get().Child();
		}
	}

private:
	void RegisterSchema(DuckLakeSchemaEntry &schema);

private:
	ducklake_entries_map_t catalog_entries;
	map<SchemaIndex, reference<DuckLakeSchemaEntry>> schema_entry_map;
	map<TableIndex, reference<CatalogEntry>> table_entry_map;
	map<MacroIndex, reference<CatalogEntry>> macro_entry_map;
	unique_ptr<DuckLakeTableBlocks> table_blocks;
};

} // namespace duckdb
