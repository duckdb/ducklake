//===----------------------------------------------------------------------===//
//                         DuckDB
//
// storage/ducklake_schema_entry.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/catalog/catalog_entry/schema_catalog_entry.hpp"
#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/catalog_entry/table_catalog_entry.hpp"
#include "duckdb/planner/parsed_data/bound_create_table_info.hpp"
#include "storage/ducklake_catalog_set.hpp"
#include "storage/ducklake_partition_data.hpp"
#include "storage/ducklake_sort_data.hpp"

namespace duckdb {
class DuckLakeTransaction;
struct DefaultTableMacro;

class DuckLakeSchemaEntry : public SchemaCatalogEntry {
public:
	DuckLakeSchemaEntry(Catalog &catalog, CreateSchemaInfo &info, SchemaIndex schema_id, string schema_uuid,
	                    string data_path, optional_ptr<DuckLakeSchemaEntry> parent_schema = nullptr);
	~DuckLakeSchemaEntry() override;

public:
	SchemaIndex GetSchemaId() const {
		return schema_id;
	}
	optional_ptr<DuckLakeSchemaEntry> ParentDuckLakeSchema() const {
		auto parent = GetParentSchema();
		return parent ? &parent->Cast<DuckLakeSchemaEntry>() : nullptr;
	}
	void SetParentSchema(DuckLakeSchemaEntry &parent);
	const string &PathKey() const;
	static string ChildPathKey(optional_ptr<const DuckLakeSchemaEntry> parent, const Identifier &name);
	const string &GetSchemaUUID() const {
		return schema_uuid;
	}
	const string &DataPath() const {
		return data_path;
	}

public:
	//! Create + register a DuckLakeTableEntry; prebuilt_* specs are supplied by CTAS.
	optional_ptr<CatalogEntry> CreateTableExtended(CatalogTransaction transaction, BoundCreateTableInfo &info,
	                                               string table_uuid, string table_data_path,
	                                               unique_ptr<DuckLakePartition> prebuilt_partition_data = nullptr,
	                                               unique_ptr<DuckLakeSort> prebuilt_sort_data = nullptr,
	                                               map<string, string> prebuilt_table_options = {},
	                                               vector<Value> initial_defaults = {});
	//! Data path for a new table in this schema, derived from the schema path, table name and uuid
	string GenerateTableDataPath(const string &table_uuid, const string &table_name) const;
	unique_ptr<CreateInfo> GetInfo() const override;
	optional_ptr<CatalogEntry> CreateTable(CatalogTransaction transaction, BoundCreateTableInfo &info) override;
	optional_ptr<CatalogEntry> CreateFunction(CatalogTransaction transaction, CreateFunctionInfo &info) override;
	optional_ptr<CatalogEntry> CreateIndex(CatalogTransaction transaction, CreateIndexInfo &info,
	                                       TableCatalogEntry &table) override;
	optional_ptr<CatalogEntry> CreateView(CatalogTransaction transaction, CreateViewInfo &info) override;
	//! Creates a view with the given uuid, a new one if it is empty
	optional_ptr<CatalogEntry> CreateViewExtended(CatalogTransaction transaction, CreateViewInfo &info,
	                                              string view_uuid);
	optional_ptr<CatalogEntry> CreateSequence(CatalogTransaction transaction, CreateSequenceInfo &info) override;
	optional_ptr<CatalogEntry> CreateType(CatalogTransaction transaction, CreateTypeInfo &info) override;
	void Alter(CatalogTransaction transaction, AlterInfo &info) override;
	void Scan(ClientContext &context, CatalogType type, const std::function<void(CatalogEntry &)> &callback) override;
	//! Of the tables that load in blocks, only those whose names pass the filter are loaded
	void Scan(ClientContext &context, SchemaScanInfo &info) override;
	//! Fails for tables that load in blocks, which takes a transaction
	void Scan(CatalogType type, const std::function<void(CatalogEntry &)> &callback) override;
	void DropEntry(ClientContext &context, DropInfo &info) override;
	//! Drops an entry, a replaced one without checking for tables that call it
	void DropEntry(ClientContext &context, DropInfo &info, bool replacing);
	//! Throws if a table calls one of the macros in its defaults or sort key
	static void ThrowIfTablesCallMacros(ClientContext &context, Catalog &catalog, const identifier_set_t &macro_names);
	optional_ptr<CatalogEntry> LookupEntry(CatalogTransaction transaction, const EntryLookupInfo &lookup_info) override;
	SimilarCatalogEntry GetSimilarEntry(CatalogTransaction transaction, const EntryLookupInfo &lookup_info) override;

	void AddEntry(CatalogType type, unique_ptr<CatalogEntry> entry);
	//! Adds a table that loads with its block
	void AddTable(DuckLakeTableBlocks &blocks, TableIndex table_id, const Identifier &table_name);
	//! The position in the blocks of each table that loads in blocks
	const case_insensitive_map_t<idx_t> &GetTablePositions() const {
		return table_positions;
	}
	void TryDropSchema(CatalogTransaction transaction, bool cascade);

	static bool CatalogTypeIsSupported(CatalogType type);
	//! The committed entries without the tables that load in blocks
	DuckLakeCatalogSet &GetCatalogSet(CatalogType type);

private:
	//! The entries as the transaction has them, those of tables that load in blocks are given
	void ScanEntries(DuckLakeTransaction &duck_transaction, CatalogType type,
	                 const vector<reference<DuckLakeTableEntry>> &loaded_tables,
	                 const std::function<void(CatalogEntry &)> &callback);
	//! Whether entries of the type can be tables that load in blocks
	bool LoadsInBlocks(CatalogType type) const {
		return table_blocks && (type == CatalogType::TABLE_ENTRY || type == CatalogType::VIEW_ENTRY);
	}
	bool HandleCreateConflict(CatalogTransaction transaction, CatalogType type, const Identifier &name,
	                          CreateInfo &info);

	optional_ptr<CatalogEntry> TryLoadBuiltInFunction(const Identifier &entry_name);
	optional_ptr<CatalogEntry> LoadBuiltInFunction(DefaultTableMacro macro);

private:
	SchemaIndex schema_id;
	string schema_uuid;
	string data_path;
	string path_key;
	DuckLakeCatalogSet child_schemas;
	//! The tables and views, without tables that load in blocks
	DuckLakeCatalogSet tables;
	optional_ptr<DuckLakeTableBlocks> table_blocks;
	case_insensitive_map_t<idx_t> table_positions;
	DuckLakeCatalogSet scalar_macros;
	DuckLakeCatalogSet table_macros;
	mutex default_function_lock;
	identifier_map_t<unique_ptr<CatalogEntry>> default_function_map;
};

} // namespace duckdb
