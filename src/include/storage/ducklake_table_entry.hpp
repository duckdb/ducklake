//===----------------------------------------------------------------------===//
//                         DuckDB
//
// storage/ducklake_table_entry.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/catalog/catalog_entry/table_catalog_entry.hpp"
#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/catalog_entry/schema_catalog_entry.hpp"
#include "duckdb/parser/parsed_data/alter_table_info.hpp"
#include "storage/ducklake_stats.hpp"
#include "storage/ducklake_partition_data.hpp"
#include "storage/ducklake_sort_data.hpp"
#include "common/index.hpp"
#include "duckdb/common/unordered_set.hpp"
#include "storage/ducklake_field_data.hpp"
#include "common/local_change.hpp"
#include "storage/ducklake_metadata_manager.hpp"

namespace duckdb {
struct AlterTableInfo;
struct DuckLakeColumnInfo;
struct SetPartitionedByInfo;
struct SetTableOptionsInfo;
struct ResetTableOptionsInfo;
struct SetCommentInfo;
class DuckLakeTransaction;
class DuckLakeCatalog;
class ParsedExpression;

struct ColumnChangeInfo {
	vector<DuckLakeNewColumn> new_fields;
	vector<FieldIndex> dropped_fields;
	//! Fields retyped to a finer timestamp unit
	vector<FieldIndex> refined_timestamp_fields;
	//! The next column id after the new fields, unset when the change adds none
	optional_idx next_column_id;

	void DropField(const DuckLakeFieldId &field_id);
};

//! Returns the first GEOMETRY or VARIANT field at or below this one, whose bounds cannot be skipped
optional_ptr<const DuckLakeFieldId> FindStatsUnsupportedField(const DuckLakeFieldId &field_id);

class DuckLakeTableEntry : public TableCatalogEntry {
public:
	DuckLakeTableEntry(Catalog &catalog, SchemaCatalogEntry &schema, CreateTableInfo &info, TableIndex table_id,
	                   string table_uuid, string data_path, shared_ptr<DuckLakeFieldData> field_data,
	                   optional_idx next_column_id, vector<DuckLakeInlinedTableInfo> inlined_data_tables,
	                   LocalChange local_change);

public:
	const ColumnList &GetColumns() const override;

	TableIndex GetTableId() const {
		return table_id;
	}
	const string &GetTableUUID() const {
		return table_uuid;
	}
	bool IsTransactionLocal() const {
		return local_change.type != LocalChangeType::NONE;
	}
	LocalChange GetLocalChange() const {
		return local_change;
	}
	//! Whether the transaction changed the type of a column of this table
	bool ChangedColumnType();
	//! Whether this transaction added the field with ADD COLUMN
	bool AddedColumn(FieldIndex field_index);
	optional_ptr<DuckLakePartition> GetPartitionData() {
		return partition_data.get();
	}
	optional_ptr<const DuckLakePartition> GetPartitionData() const {
		return partition_data.get();
	}
	//! Whether this entry starts a new partition spec with the same fields
	bool StartsPartitionSpec() const {
		return starts_partition_spec;
	}
	optional_ptr<DuckLakeSort> GetSortData() {
		return sort_data.get();
	}
	optional_ptr<const DuckLakeSort> GetSortData() const {
		return sort_data.get();
	}
	DuckLakeFieldData &GetFieldData() {
		return *field_data;
	}
	const DuckLakeFieldData &GetFieldData() const {
		return *field_data;
	}
	//! Field indexes whose min/max bounds are not recorded, including children of a skipped field
	unordered_set<idx_t> GetSkippedStatsFields() const;
	//! Refuses a field added below a skipped column whose statistics cannot be skipped
	void ValidateAddedFieldsCanSkipStats(const DuckLakeFieldId &parent_id, const DuckLakeFieldId &new_field_id) const;
	//! The topmost fields of this entry that the previous entry does not have
	duckdb::set<FieldIndex> GetNewFields(const DuckLakeTableEntry &previous) const;
	//! The statistics of count rows that were written before the given fields were added
	map<FieldIndex, DuckLakeColumnStats> GetAddedFieldStats(const duckdb::set<FieldIndex> &added_fields,
	                                                        idx_t count) const;
	const ColumnChangeInfo &GetChangedFields() const {
		return *changed_fields;
	}
	const vector<DuckLakeInlinedTableInfo> &GetInlinedDataTables() const {
		return inlined_data_tables;
	}
	//! Whether an inlined data table of the schema version has the columns of the last schema change
	static bool IsCurrentInlinedDataTable(idx_t schema_version, optional_idx last_schema_change);
	bool HasCurrentInlinedDataTable(optional_idx last_schema_change) const;
	//! The inlined data tables at the snapshot, without the flushed ones when local changes are included
	vector<DuckLakeInlinedTableInfo> GetInlinedDataTables(DuckLakeTransaction &transaction, DuckLakeSnapshot snapshot,
	                                                      bool include_local_changes = true) const;
	const ColumnDefinition &GetColumnByFieldId(FieldIndex field_index) const;
	//! Returns the root field id of a column
	const DuckLakeFieldId &GetFieldId(PhysicalIndex column_index) const;
	//! Returns the field id of a column by a column path.
	// If name_offset is provided and column_names points to a field **within** the variant, the variant column is
	// returned and the offset in the column_names vector where the variant is located
	const DuckLakeFieldId &GetFieldId(const vector<Identifier> &column_names,
	                                  optional_ptr<optional_idx> name_offset = nullptr) const;
	//! Returns the field id of a column by a column path if it exists (and nullptr otherwise)
	optional_ptr<const DuckLakeFieldId> TryGetFieldId(const vector<Identifier> &column_names,
	                                                  optional_ptr<optional_idx> name_offset = nullptr) const;
	static optional_ptr<const DuckLakeFieldId> TryGetFieldId(const ColumnList &columns,
	                                                         const DuckLakeFieldData &field_data,
	                                                         const vector<Identifier> &column_names,
	                                                         optional_ptr<optional_idx> name_offset = nullptr);
	//! Returns the field id of a column by a field index
	optional_ptr<const DuckLakeFieldId> GetFieldId(FieldIndex field_index) const;
	void SetPartitionData(unique_ptr<DuckLakePartition> partition_data);
	void SetSortData(unique_ptr<DuckLakeSort> sort_data);
	//! CREATE TABLE WITH options, persisted at commit
	const map<string, string> &GetTableOptions() const {
		return table_options;
	}
	void SetTableOptions(map<string, string> options);
	shared_ptr<DuckLakeTableStats> GetTableStats(ClientContext &context);
	shared_ptr<DuckLakeTableStats> GetTableStats(DuckLakeTransaction &transaction);
	idx_t GetNetDataFileRowCount(DuckLakeTransaction &transaction, DuckLakeSnapshot snapshot);
	idx_t GetNetInlinedRowCount(DuckLakeTransaction &transaction, DuckLakeSnapshot snapshot);

	//! Gets the top-level not-null fields
	identifier_set_t GetNotNullFields() const;
	void ThrowNotNullViolation(const Identifier &column_name) const;

	DuckLakeTableInfo GetTableInfo() const;
	vector<DuckLakeColumnInfo> GetTableColumns() const;

public:
	unique_ptr<BaseStatistics> GetStatistics(ClientContext &context, column_t column_id) override;
	//! The statistics for a scan of the snapshot the transaction reads
	unique_ptr<BaseStatistics> GetScanStatistics(ClientContext &context, column_t column_id);

	TableFunction GetScanFunction(ClientContext &context, unique_ptr<FunctionData> &bind_data) override;
	TableFunction GetScanFunction(ClientContext &context, unique_ptr<FunctionData> &bind_data,
	                              const EntryLookupInfo &lookup_info) override;
	//! The scan of an entry looked up by id, which this transaction may have renamed since
	TableFunction GetScanFunctionById(ClientContext &context, unique_ptr<FunctionData> &bind_data,
	                                  const EntryLookupInfo &lookup_info);

	TableStorageInfo GetStorageInfo(ClientContext &context) override;

	unique_ptr<CatalogEntry> Alter(ClientContext &context, DuckLakeTransaction &transaction, AlterTableInfo &info);
	unique_ptr<CatalogEntry> Alter(DuckLakeTransaction &transaction, SetCommentInfo &info);
	unique_ptr<CatalogEntry> Alter(DuckLakeTransaction &transaction, SetColumnCommentInfo &info);

	void BindUpdateConstraints(Binder &binder, LogicalGet &get, LogicalProjection &proj, LogicalUpdate &update,
	                           ClientContext &context) override;

	DuckLakeColumnInfo GetColumnInfo(FieldIndex field_index) const;
	DuckLakeColumnInfo GetAddColumnInfo() const;

	static DuckLakeColumnInfo ConvertColumn(const Identifier &name, const LogicalType &type,
	                                        const DuckLakeFieldId &field_id);
	//! The column ids the attached branch gives the fields it adds to this table
	DuckLakeColumnIdBlock ColumnIdBlock() const;
	void RequireNextColumnId(DuckLakeTransaction &transaction);
	//! The column id of the next added column, every column id this branch gave the table is below it
	idx_t GetNextColumnId(DuckLakeTransaction &transaction);

	const string &DataPath() const;
	virtual_column_map_t GetVirtualColumns() const override;
	vector<column_t> GetRowIdColumns() const override;

	//! Validate that every sort-expression column reference exists in the column list.
	static void ValidateSortExpressionColumns(const ColumnList &columns, const vector<OrderByNode> &orders);
	//! Resolves skip_stats_columns names to the stored field ids
	static string ResolveSkippedStatsColumns(DuckLakeTableEntry &table, const Value &val);
	static string ResolveSkippedStatsColumns(const ColumnList &columns, const DuckLakeFieldData &field_data,
	                                         optional_ptr<const DuckLakePartition> partition_data,
	                                         const Identifier &table_name, const Value &val);
	//! Validates table options and normalizes their values
	static map<string, string> ParseTableOptions(ClientContext &context, DuckLakeCatalog &catalog,
	                                             const case_insensitive_map_t<unique_ptr<ParsedExpression>> &options,
	                                             const ColumnList &columns, const DuckLakeFieldData &field_data,
	                                             optional_ptr<const DuckLakePartition> partition_data,
	                                             const Identifier &table_name);

	//! Build a DuckLakePartition from raw partition expressions (allocates a transaction-local id).
	static unique_ptr<DuckLakePartition> BuildPartitionData(DuckLakeTransaction &transaction, const ColumnList &columns,
	                                                        DuckLakeFieldData &field_data,
	                                                        const vector<unique_ptr<ParsedExpression>> &partition_keys);
	//! Build a DuckLakeSort from a vector of OrderByNode (allocates a transaction-local id).
	static unique_ptr<DuckLakeSort> BuildSortData(DuckLakeTransaction &transaction, const ColumnList &columns,
	                                              const vector<OrderByNode> &orders);
	//! Build a DuckLakeSort from bare SORTED BY expressions (wraps each ASC/ORDER_DEFAULT).
	static unique_ptr<DuckLakeSort> BuildSortData(DuckLakeTransaction &transaction, const ColumnList &columns,
	                                              const vector<unique_ptr<ParsedExpression>> &sort_keys);

private:
	unique_ptr<CatalogEntry> AlterEntry(ClientContext &context, DuckLakeTransaction &transaction, AlterTableInfo &info);
	bool CanUseGlobalStats(DuckLakeTransaction &transaction) const;
	unique_ptr<CatalogEntry> AlterTable(DuckLakeTransaction &transaction, RenameTableInfo &info);
	unique_ptr<CatalogEntry> AlterTable(DuckLakeTransaction &transaction, SetPartitionedByInfo &info);
	//! Whether a bucket column of the new spec changed its bucket type since the last commit
	bool BucketTypesChanged(DuckLakeTransaction &transaction, DuckLakeTableEntry &table);
	unique_ptr<CatalogEntry> AlterTable(ClientContext &context, DuckLakeTransaction &transaction, SetNotNullInfo &info);
	unique_ptr<CatalogEntry> AlterTable(DuckLakeTransaction &transaction, DropNotNullInfo &info);
	unique_ptr<CatalogEntry> AlterTable(ClientContext &context, DuckLakeTransaction &transaction,
	                                    RenameColumnInfo &info);
	unique_ptr<CatalogEntry> AlterTable(ClientContext &context, DuckLakeTransaction &transaction, AddColumnInfo &info);
	unique_ptr<CatalogEntry> AlterTable(DuckLakeTransaction &transaction, RemoveColumnInfo &info);
	unique_ptr<CatalogEntry> AlterTable(DuckLakeTransaction &transaction, ChangeColumnTypeInfo &info);
	unique_ptr<CatalogEntry> AlterTable(DuckLakeTransaction &transaction, AddFieldInfo &info);
	unique_ptr<CatalogEntry> AlterTable(DuckLakeTransaction &transaction, RemoveFieldInfo &info);
	unique_ptr<CatalogEntry> AlterTable(DuckLakeTransaction &transaction, RenameFieldInfo &info);
	unique_ptr<CatalogEntry> AlterTable(DuckLakeTransaction &transaction, SetDefaultInfo &info);
	unique_ptr<CatalogEntry> AlterTable(DuckLakeTransaction &transaction, SetSortedByInfo &info);
	unique_ptr<CatalogEntry> AlterTable(ClientContext &context, DuckLakeTransaction &transaction,
	                                    SetTableOptionsInfo &info);
	unique_ptr<CatalogEntry> AlterTable(ClientContext &context, DuckLakeTransaction &transaction,
	                                    ResetTableOptionsInfo &info);
	//! The entry of a column type change, which starts a new partition spec when bucket hashes change
	unique_ptr<CatalogEntry> AlterColumnType(DuckLakeTransaction &transaction, CreateTableInfo &info,
	                                         unique_ptr<ColumnChangeInfo> change_info,
	                                         shared_ptr<DuckLakeFieldData> new_field_data);

	unique_ptr<DuckLakeFieldId> GetNestedEvolution(const DuckLakeFieldId &source_id, const LogicalType &target,
	                                               ColumnChangeInfo &result, optional_idx parent_idx);
	unique_ptr<DuckLakeFieldId> TypePromotion(const DuckLakeFieldId &source_id, const LogicalType &target,
	                                          ColumnChangeInfo &result, optional_idx parent_idx);

	void CheckSupportedType(const LogicalType &type);
	//! The first id of the fields an ALTER adds, which lies above every field of the table
	idx_t FirstNewColumnId() const;
	//! Sets the next column id, refused past the ids of the block
	void SetNextColumnId(idx_t next_id);

public:
	// ! Create a DuckLakeTableEntry from an ALTER
	DuckLakeTableEntry(DuckLakeTableEntry &parent, CreateTableInfo &info, LocalChange local_change);
	// ! Create a DuckLakeTableEntry from an ADD COLUMN, the context reads the default of the existing rows
	DuckLakeTableEntry(DuckLakeTableEntry &parent, CreateTableInfo &info, LocalChange local_change,
	                   ClientContext &context, const Value &initial_default = Value());
	DuckLakeTableEntry(DuckLakeTableEntry &parent, CreateTableInfo &info, SetDefaultLocalChange local_change,
	                   ClientContext &context);

	// ! Create a DuckLakeTableEntry from a RENAME COLUMN
	DuckLakeTableEntry(DuckLakeTableEntry &parent, CreateTableInfo &info, LocalChange local_change,
	                   const Identifier &new_name);
	// ! Create a DuckLakeTableEntry from a REMOVE COLUMN
	DuckLakeTableEntry(DuckLakeTableEntry &parent, CreateTableInfo &info, LocalChange local_change,
	                   unique_ptr<ColumnChangeInfo> changed_fields);
	// ! Create a DuckLakeTableEntry from a CHANGE COLUMN TYPE
	DuckLakeTableEntry(DuckLakeTableEntry &parent, CreateTableInfo &info, LocalChange local_change,
	                   unique_ptr<ColumnChangeInfo> changed_fields, shared_ptr<DuckLakeFieldData> new_field_data);
	// ! Create a DuckLakeTableEntry from a SET PARTITION KEY
	DuckLakeTableEntry(DuckLakeTableEntry &parent, CreateTableInfo &info, unique_ptr<DuckLakePartition> partition_data);
	// ! Create a DuckLakeTableEntry from a SET SORT KEY
	DuckLakeTableEntry(DuckLakeTableEntry &parent, CreateTableInfo &info, unique_ptr<DuckLakeSort> sort_data);

protected:
	ColumnList columns;

private:
	TableIndex table_id;
	string table_uuid;
	string data_path;
	shared_ptr<DuckLakeFieldData> field_data;
	optional_idx next_column_id;
	vector<DuckLakeInlinedTableInfo> inlined_data_tables;
	LocalChange local_change;
	unique_ptr<DuckLakePartition> partition_data;
	bool starts_partition_spec = false;
	unique_ptr<DuckLakeSort> sort_data;
	map<string, string> table_options;
	// only set for REMOVED_COLUMN
	unique_ptr<ColumnChangeInfo> changed_fields;
};

} // namespace duckdb
