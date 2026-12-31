//===----------------------------------------------------------------------===//
//                         DuckDB
//
// storage/ducklake_insert.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/execution/operator/persistent/physical_copy_to_file.hpp"
#include "duckdb/catalog/catalog_entry/schema_catalog_entry.hpp"
#include "duckdb/planner/parsed_data/bound_create_table_info.hpp"
#include "duckdb/execution/physical_plan_generator.hpp"
#include "duckdb/planner/operator/logical_copy_to_file.hpp"

#include "duckdb/execution/physical_operator.hpp"
#include "duckdb/common/index_vector.hpp"
#include "storage/ducklake_stats.hpp"
#include "common/ducklake_data_file.hpp"
#include "storage/ducklake_field_data.hpp"
#include "storage/ducklake_partition_data.hpp"
#include "storage/ducklake_sort_data.hpp"

namespace duckdb {
class DuckLakeCatalog;
class DuckLakeSchemaEntry;
class DuckLakeTableEntry;
class DuckLakeFieldData;
class DuckLakeInlineData;
struct DuckLakeCopyOptions;
struct DuckLakeCopyInput;
struct DuckLakeMergedDataFile;
struct DuckLakeOptionScope;
class DuckLakeTransaction;

enum class InsertVirtualColumns { NONE, WRITE_ROW_ID, WRITE_ROW_ID_AND_SNAPSHOT_ID };

class DuckLakeInsertGlobalState : public GlobalSinkState {
public:
	explicit DuckLakeInsertGlobalState(DuckLakeTableEntry &table);

	DuckLakeTableEntry &table;
	vector<DuckLakeDataFile> written_files;
	vector<string> empty_files;
	idx_t total_insert_count;
	identifier_set_t not_null_fields;
	//! Total rows flushed (used by flush_inlined_data)
	idx_t rows_flushed = 0;
};

//! Refuses NULL values of NOT NULL columns whose file statistics cannot show them
class DuckLakeVerifyNotNull : public PhysicalOperator {
public:
	static constexpr const PhysicalOperatorType TYPE = PhysicalOperatorType::EXTENSION;

public:
	DuckLakeVerifyNotNull(PhysicalPlan &physical_plan, PhysicalOperator &child, Identifier table_name,
	                      vector<pair<idx_t, Identifier>> columns);

	Identifier table_name;
	//! The index and name of every column to check
	vector<pair<idx_t, Identifier>> columns;

public:
	//! Adds the check to a plan that produces the physical columns of the table, if a column needs it
	static PhysicalOperator &Plan(PhysicalPlanGenerator &planner, DuckLakeTableEntry &table, PhysicalOperator &plan);

	OperatorResultType Execute(ExecutionContext &context, DataChunk &input, DataChunk &chunk,
	                           GlobalOperatorState &gstate, OperatorState &state) const override;
	bool ParallelOperator() const override {
		return true;
	}
	string GetName() const override;
};

struct DuckLakeInsertPipeline {
	reference<PhysicalOperator> root;
	optional_ptr<DuckLakeInlineData> inline_data;
	bool sorted = false;
	//! Whether the sort keys depend on the session, like getvariable()
	bool sort_requires_rebind = false;

	PhysicalOperator &AttachInsert(PhysicalPlanGenerator &planner, PhysicalOperator &insert, PhysicalOperator &copy);
};

class DuckLakeInsert : public PhysicalOperator {
public:
	//! INSERT INTO an existing table.
	DuckLakeInsert(PhysicalPlan &physical_plan, const vector<LogicalType> &types, DuckLakeTableEntry &table,
	               optional_idx partition_id, string encryption_key);
	//! CREATE TABLE AS: table created in GetGlobalSinkState; inline partition/sort specs prebuilt for the write.
	DuckLakeInsert(PhysicalPlan &physical_plan, const vector<LogicalType> &types, SchemaCatalogEntry &schema,
	               unique_ptr<BoundCreateTableInfo> info, string table_uuid, string table_data_path,
	               unique_ptr<DuckLakePartition> ctas_partition_data, unique_ptr<DuckLakeSort> ctas_sort_data,
	               map<string, string> ctas_table_options, string encryption_key);

	//! The table to insert into (only set for INSERT INTO; nullptr for CTAS until GetGlobalSinkState resolves)
	optional_ptr<DuckLakeTableEntry> table;
	//! Table schema, in case of CREATE TABLE AS
	optional_ptr<SchemaCatalogEntry> schema;
	//! Create table info, in case of CREATE TABLE AS
	unique_ptr<BoundCreateTableInfo> info;
	//! The table UUID, in case of CREATE TABLE AS
	string table_uuid;
	//! The table data path, in case of CREATE TABLE AS
	string table_data_path;
	//! Prebuilt CTAS partition spec (allocated at planning time to fix the write's partition_id).
	unique_ptr<DuckLakePartition> ctas_partition_data;
	//! Pre-built sort spec for CTAS (same lifecycle as ctas_partition_data).
	unique_ptr<DuckLakeSort> ctas_sort_data;
	//! Options from CREATE TABLE AS ... WITH
	map<string, string> ctas_table_options;
	//! The partition id we are writing into (if any)
	optional_idx partition_id;
	//! The encryption key used for writing the Parquet files
	string encryption_key;
	//! Whether the rows to insert depend on the rows of the table, like the NOT MATCHED rows of a MERGE
	bool reads_table = false;
	//! Whether the sort keys depend on the session, like getvariable()
	bool sort_requires_rebind = false;

public:
	// // Source interface
	SourceResultType GetDataInternal(ExecutionContext &context, DataChunk &chunk,
	                                 OperatorSourceInput &input) const override;

	bool IsSource() const override {
		return true;
	}

	static DuckLakeColumnStats ParseColumnStats(const LogicalType &type, const vector<Value> &stats);
	static unique_ptr<CopyInfo> GetParquetCopyInfo(const string &file_path, Value field_ids,
	                                               const string &encryption_key);
	//! The options of the parquet writer that a catalog, a schema or a table sets
	static void AddParquetOptions(const DuckLakeCatalog &catalog, const DuckLakeOptionScope &scope, CopyInfo &info);
	//! The rows and the bytes of a row group that a catalog, a schema or a table sets
	static void GetRowGroupLimits(const DuckLakeCatalog &catalog, const DuckLakeOptionScope &scope,
	                              idx_t &row_group_size, optional_idx &row_group_size_bytes);
	//! Limits row groups whose size is not set to bytes that every thread can hold in memory a few times
	static void LimitRowGroupToMemory(ClientContext &context, const DuckLakeCatalog &catalog,
	                                  const DuckLakeOptionScope &scope, optional_idx &row_group_size_bytes);
	static DuckLakeCopyOptions GetCopyOptions(ClientContext &context, DuckLakeCopyInput &copy_input);
	//! Write a committed data file again with the snapshots of its rows above the fork moved
	static DuckLakeDataFile MoveSnapshots(ClientContext &context, DuckLakeTransaction &transaction,
	                                      const DuckLakeMergedDataFile &data_file, idx_t fork, idx_t offset,
	                                      const std::function<void(const string &)> &on_create);
	//! The internal columns that data and delete files can hold besides the columns of the table
	static constexpr const char *ROW_ID_COLUMN = "_ducklake_internal_row_id";
	static constexpr const char *SNAPSHOT_ID_COLUMN = "_ducklake_internal_snapshot_id";
	//! The name under which a file stores an internal column, one that no column of the table has
	static Identifier InternalColumnName(const DuckLakeFieldData &field_data, const Identifier &name);
	static DuckLakeInsertPipeline PlanInsertPipeline(ClientContext &context, PhysicalPlanGenerator &planner,
	                                                 PhysicalOperator &plan, SchemaCatalogEntry &schema,
	                                                 const ColumnList &columns, const Identifier &table_name,
	                                                 optional_ptr<DuckLakeSort> sort_data, bool sort_on_insert,
	                                                 idx_t data_inlining_row_limit);
	static PhysicalOperator &PlanCopyForInsert(ClientContext &context, PhysicalPlanGenerator &planner,
	                                           DuckLakeCopyInput &copy_input, optional_ptr<PhysicalOperator> plan);
	static PhysicalOperator &PlanInsert(ClientContext &context, PhysicalPlanGenerator &planner,
	                                    DuckLakeTableEntry &table, string encryption_key);
	static void RemoveEmptyFiles(ClientContext &context, DuckLakeInsertGlobalState &gstate);
	static void AddWrittenFiles(DuckLakeInsertGlobalState &gstate, DataChunk &chunk, const string &encryption_key,
	                            optional_idx partition_id, bool set_snapshot_id = false);

	static const DuckLakeFieldId &GetTopLevelColumn(DuckLakeCopyInput &copy_input, FieldIndex field_id,
	                                                optional_idx &index);

public:
	// Sink interface
	SinkResultType Sink(ExecutionContext &context, DataChunk &chunk, OperatorSinkInput &input) const override;
	// SinkCombineResultType Combine(ExecutionContext &context, OperatorSinkCombineInput &input) const override;
	SinkFinalizeType Finalize(Pipeline &pipeline, Event &event, ClientContext &context,
	                          OperatorSinkFinalizeInput &input) const override;
	unique_ptr<GlobalSinkState> GetGlobalSinkState(ClientContext &context) const override;

	bool IsSink() const override {
		return true;
	}

	bool ParallelSink() const override {
		return false;
	}

	string GetName() const override;
	InsertionOrderPreservingMap<string> ParamsToString() const override;
};

struct DuckLakeCopyOptions {
	unique_ptr<LogicalCopyToFile> copy;
	//! Set of projection columns to execute prior to inserting (if any)
	vector<unique_ptr<Expression>> projection_list;
};

struct DuckLakeCopyInput {
	explicit DuckLakeCopyInput(ClientContext &context, DuckLakeTableEntry &table, const string &hive_partition = "");
	//! CTAS ctor: field_data (required) + optional partition_data supplied directly, before the table entry exists.
	DuckLakeCopyInput(ClientContext &context, DuckLakeSchemaEntry &schema, const ColumnList &columns,
	                  const string &data_path_p, DuckLakeFieldData &field_data,
	                  optional_ptr<DuckLakePartition> partition_data = nullptr);

	DuckLakeCatalog &catalog;
	optional_ptr<DuckLakePartition> partition_data;
	optional_ptr<DuckLakeFieldData> field_data;
	map<string, string> table_options;
	const ColumnList &columns;
	const string data_path;
	string encryption_key;
	SchemaIndex schema_id;
	TableIndex table_id;
	InsertVirtualColumns virtual_columns = InsertVirtualColumns::NONE;
	optional_idx get_table_index;
	//! Whether the rows reach the copy in the order they must be written in
	bool ordered_input = false;
};

} // namespace duckdb
