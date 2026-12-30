#include "functions/ducklake_table_functions.hpp"
#include "duckdb/catalog/catalog.hpp"
#include "storage/ducklake_catalog.hpp"
#include "storage/ducklake_transaction.hpp"
#include "common/ducklake_util.hpp"
#include "storage/ducklake_transaction_changes.hpp"
#include "storage/ducklake_table_entry.hpp"
#include "storage/ducklake_scan.hpp"
#include "storage/ducklake_multi_file_reader.hpp"
#include "duckdb/main/query_result.hpp"
#include "duckdb/planner/tableref/bound_at_clause.hpp"

namespace duckdb {

//! Binds the scan of the changes of a table up to the end snapshot, the caller sets where they start
static DuckLakeFunctionInfo &BindChangesScan(ClientContext &context, TableFunctionBindInput &input,
                                             vector<LogicalType> &return_types, vector<Identifier> &names,
                                             DuckLakeCatalog &catalog, const string &table_name,
                                             const DuckLakeSnapshot &end_snapshot, DuckLakeScanType scan_type,
                                             unique_ptr<FunctionData> &bind_data) {
	BoundAtClause end_version_clause("version", Value::BIGINT(NumericCast<int64_t>(end_snapshot.snapshot_id)));
	EntryLookupInfo lookup(CatalogType::TABLE_ENTRY, QualifiedName(Identifier(table_name)), end_version_clause,
	                       QueryErrorContext());
	if (input.inputs[1].IsNull()) {
		throw BinderException("Schema cannot be NULL");
	}
	auto &table =
	    DuckLakeBaseMetadataFunction::GetTableEntry(context, catalog, input.inputs[1].GetValue<string>(), lookup,
	                                                "Data change feed functions only support tables.");

	input.table_function = BoundTableFunction(table.GetScanFunction(context, bind_data, lookup));

	auto &function_info = input.table_function.function_info->Cast<DuckLakeFunctionInfo>();
	// a column of the table named like the snapshot id or row id of the changes would hide them
	auto virtual_columns = table.GetVirtualColumns();
	vector<Identifier> output_names {virtual_columns.at(DuckLakeMultiFileReader::COLUMN_IDENTIFIER_SNAPSHOT_ID).name,
	                                 virtual_columns.at(COLUMN_IDENTIFIER_ROW_ID).name};
	for (const auto &column_name : function_info.column_names) {
		output_names.emplace_back(column_name);
	}
	QueryResult::DeduplicateColumns(output_names);
	names.assign(output_names.begin() + 2, output_names.end());
	return_types = function_info.column_types;
	function_info.scan_type = scan_type;
	if (scan_type == DuckLakeScanType::SCAN_DELETIONS) {
		// Per-row deletion snapshots are populated after the file reader applies pushed filters.
		input.table_function.filter_pushdown = false;
	}
	return function_info;
}

static unique_ptr<FunctionData> DuckLakeTableChangesBind(ClientContext &context, TableFunctionBindInput &input,
                                                         vector<LogicalType> &return_types, vector<Identifier> &names,
                                                         DuckLakeScanType scan_type) {
	auto start_at_clause = DuckLakeTableFunctionUtil::AtClauseFromValue(input.inputs[3]);
	auto end_at_clause = DuckLakeTableFunctionUtil::AtClauseFromValue(input.inputs[4]);

	auto &catalog = DuckLakeBaseMetadataFunction::GetCatalog(context, input);
	auto &transaction = DuckLakeTransaction::Get(context, catalog);
	auto table_name = DuckLakeTableFunctionUtil::GetTableName(input.inputs[2]);
	// the end of a change feed is the newest snapshot at or before its timestamp, also before expired snapshots
	auto end_snapshot = transaction.GetSnapshot(end_at_clause, SnapshotBound::UPPER_BOUND);
	unique_ptr<FunctionData> bind_data;
	auto &function_info =
	    BindChangesScan(context, input, return_types, names, catalog, table_name, end_snapshot, scan_type, bind_data);
	function_info.start_snapshot =
	    make_uniq<DuckLakeSnapshot>(transaction.GetSnapshot(start_at_clause, SnapshotBound::LOWER_BOUND));
	return bind_data;
}

static unique_ptr<FunctionData> DuckLakeTableInsertionsBind(ClientContext &context, TableFunctionBindInput &input,
                                                            vector<LogicalType> &return_types,
                                                            vector<Identifier> &names) {
	return DuckLakeTableChangesBind(context, input, return_types, names, DuckLakeScanType::SCAN_INSERTIONS);
}

static unique_ptr<FunctionData> DuckLakeTableDeletionsBind(ClientContext &context, TableFunctionBindInput &input,
                                                           vector<LogicalType> &return_types,
                                                           vector<Identifier> &names) {
	return DuckLakeTableChangesBind(context, input, return_types, names, DuckLakeScanType::SCAN_DELETIONS);
}

static unique_ptr<FunctionData> DuckLakeTableChangesSinceBind(ClientContext &context, TableFunctionBindInput &input,
                                                              vector<LogicalType> &return_types,
                                                              vector<Identifier> &names, DuckLakeScanType scan_type) {
	auto &catalog = DuckLakeTableFunctionUtil::GetBranchCatalog(context, input);
	auto &transaction = DuckLakeTransaction::Get(context, catalog);
	auto table_name = DuckLakeTableFunctionUtil::GetTableName(input.inputs[2]);
	auto side = DuckLakeTableFunctionUtil::BranchSideFromInput(context, catalog, input.inputs[3], input);
	auto steps = DuckLakeMetadataManager::ReadBranchSteps(*transaction.GetMetadataManager().QueryBranchSteps(side));
	transaction.VerifyAttachedBranchRow();
	auto expired = DuckLakeMetadataManager::ExpiredBranchSteps(side, steps);
	if (expired.count > 0) {
		// the feed over a range with expired snapshots can miss changes without an error
		auto gone = expired.count == 1
		                ? StringUtil::Format("snapshot %llu was expired and the rows it changed are not all kept",
		                                     expired.first_snapshot)
		                : StringUtil::Format("%llu snapshots from %llu to %llu were expired and the rows they "
		                                     "changed are not all kept",
		                                     expired.count, expired.first_snapshot, expired.last_snapshot);
		throw InvalidInputException("Cannot read the row changes since snapshot %llu: %s", side.after_snapshot, gone);
	}
	BoundAtClause end_clause("version", Value::BIGINT(NumericCast<int64_t>(side.last_snapshot)));
	auto end_snapshot = transaction.GetSnapshot(end_clause, SnapshotBound::UPPER_BOUND);
	unique_ptr<FunctionData> bind_data;
	auto &function_info =
	    BindChangesScan(context, input, return_types, names, catalog, table_name, end_snapshot, scan_type, bind_data);
	// the changes start above the shared snapshot, a base that continues from above the head shares all of it
	auto start_snapshot = end_snapshot;
	start_snapshot.snapshot_id = MinValue(side.after_snapshot, side.last_snapshot) + 1;
	function_info.start_snapshot = make_uniq<DuckLakeSnapshot>(start_snapshot);
	return bind_data;
}

static unique_ptr<FunctionData> DuckLakeTableInsertionsSinceBind(ClientContext &context, TableFunctionBindInput &input,
                                                                 vector<LogicalType> &return_types,
                                                                 vector<Identifier> &names) {
	return DuckLakeTableChangesSinceBind(context, input, return_types, names, DuckLakeScanType::SCAN_INSERTIONS);
}

static unique_ptr<FunctionData> DuckLakeTableDeletionsSinceBind(ClientContext &context, TableFunctionBindInput &input,
                                                                vector<LogicalType> &return_types,
                                                                vector<Identifier> &names) {
	return DuckLakeTableChangesSinceBind(context, input, return_types, names, DuckLakeScanType::SCAN_DELETIONS);
}

// LCOV_EXCL_START
static void DuckLakeChangesExecute(ClientContext &context, TableFunctionInput &data_p, DataChunk &output) {
	// LCOV_EXCL_STOP
	throw InternalException("DuckLakeChangesExecute should never be called");
}

static TableFunctionSet GetChangesFunctions(const char *name, table_function_bind_t bind) {
	TableFunctionSet set(name);
	// a tag mixes only with a snapshot id, so a quoted timestamp next to a timestamp stays a timestamp
	// HUGEINT for a snapshot id, the type that the integer types up to 64 bits cast to, also the unsigned ones
	vector<pair<LogicalType, LogicalType>> bound_types {{LogicalType::HUGEINT, LogicalType::HUGEINT},
	                                                    {LogicalType::TIMESTAMP_TZ, LogicalType::TIMESTAMP_TZ},
	                                                    {LogicalType::VARCHAR, LogicalType::VARCHAR},
	                                                    {LogicalType::HUGEINT, LogicalType::VARCHAR},
	                                                    {LogicalType::VARCHAR, LogicalType::HUGEINT}};
	for (auto &types : bound_types) {
		set.AddFunction(TableFunction(FunctionSignature()
		                                  .AddPositionalOnly("catalog", LogicalType::VARCHAR)
		                                  .AddPositionalOnly("schema_name", LogicalType::VARCHAR)
		                                  .AddPositionalOnly("table_name", LogicalType::VARCHAR)
		                                  .AddPositionalOnly("start_snapshot", types.first)
		                                  .AddPositionalOnly("end_snapshot", types.second),
		                              DuckLakeChangesExecute, bind));
	}
	return set;
}

static TableFunction GetChangesSinceFunction(const char *name, table_function_bind_t bind) {
	return TableFunction(name,
	                     FunctionSignature()
	                         .AddPositionalOnly("catalog", LogicalType::VARCHAR)
	                         .AddPositionalOnly("schema_name", LogicalType::VARCHAR)
	                         .AddPositionalOnly("table_name", LogicalType::VARCHAR)
	                         .AddPositionalOnly("base_branch", LogicalType::VARCHAR),
	                     DuckLakeChangesExecute, bind);
}

TableFunctionSet DuckLakeTableInsertionsFunction::GetFunctions() {
	return GetChangesFunctions("ducklake_table_insertions", DuckLakeTableInsertionsBind);
}

TableFunction DuckLakeTableInsertionsFunction::GetSinceFunction() {
	return GetChangesSinceFunction("ducklake_table_insertions_since", DuckLakeTableInsertionsSinceBind);
}

TableFunctionSet DuckLakeTableDeletionsFunction::GetFunctions() {
	return GetChangesFunctions("ducklake_table_deletions", DuckLakeTableDeletionsBind);
}

TableFunction DuckLakeTableDeletionsFunction::GetSinceFunction() {
	return GetChangesSinceFunction("ducklake_table_deletions_since", DuckLakeTableDeletionsSinceBind);
}
} // namespace duckdb
