#include "functions/ducklake_table_functions.hpp"
#include "storage/ducklake_catalog.hpp"
#include "storage/ducklake_table_entry.hpp"
#include "storage/ducklake_transaction.hpp"
#include "common/ducklake_util.hpp"
#include "storage/ducklake_transaction_changes.hpp"
#include "duckdb/planner/tableref/bound_at_clause.hpp"

namespace duckdb {

static void AddFileInfo(DuckLakeFileData &file_info, vector<Value> &row_values) {
	// add the file info - if we have a file
	if (file_info.path.empty()) {
		// no file - push NULL values
		// this can happen for delete files
		row_values.emplace_back();
		row_values.emplace_back();
		row_values.emplace_back();
		row_values.emplace_back();
		return;
	}
	row_values.emplace_back(file_info.path);
	row_values.push_back(Value::UBIGINT(file_info.file_size_bytes));
	if (file_info.footer_size.IsValid()) {
		row_values.push_back(Value::UBIGINT(file_info.footer_size.GetIndex()));
	} else {
		row_values.emplace_back();
	}
	if (file_info.encryption_key.empty()) {
		row_values.emplace_back();
	} else {
		row_values.emplace_back(Value::BLOB_RAW(file_info.encryption_key));
	}
}

static unique_ptr<FunctionData> DuckLakeListFilesBind(ClientContext &context, TableFunctionBindInput &input,
                                                      vector<LogicalType> &return_types, vector<Identifier> &names) {
	auto &catalog = DuckLakeBaseMetadataFunction::GetCatalog(context, input);
	auto &transaction = DuckLakeTransaction::Get(context, catalog);

	names.emplace_back("data_file");
	return_types.emplace_back(LogicalType::VARCHAR);

	names.emplace_back("data_file_size_bytes");
	return_types.emplace_back(LogicalType::UBIGINT);

	names.emplace_back("data_file_footer_size");
	return_types.emplace_back(LogicalType::UBIGINT);

	names.emplace_back("data_file_encryption_key");
	return_types.emplace_back(LogicalType::BLOB);

	names.emplace_back("delete_file");
	return_types.emplace_back(LogicalType::VARCHAR);

	names.emplace_back("delete_file_size_bytes");
	return_types.emplace_back(LogicalType::UBIGINT);

	names.emplace_back("delete_file_footer_size");
	return_types.emplace_back(LogicalType::UBIGINT);

	names.emplace_back("delete_file_encryption_key");
	return_types.emplace_back(LogicalType::BLOB);

	auto schema = DuckLakeTableFunctionUtil::GetStringOption(input, "schema");
	// generate the AT clause for the given list of parameters
	unique_ptr<BoundAtClause> at_clause;
	Value snapshot_version;
	if (DuckLakeTableFunctionUtil::TryGetNonNullOption(input, "snapshot_version", "snapshot id or tag name",
	                                                   snapshot_version)) {
		if (snapshot_version.type().id() == LogicalTypeId::TIMESTAMP_TZ) {
			throw BinderException("The snapshot_version option must be a snapshot id or a tag name, snapshot_time "
			                      "takes a timestamp");
		}
		at_clause = make_uniq<BoundAtClause>(DuckLakeTableFunctionUtil::VersionAtClauseFromValue(snapshot_version));
	}
	Value snapshot_time;
	if (DuckLakeTableFunctionUtil::TryGetNonNullOption(input, "snapshot_time", "timestamp", snapshot_time)) {
		if (at_clause) {
			throw InvalidInputException("Either snapshot_version OR snapshot_time must be specified - not both");
		}
		at_clause = make_uniq<BoundAtClause>(DuckLakeTableFunctionUtil::AtClauseFromValue(snapshot_time));
	}
	auto table_name = DuckLakeTableFunctionUtil::GetTableName(input.inputs[1]);
	EntryLookupInfo table_lookup(CatalogType::TABLE_ENTRY, QualifiedName(Identifier(table_name)), at_clause.get(),
	                             QueryErrorContext());
	auto &ducklake_table = DuckLakeBaseMetadataFunction::GetTableEntry(context, catalog, schema, table_lookup);
	auto snapshot = transaction.GetSnapshot(at_clause.get());

	// fetch the file list
	auto &metadata_manager = transaction.GetMetadataManager();
	// FIXME: support predicate pushdown
	// only the files are listed, not the columns of the inlined rows
	vector<DuckLakeProjectedColumn> no_columns;
	// on a branch a listing at a version reads the committed state alone, as a scan at a version does
	bool include_local_changes = !at_clause || !catalog.OnBranch();
	auto files =
	    metadata_manager.GetFilesForTable(ducklake_table, snapshot, nullptr, include_local_changes, no_columns);
	transaction.VerifyTableRead(ducklake_table.GetTableId(), snapshot);
	// generate the result
	auto result = make_uniq<MetadataBindData>();
	for (auto &file : files) {
		vector<Value> row_values;
		// data file
		auto &data_file = file.file;
		AddFileInfo(data_file, row_values);

		auto &delete_file = file.delete_file;
		AddFileInfo(delete_file, row_values);
		result->rows.push_back(std::move(row_values));
	}
	return std::move(result);
}

DuckLakeListFilesFunction::DuckLakeListFilesFunction()
    : DuckLakeBaseMetadataFunction("ducklake_list_files", DuckLakeListFilesBind) {
	GetSignature()
	    .AddPositionalOnly("table_name", LogicalType::VARCHAR)
	    .WithTypedKwargs("options", [&](TypedKwargs &options) {
		    options.Add("schema", LogicalType::VARCHAR)
		        .Add("snapshot_version", LogicalType::ANY)
		        .Add("snapshot_time", LogicalType::TIMESTAMP_TZ);
	    });
}

} // namespace duckdb
