#include "storage/ducklake_scan.hpp"
#include "duckdb/catalog/catalog.hpp"
#include "duckdb/common/atomic.hpp"
#include "duckdb/catalog/catalog_entry/table_catalog_entry.hpp"
#include "duckdb/main/database.hpp"
#include "storage/ducklake_catalog.hpp"
#include "storage/ducklake_multi_file_reader.hpp"
#include "storage/ducklake_multi_file_list.hpp"
#include "storage/ducklake_table_entry.hpp"
#include "storage/ducklake_stats.hpp"
#include "storage/ducklake_transaction.hpp"
#include "storage/ducklake_metadata_manager.hpp"

#include "duckdb/catalog/catalog_entry/table_function_catalog_entry.hpp"
#include "duckdb/common/multi_file/multi_file_data.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/serializer/serializer.hpp"
#include "duckdb/common/serializer/deserializer.hpp"
#include "duckdb/function/partition_stats.hpp"
#include "duckdb/function/table_function.hpp"
#include "duckdb/main/extension_helper.hpp"
#include "duckdb/main/query_profiler.hpp"
#include "duckdb/main/secret/secret_manager.hpp"
#include "duckdb/parser/expression/function_expression.hpp"
#include "duckdb/parser/qualified_name.hpp"
#include "duckdb/planner/tableref/bound_at_clause.hpp"

namespace duckdb {

static InsertionOrderPreservingMap<string> DuckLakeFunctionToString(TableFunctionToStringInput &input) {
	InsertionOrderPreservingMap<string> result;

	if (input.table_function.function_info) {
		auto &table_info = input.table_function.function_info->Cast<DuckLakeFunctionInfo>();
		result["Table"] = table_info.table.ParentSchema()
		                      .GetQualifiedName(table_info.table_name)
		                      .ToString(QualifiedNameToStringMode::HIDE_DEFAULT_SCHEMA);
	}

	return result;
}

//! The get_metrics of the parquet scan that ducklake_scan is built on
static atomic<table_function_get_metrics_t> parquet_get_metrics {nullptr};

static void DuckLakeGetMetrics(TableFunctionGetMetricsInput &input) {
	if (!input.global_state) {
		// LCOV_EXCL_START
		return;
		// LCOV_EXCL_STOP
	}
	auto &gstate = input.global_state->Cast<MultiFileGlobalState>();
	auto &file_list = gstate.file_list.Cast<DuckLakeMultiFileList>();
	auto &files = file_list.GetFiles();

	// the parquet get_metrics takes every open reader for one of its own, so a scan with inlined data skips it
	bool reads_inlined_data = false;
	for (auto &file : files) {
		if (file.data_type != DuckLakeDataType::DATA_FILE) {
			reads_inlined_data = true;
			break;
		}
	}

	// take the counters from the parquet scan, the file info below replaces its own
	auto get_parquet_metrics = parquet_get_metrics.load();
	if (!get_parquet_metrics || reads_inlined_data) {
		// report the rows scanned as the multi-file scan's own get_metrics would
		if (input.local_state) {
			input.operator_metrics.rows_scanned = input.local_state->Cast<MultiFileLocalState>().rows_scanned;
		}
	} else {
		OperatorMetrics parquet_metrics;
		TableFunctionGetMetricsInput parquet_input(input.context, input.bind_data, input.local_state,
		                                           input.global_state, parquet_metrics);
		get_parquet_metrics(parquet_input);
		input.operator_metrics.rows_scanned = parquet_metrics.rows_scanned;
		input.operator_metrics.row_groups_scanned += parquet_metrics.row_groups_scanned;
		input.operator_metrics.total_row_groups_to_scan = parquet_metrics.total_row_groups_to_scan;
	}

	// Count different types of files
	auto files_loaded = gstate.file_index.load();
	idx_t data_files_read = 0;
	idx_t data_files_skipped = 0;
	idx_t inlined_tables_read = 0;
	lock_guard<mutex> guard(gstate.lock); // guards gstate.readers
	for (idx_t i = 0; i < files_loaded && i < files.size() && i < gstate.readers.size(); i++) {
		bool is_skipped = gstate.readers[i]->file_state == MultiFileFileState::SKIPPED;
		switch (files[i].data_type) {
		case DuckLakeDataType::DATA_FILE:
			if (is_skipped) {
				data_files_skipped++;
			} else {
				data_files_read++;
			}
			break;
		case DuckLakeDataType::INLINED_DATA:
		case DuckLakeDataType::TRANSACTION_LOCAL_INLINED_DATA:
			if (!is_skipped) {
				inlined_tables_read++;
			}
			break;
		}
	}

	input.operator_metrics.AddExtraInfo("Total Files Read", std::to_string(data_files_read));
	if (data_files_skipped > 0) {
		input.operator_metrics.AddExtraInfo("Total Files Skipped", std::to_string(data_files_skipped));
	}
	if (inlined_tables_read > 0) {
		input.operator_metrics.AddExtraInfo("Inlined Tables Read", std::to_string(inlined_tables_read));
	}

	// Build filename list showing only actual data files (not inlined data tables)
	constexpr size_t FILE_NAME_LIST_LIMIT = 5;
	vector<string> file_path_names;
	for (idx_t i = 0; i < files.size() && file_path_names.size() <= FILE_NAME_LIST_LIMIT; i++) {
		if (files[i].data_type == DuckLakeDataType::DATA_FILE) {
			file_path_names.push_back(files[i].file.path);
		}
	}
	if (!file_path_names.empty()) {
		if (file_path_names.size() > FILE_NAME_LIST_LIMIT) {
			file_path_names.resize(FILE_NAME_LIST_LIMIT);
			file_path_names.push_back("...");
		}
		input.operator_metrics.AddExtraInfo("Filename(s)", StringUtil::Join(file_path_names, ", "));
	}
}

unique_ptr<BaseStatistics> DuckLakeStatistics(ClientContext &context, const FunctionData *bind_data,
                                              column_t column_index) {
	if (IsVirtualColumn(column_index)) {
		// LCOV_EXCL_START
		return nullptr;
		// LCOV_EXCL_STOP
	}
	auto &multi_file_data = bind_data->Cast<MultiFileBindData>();
	auto &file_list = multi_file_data.file_list->Cast<DuckLakeMultiFileList>();
	if (!file_list.CanUseGlobalStats()) {
		return nullptr;
	}
	auto &table = file_list.GetTable();
	return table.GetStatistics(context, column_index);
}

unique_ptr<BaseStatistics> DuckLakeStatisticsExtended(ClientContext &context, TableFunctionGetStatisticsInput &input) {
	if (input.column_index.IsVirtualColumn()) {
		return nullptr;
	}
	return DuckLakeStatistics(context, input.bind_data.get(), input.column_index.GetPrimaryIndex());
}

optional_ptr<TableCatalogEntry> DuckLakeGetTableEntry(optional_ptr<const FunctionData> bind_data) {
	auto &multi_file_data = bind_data->Cast<MultiFileBindData>();
	auto &file_list = multi_file_data.file_list->Cast<DuckLakeMultiFileList>();
	return &file_list.GetTable();
}

virtual_column_map_t DuckLakeVirtualColumns(ClientContext &context, optional_ptr<FunctionData> bind_data_p) {
	auto &bind_data = bind_data_p->Cast<MultiFileBindData>();
	auto &file_list = bind_data.file_list->Cast<DuckLakeMultiFileList>();
	auto result = file_list.GetTable().GetVirtualColumns();
	bind_data.virtual_columns = result;
	return result;
}

vector<column_t> DuckLakeGetRowIdColumn(ClientContext &context, optional_ptr<const FunctionData> bind_data) {
	vector<column_t> result;
	result.emplace_back(MultiFileReader::COLUMN_IDENTIFIER_FILENAME);
	result.emplace_back(MultiFileReader::COLUMN_IDENTIFIER_FILE_ROW_NUMBER);
	return result;
}

// Exposes DuckLake catalog column statistics to the optimizer's MIN/MAX aggregate pushdown.
// DuckDB's StatisticsPropagator::TryExecuteAggregates folds MIN(col)/MAX(col) over a single scan into a
// constant when the partition exposes (exact) column statistics through this interface.
struct DuckLakePartitionRowGroup : public PartitionRowGroup {
	DuckLakePartitionRowGroup(ClientContext &context, DuckLakeTableEntry &table, bool min_max_exact)
	    : context(context), table(table), min_max_exact(min_max_exact) {
	}

	ClientContext &context;
	DuckLakeTableEntry &table;
	bool min_max_exact;

	unique_ptr<BaseStatistics> GetColumnStatistics(const StorageIndex &storage_index) override {
		if (storage_index.HasChildren()) {
			// MIN/MAX over a nested sub-field - we only track stats for top-level columns, fall back to a scan
			return nullptr;
		}
		return table.GetStatistics(context, storage_index.GetPrimaryIndex());
	}

	bool MinMaxIsExact(const StorageIndex &storage_index) override {
		return min_max_exact;
	}

	// DuckLakeGetPartitionStats bails out when the transaction has local changes, so
	// any constructed row group only ever describes durably committed data.
	bool HasPendingWrites() override {
		return false;
	}
};

static bool FiltersRejectBound(const FilterPushdownInfo &filter_info, const DuckLakeTableStats &table_stats) {
	for (auto &filter_entry : filter_info.column_filters) {
		auto &column_filter = filter_entry.second;
		auto stats_entry = table_stats.column_stats.find(FieldIndex(column_filter.column_field_index));
		if (stats_entry == table_stats.column_stats.end()) {
			continue;
		}
		auto &column_stats = stats_entry->second;
		if (!column_stats.has_min || !column_stats.has_max) {
			continue;
		}
		for (auto bound : {&column_stats.min, &column_stats.max}) {
			auto value = TryCastStatsBound(*bound, column_filter.column_type);
			if (value && column_filter.table_filter->CheckStatistics(BaseStatistics::FromConstant(*value)) ==
			                 FilterPropagateResult::FILTER_ALWAYS_FALSE) {
				return true;
			}
		}
	}
	return false;
}

vector<PartitionStatistics> DuckLakeGetPartitionStats(ClientContext &context, GetPartitionStatsInput &input) {
	vector<PartitionStatistics> result;

	if (!input.table_function.function_info) {
		// LCOV_EXCL_START
		return result;
		// LCOV_EXCL_STOP
	}
	auto &func_info = input.table_function.function_info->Cast<DuckLakeFunctionInfo>();

	if (!func_info.CanUseGlobalStats()) {
		return result;
	}

	auto &bind_data = input.bind_data->Cast<MultiFileBindData>();
	auto &file_list = bind_data.file_list->Cast<DuckLakeMultiFileList>();
	auto &table = file_list.GetTable();
	auto transaction = func_info.GetTransaction();

	auto table_id = table.GetTableId();

	// Check if this is a transaction-local table (no committed stats)
	if (table.IsTransactionLocal()) {
		return result;
	}

	// If there are any transaction-local changes fall back to scanning
	// Accounting for transaction local changes gets difficult, especially when entire
	// files are dropped.
	if (transaction->HasAnyLocalChanges(table_id)) {
		return result;
	}

	auto table_stats = table.GetTableStats(*transaction);
	auto filter_info = file_list.GetFilterInfo();
	if (filter_info && table_stats && FiltersRejectBound(*filter_info, *table_stats)) {
		// the optimizer only uses the row count when every row passes the filters
		return result;
	}

	auto row_count = transaction->GetCatalog().GetTableNetRowCount(*transaction, table);
	if (!row_count.IsValid()) {
		return result;
	}
	idx_t net_count = row_count.GetIndex();

	// MIN/MAX can be answered from the catalog column stats, but only when those stats are exact.
	// Global column stats only ever widen on insert (via MergeStats) and are never tightened by deletes
	// or compaction - so they are exact for the live data iff no row has ever been deleted, i.e. the gross
	// record_count (total ever inserted) equals the net (delete-adjusted) row count. count(*) is unaffected
	// either way: it does not consult MinMaxIsExact and subtracts delete counts independently.
	bool min_max_exact = table_stats && !table_stats->record_count_unknown && table_stats->record_count == net_count;

	// Return single partition with total count
	PartitionStatistics stats;
	stats.count = net_count;
	stats.count_type = CountType::COUNT_EXACT;
	stats.partition_row_group = make_shared_ptr<DuckLakePartitionRowGroup>(context, table, min_max_exact);
	result.push_back(std::move(stats));
	return result;
}

//! The bind of a ducklake_scan constructed while the parquet extension was not loaded
static unique_ptr<FunctionData> BindDuckLakeScanWithoutParquet(ClientContext &, TableFunctionBindInput &input,
                                                               vector<LogicalType> &, vector<Identifier> &) {
	if (!input.table_function.function_info) {
		throw InvalidInputException("Cannot call function %s directly - it only scans DuckLake tables",
		                            input.table_function.GetName());
	}
	throw MissingExtensionException(
	    "Could not load the scan function for parquet. Try explicitly loading the parquet extension");
}

TableFunction DuckLakeFunctions::GetDuckLakeScanFunction(DatabaseInstance &instance) {
	// The ducklake_scan function is constructed by grabbing the parquet scan from the Catalog, then injecting the
	// DuckLakeMultiFileReader into it to create a DuckLake-based multi file read
	// without parquet (LOAD ducklake may run before it is loaded) the bind reports the missing extension
	ExtensionHelper::TryAutoLoadExtension(instance, "parquet");
	ExtensionLoader loader(instance, "ducklake");

	TableFunction function("ducklake_scan", {LogicalType::VARCHAR}, nullptr, BindDuckLakeScanWithoutParquet);
	auto parquet_entry = loader.TryGetTableFunction("parquet_scan");
	if (parquet_entry) {
		auto &parquet_scan = parquet_entry->Cast<TableFunctionCatalogEntry>();
		function = *parquet_scan.functions.GetFunctionByOffset(0);
		function.get_multi_file_reader = DuckLakeMultiFileReader::CreateInstance;
		parquet_get_metrics.store(function.get_metrics);
	}

	function.statistics = DuckLakeStatistics;
	function.statistics_extended = DuckLakeStatisticsExtended;
	function.get_table_entry = DuckLakeGetTableEntry;
	function.get_virtual_columns = DuckLakeVirtualColumns;
	function.get_row_id_columns = DuckLakeGetRowIdColumn;
	function.get_partition_stats = DuckLakeGetPartitionStats;

	function.serialize = DuckLakeScanSerialize;
	function.deserialize = DuckLakeScanDeserialize;

	function.to_string = DuckLakeFunctionToString;
	function.get_metrics = DuckLakeGetMetrics;

	function.SetName("ducklake_scan");
	return function;
}

void DuckLakeFunctions::RestrictLateMaterialization(BaseTableFunction &function, DuckLakeTransaction &transaction) {
	// late materialization joins two listings of the table, a flush between them moves rows the branch reads
	if (transaction.GetCatalog().OnBranch() && transaction.GetMetadataManager().CommitsEachStatement()) {
		function.late_materialization = false;
	}
}

DuckLakeFunctionInfo::DuckLakeFunctionInfo(DuckLakeTableEntry &table, DuckLakeTransaction &transaction_p,
                                           DuckLakeSnapshot snapshot)
    : table(table), transaction(transaction_p.shared_from_this()), snapshot(snapshot) {
}

shared_ptr<DuckLakeFunctionInfo>
DuckLakeFunctionInfo::Create(DuckLakeTableEntry &table, DuckLakeTransaction &transaction, DuckLakeSnapshot snapshot) {
	auto result = make_shared_ptr<DuckLakeFunctionInfo>(table, transaction, snapshot);
	result->table_name = table.name;
	result->column_names = table.GetColumns().GetColumnNames();
	result->column_types = table.GetColumns().GetColumnTypes();
	result->table_id = table.GetTableId();
	return result;
}

shared_ptr<DuckLakeTransaction> DuckLakeFunctionInfo::GetTransaction() {
	auto result = transaction.lock();
	if (!result) {
		// LCOV_EXCL_START
		throw NotImplementedException(
		    "Scanning a DuckLake table after the transaction has ended - this use case is not yet supported");
		// LCOV_EXCL_STOP
	}
	return result;
}

bool DuckLakeFunctionInfo::CanUseGlobalStats() {
	if (scan_type != DuckLakeScanType::SCAN_TABLE) {
		return false;
	}
	auto active_transaction = GetTransaction();
	return snapshot.snapshot_id == active_transaction->GetSnapshot().snapshot_id &&
	       !active_transaction->GetCatalog().CatalogSnapshot() && !active_transaction->GetCatalog().OnBranch();
}

void DuckLakeScanSerialize(Serializer &serializer, const optional_ptr<const FunctionData> bind_data,
                           const BoundTableFunction &function) {
	auto &func_info = function.function_info->Cast<DuckLakeFunctionInfo>();
	auto &catalog = func_info.table.ParentCatalog();
	serializer.WriteProperty(100, "catalog_name", catalog.GetName());
	serializer.WriteProperty(101, "schema_name", func_info.table.ParentSchema().name);
	serializer.WriteProperty(102, "table_name", func_info.table_name);
	serializer.WriteProperty(103, "snapshot", func_info.snapshot);
	serializer.WriteProperty(104, "scan_type", static_cast<uint8_t>(func_info.scan_type));
	bool has_start_snapshot = func_info.start_snapshot != nullptr;
	serializer.WriteProperty(105, "has_start_snapshot", has_start_snapshot);
	if (has_start_snapshot) {
		serializer.WriteProperty(106, "start_snapshot", *func_info.start_snapshot);
	}
	serializer.WriteProperty(107, "qualified_name",
	                         func_info.table.ParentSchema().GetQualifiedName(func_info.table_name));
	serializer.WritePropertyWithDefault<bool>(108, "include_local_changes", func_info.include_local_changes, true);
}

unique_ptr<FunctionData> DuckLakeScanDeserialize(Deserializer &deserializer, BoundTableFunction &function) {
	auto &context = deserializer.Get<ClientContext &>();
	auto catalog_name = deserializer.ReadProperty<Identifier>(100, "catalog_name");
	auto schema_name = deserializer.ReadProperty<Identifier>(101, "schema_name");
	auto table_name = deserializer.ReadProperty<Identifier>(102, "table_name");
	auto snapshot = deserializer.ReadProperty<DuckLakeSnapshot>(103, "snapshot");
	auto scan_type = static_cast<DuckLakeScanType>(deserializer.ReadPropertyWithExplicitDefault<uint8_t>(
	    104, "scan_type", static_cast<uint8_t>(DuckLakeScanType::SCAN_TABLE)));
	bool has_start_snapshot = deserializer.ReadPropertyWithExplicitDefault<bool>(105, "has_start_snapshot", false);
	unique_ptr<DuckLakeSnapshot> start_snapshot;
	if (has_start_snapshot) {
		start_snapshot = make_uniq<DuckLakeSnapshot>();
		deserializer.ReadProperty(106, "start_snapshot", *start_snapshot);
	}
	auto qualified_name =
	    deserializer.ReadPropertyWithExplicitDefault<QualifiedName>(107, "qualified_name", QualifiedName());
	if (qualified_name.Path().empty()) {
		// LCOV_EXCL_START
		qualified_name = QualifiedName(catalog_name, schema_name, table_name);
		// LCOV_EXCL_STOP
	}
	auto include_local_changes = deserializer.ReadPropertyWithExplicitDefault<bool>(108, "include_local_changes", true);

	// If ducklake_scan was registered before parquet was loaded, it has no scan and we set it now
	if (!function.function) {
		function = BoundTableFunction(DuckLakeFunctions::GetDuckLakeScanFunction(*context.db));
	}

	// Look up the DuckLake catalog and table
	auto &catalog = Catalog::GetCatalog(context, catalog_name);
	auto &transaction = DuckLakeTransaction::Get(context, catalog);
	DuckLakeFunctions::RestrictLateMaterialization(function, transaction);

	// a time travel scan finds its table at the serialized snapshot
	unique_ptr<BoundAtClause> at_clause;
	if (!include_local_changes) {
		at_clause = make_uniq<BoundAtClause>("version", Value::UBIGINT(snapshot.snapshot_id));
	}
	EntryLookupInfo table_lookup(CatalogType::TABLE_ENTRY, qualified_name, at_clause.get(), QueryErrorContext());
	auto &table_entry = Catalog::GetEntry(context, table_lookup).Cast<DuckLakeTableEntry>();

	function.function_info = DuckLakeFunctionInfo::Create(table_entry, transaction, snapshot);
	auto &func_info = function.function_info->Cast<DuckLakeFunctionInfo>();
	func_info.scan_type = scan_type;
	func_info.start_snapshot = std::move(start_snapshot);
	func_info.include_local_changes = include_local_changes;

	return DuckLakeFunctions::BindDuckLakeScan(context, function);
}

} // namespace duckdb
