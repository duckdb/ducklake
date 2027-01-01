#include "storage/ducklake_multi_file_list.hpp"
#include "storage/ducklake_multi_file_reader.hpp"
#include "storage/ducklake_table_entry.hpp"
#include "storage/ducklake_catalog.hpp"
#include "storage/ducklake_delete_filter.hpp"

#include "duckdb/common/local_file_system.hpp"
#include "duckdb/common/types/data_chunk.hpp"
#include "duckdb/execution/expression_executor.hpp"
#include "duckdb/function/table_function.hpp"
#include "duckdb/main/client_data.hpp"
#include "duckdb/main/extension_helper.hpp"
#include "duckdb/main/query_profiler.hpp"
#include "duckdb/main/secret/secret_manager.hpp"
#include "duckdb/optimizer/filter_combiner.hpp"
#include "duckdb/parallel/callback_async_task.hpp"
#include "duckdb/parser/expression/constant_expression.hpp"
#include "duckdb/parser/expression/function_expression.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckdb/planner/expression/bound_reference_expression.hpp"
#include "duckdb/parser/parsed_expression.hpp"
#include "duckdb/planner/binder.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "storage/ducklake_delete.hpp"
#include "duckdb/function/function_binder.hpp"
#include "storage/ducklake_inlined_data_reader.hpp"
#include "storage/ducklake_stats.hpp"
#include "duckdb/planner/filter/constant_filter.hpp"
#include "duckdb/planner/filter/dynamic_filter.hpp"
#include "duckdb/planner/filter/expression_filter.hpp"
#include "duckdb/planner/filter/table_filter_functions.hpp"
#include "duckdb/planner/filter/optional_filter.hpp"
#include "duckdb/storage/statistics/base_statistics.hpp"

namespace duckdb {

static bool ColumnsHaveFieldIds(const vector<MultiFileColumnDefinition> &columns) {
	for (auto &col : columns) {
		if (col.identifier.IsNull()) {
			return false;
		}
	}
	return !columns.empty();
}

static optional_idx FindColumnByFieldId(const vector<MultiFileColumnDefinition> &columns, int32_t field_id) {
	for (idx_t col_idx = 0; col_idx < columns.size(); col_idx++) {
		auto &identifier = columns[col_idx].identifier;
		if (identifier.type().id() == LogicalTypeId::INTEGER && !identifier.IsNull() &&
		    IntegerValue::Get(identifier) == field_id) {
			return col_idx;
		}
	}
	return optional_idx();
}

//! Add a snapshot filter to the reader's filter set
static void AddSnapshotFilter(BaseFileReader &reader, const ColumnIndex &col_idx, const LogicalType &col_type,
                              idx_t snapshot_value, ExpressionType comparison_type,
                              MultiFileGlobalIndex filter_identity) {
	auto constant = Value::UBIGINT(snapshot_value).DefaultCastAs(col_type);
	auto filter = ExpressionFilter::CreateComparisonFilter(comparison_type, std::move(constant));
	ProjectionIndex filter_idx(col_idx.GetPrimaryIndex());
	if (!reader.filters->HasFilter(filter_idx)) {
		// the adaptive filter cache expects one global index per filter, in column order
		idx_t filter_pos = 0;
		for (auto &entry : reader.filters->ColumnFilters()) {
			if (entry.GetIndex() < filter_idx) {
				filter_pos++;
			}
		}
		reader.filter_global_indices.insert(reader.filter_global_indices.begin() + filter_pos, filter_identity);
	}
	reader.filters->PushFilter(filter_idx, std::move(filter));
}

// recursively normalize LIST child names from legacy formats blame legacy Avro/Parquet formats
static void NormalizeListChildNames(vector<MultiFileColumnDefinition> &columns, bool parent_is_list = false) {
	for (auto &col : columns) {
		// basically array, element becomes list
		if (parent_is_list && (col.name.GetIdentifierName() == "array" || col.name.GetIdentifierName() == "element")) {
			col.name = "list";
		}
		if (!col.children.empty()) {
			bool is_list = col.type.id() == LogicalTypeId::LIST;
			NormalizeListChildNames(col.children, is_list);
		}
	}
}

//! Reads the boundary of a Top-N dynamic filter, which is not set before the first rows arrive
static bool TryGetTopNBoundary(DynamicFilterData &filter_data, ExpressionType &comparison_type, Value &constant) {
	annotated_shared_lock<annotated_shared_mutex> l(filter_data.lock);
	if (!filter_data.initialized) {
		return false;
	}
	comparison_type = filter_data.comparison_type;
	constant = filter_data.constant;
	return true;
}

static bool CanSkipFileByTopNDynamicFilter(const DuckLakeFileColumnStats &column_stats,
                                           const ColumnFilterInfo &column_filter) {
	auto filter_data = ExpressionFilter::GetOptionalDynamicFilterData(*column_filter.table_filter);
	ExpressionType comparison_type = ExpressionType::INVALID;
	Value constant;
	if (!filter_data || !TryGetTopNBoundary(*filter_data, comparison_type, constant)) {
		return false;
	}
	if (!DuckLakeColumnStats::BoundsAreTrusted(column_filter.column_type)) {
		return false;
	}
	auto casted_constant = constant.DefaultTryCastAs(column_filter.column_type);
	if (!casted_constant) {
		return false;
	}

	switch (comparison_type) {
	case ExpressionType::COMPARE_GREATERTHAN:
	case ExpressionType::COMPARE_GREATERTHANOREQUALTO: {
		if (!column_stats.has_max) {
			return false;
		}
		// the max leaves out NaN, which orders above every other value
		if (column_filter.column_type.IsFloating() && !(column_stats.has_contains_nan && !column_stats.contains_nan)) {
			return false;
		}
		auto file_max = TryCastStatsBound(column_stats.max, column_filter.column_type);
		if (!file_max) {
			return false;
		}
		return !DynamicFilterData::CompareValue(comparison_type, *casted_constant, *file_max);
	}
	case ExpressionType::COMPARE_LESSTHAN:
	case ExpressionType::COMPARE_LESSTHANOREQUALTO: {
		if (!column_stats.has_min) {
			return false;
		}
		auto file_min = TryCastStatsBound(column_stats.min, column_filter.column_type);
		if (!file_min) {
			return false;
		}
		return !DynamicFilterData::CompareValue(comparison_type, *casted_constant, *file_min);
	}
	default:
		// LCOV_EXCL_START
		return false;
		// LCOV_EXCL_STOP
	}
}

static bool CanSkipFileByStatistics(const DuckLakeFileColumnStats &file_stats, const ColumnFilterInfo &column_filter,
                                    ClientContext &context) {
	if (!DuckLakeColumnStats::StatsFromBounds(column_filter.column_type)) {
		return false;
	}
	DuckLakeColumnStats column_stats(column_filter.column_type);
	column_stats.min = file_stats.min;
	column_stats.max = file_stats.max;
	column_stats.has_min = file_stats.has_min;
	column_stats.has_max = file_stats.has_max;
	column_stats.contains_nan = file_stats.contains_nan;
	column_stats.has_contains_nan = file_stats.has_contains_nan;

	auto stats = column_stats.ToStats();
	if (!stats) {
		return false;
	}
	const auto prune_result = column_filter.table_filter->CheckStatistics(context, *stats);
	return prune_result == FilterPropagateResult::FILTER_ALWAYS_FALSE ||
	       prune_result == FilterPropagateResult::FILTER_FALSE_OR_NULL;
}

static bool CanSkipFileByRuntimeFilter(const DuckLakeFileListEntry &file_entry, const FilterPushdownInfo &filter_info,
                                       ClientContext &context) {
	if (file_entry.data_type != DuckLakeDataType::DATA_FILE) {
		return false;
	}
	for (auto &entry : filter_info.column_filters) {
		const auto &column_filter = entry.second;
		auto stats_entry = file_entry.column_min_max.find(column_filter.column_field_index);
		if (stats_entry == file_entry.column_min_max.end()) {
			continue;
		}
		const auto &column_stats = stats_entry->second;
		if (CanSkipFileByTopNDynamicFilter(column_stats, column_filter) ||
		    CanSkipFileByStatistics(column_stats, column_filter, context)) {
			return true;
		}
	}
	return false;
}

static MultiFileColumnDefinition RowIdColumn() {
	MultiFileColumnDefinition column(DuckLakeInsert::ROW_ID_COLUMN, LogicalType::BIGINT);
	column.identifier = Value::INTEGER(MultiFileReader::ROW_ID_FIELD_ID);
	return column;
}

static MultiFileColumnDefinition SnapshotIdColumn() {
	MultiFileColumnDefinition column(DuckLakeInsert::SNAPSHOT_ID_COLUMN, LogicalType::BIGINT);
	column.identifier = Value::INTEGER(MultiFileReader::LAST_UPDATED_SEQUENCE_NUMBER_ID);
	return column;
}

DuckLakeMultiFileReader::DuckLakeMultiFileReader(DuckLakeFunctionInfo &read_info) : read_info(read_info) {
	row_id_column = make_uniq<MultiFileColumnDefinition>(RowIdColumn());
	snapshot_id_column = make_uniq<MultiFileColumnDefinition>(SnapshotIdColumn());
}

DuckLakeMultiFileReader::~DuckLakeMultiFileReader() {
}

unique_ptr<MultiFileReader> DuckLakeMultiFileReader::Copy() const {
	auto result = make_uniq<DuckLakeMultiFileReader>(read_info);
	result->transaction_local_data = transaction_local_data;
	return std::move(result);
}

unique_ptr<MultiFileReader> DuckLakeMultiFileReader::CreateInstance(const BoundTableFunction &table_function) {
	if (!table_function.function_info) {
		throw InvalidInputException("Cannot call function %s directly - it only scans DuckLake tables",
		                            table_function.GetName());
	}
	auto &function_info = table_function.function_info->Cast<DuckLakeFunctionInfo>();
	auto result = make_uniq<DuckLakeMultiFileReader>(function_info);
	return std::move(result);
}

shared_ptr<MultiFileList> DuckLakeMultiFileReader::CreateFileList(ClientContext &context, const vector<string> &paths,
                                                                  const FileGlobInput &options) {
	vector<DuckLakeDataFile> transaction_local_files;
	if (read_info.include_local_changes) {
		auto &transaction = DuckLakeTransaction::Get(context, read_info.table.ParentCatalog());
		transaction_local_files = transaction.GetTransactionLocalFiles(read_info.table_id);
		transaction_local_data = transaction.GetTransactionLocalInlinedData(context, read_info.table_id);
	}
	auto result =
	    make_shared_ptr<DuckLakeMultiFileList>(read_info, std::move(transaction_local_files), transaction_local_data);
	return std::move(result);
}

static MultiFileColumnDefinition CreateColumnFromFieldId(const DuckLakeFieldId &field_id, bool emit_key_value) {
	MultiFileColumnDefinition column(field_id.Name(), field_id.Type());
	column.default_expression = field_id.GetInitialDefault();
	column.identifier = Value::INTEGER(NumericCast<int32_t>(field_id.GetFieldIndex().index));
	for (auto &child : field_id.Children()) {
		column.children.push_back(CreateColumnFromFieldId(*child, emit_key_value));
	}
	if (field_id.Type().id() == LogicalTypeId::MAP && emit_key_value) {
		// for maps, insert a dummy "key_value" entry
		MultiFileColumnDefinition key_val("key_value", LogicalTypeId::INVALID);
		key_val.children = std::move(column.children);
		column.children.push_back(std::move(key_val));
	}
	return column;
}

// FIXME: emit_key_value is a work-around for an inconsistency in the MultiFileColumnMapper
vector<MultiFileColumnDefinition> DuckLakeMultiFileReader::ColumnsFromFieldData(const DuckLakeFieldData &field_data,
                                                                                bool emit_key_value) {
	vector<MultiFileColumnDefinition> result;
	for (auto &item : field_data.GetFieldIds()) {
		result.push_back(CreateColumnFromFieldId(*item, emit_key_value));
	}
	return result;
}

bool DuckLakeMultiFileReader::Bind(MultiFileOptions &options, MultiFileList &files, vector<LogicalType> &return_types,
                                   vector<Identifier> &names, MultiFileReaderBindData &bind_data) {
	auto &field_data = read_info.table.GetFieldData();
	auto &columns = bind_data.schema;
	columns = ColumnsFromFieldData(field_data);
	//	bind_data.file_row_number_idx = names.size();
	bind_data.mapping = MultiFileColumnMappingMode::BY_FIELD_ID;
	names = StringsToIdentifiers(read_info.column_names);
	return_types = read_info.column_types;
	return true;
}

//! Override the Options bind
void DuckLakeMultiFileReader::BindOptions(MultiFileOptions &options, MultiFileList &files,
                                          vector<LogicalType> &return_types, vector<Identifier> &names,
                                          MultiFileReaderBindData &bind_data) {
}

//! The field of a column that a scan reads, with the fields of a struct that it reads
static bool TryGetProjectedColumn(const MultiFileColumnDefinition &column, const ColumnIndex &column_id,
                                  DuckLakeProjectedColumn &result) {
	auto &identifier = column.identifier;
	if (identifier.IsNull() || identifier.type().id() != LogicalTypeId::INTEGER || IntegerValue::Get(identifier) < 0) {
		return false;
	}
	result.field_index = FieldIndex(NumericCast<idx_t>(IntegerValue::Get(identifier)));
	if (column.type.id() != LogicalTypeId::STRUCT) {
		return true;
	}
	for (auto &child_id : column_id.GetChildIndexes()) {
		auto child_index = child_id.GetPrimaryIndex();
		DuckLakeProjectedColumn child(FieldIndex(0));
		if (child_index >= column.children.size() ||
		    !TryGetProjectedColumn(column.children[child_index], child_id, child)) {
			// a field that cannot be identified: read the whole struct
			result.children.clear();
			return true;
		}
		result.children.push_back(std::move(child));
	}
	return true;
}

unique_ptr<MultiFileReaderGlobalState>
DuckLakeMultiFileReader::InitializeGlobalState(ClientContext &context, const MultiFileOptions &file_options,
                                               const MultiFileReaderBindData &bind_data, const MultiFileList &file_list,
                                               const vector<MultiFileColumnDefinition> &global_columns,
                                               const vector<ColumnIndex> &global_column_ids) {
	// Materialize the file list here, while we are still single-threaded. It is otherwise first touched from
	// the scan tasks, where every worker piles into DuckLakeMultiFileList::GetFiles() and blocks on its lock
	// while one of them runs the metadata query - which costs far more in scheduler churn than the scan itself.
	file_list.Cast<DuckLakeMultiFileList>().SetScanColumns(global_columns, global_column_ids);
	// The columns that the scan reads come along, so that the metadata manager can leave out the others.
	vector<DuckLakeProjectedColumn> projection;
	for (auto &column_id : global_column_ids) {
		auto index = column_id.GetPrimaryIndex();
		if (index >= global_columns.size()) {
			continue;
		}
		DuckLakeProjectedColumn projected(FieldIndex(0));
		if (TryGetProjectedColumn(global_columns[index], column_id, projected)) {
			projection.push_back(std::move(projected));
		}
	}
	file_list.Cast<DuckLakeMultiFileList>().SetProjection(std::move(projection));
	auto &files = file_list.Cast<DuckLakeMultiFileList>().GetFiles();
	// The name maps of the files too: the open tasks run on the async pool, which the metadata query of a remote
	// catalog needs for its block reads, so a lookup that misses the cache in an open task holds up the pool it waits
	// for once the files outnumber its threads.
	set<idx_t> mapping_ids;
	for (auto &file : files) {
		if (file.mapping_id.IsValid()) {
			mapping_ids.insert(file.mapping_id.index);
		}
	}
	if (!mapping_ids.empty()) {
		auto transaction = read_info.GetTransaction();
		for (auto mapping_id : mapping_ids) {
			transaction->GetMappingById(MappingIndex(mapping_id));
		}
	}

	optional_idx deletion_scan_snapshot_col;
	optional_idx deletion_scan_file_row_number_col;
	if (file_list.Cast<DuckLakeMultiFileList>().IsDeleteScan()) {
		for (idx_t out_idx = 0; out_idx < global_column_ids.size(); out_idx++) {
			if (global_column_ids[out_idx].GetPrimaryIndex() == COLUMN_IDENTIFIER_SNAPSHOT_ID) {
				deletion_scan_snapshot_col = out_idx;
				deletion_scan_file_row_number_col = global_column_ids.size();
			}
		}
	}
	auto result = make_uniq<DuckLakeMultiFileReaderGlobalState>(file_list, deletion_scan_snapshot_col,
	                                                            deletion_scan_file_row_number_col);
	// the columns of the inlined tables too, in tasks on the regular pool since their queries can need the async pool
	auto &inlined_tables = file_list.Cast<DuckLakeMultiFileList>().GetInlinedDataTables();
	result->inlined_table_columns.resize(inlined_tables.size());
	vector<unique_ptr<AsyncTask>> lookups;
	for (idx_t i = 0; i < inlined_tables.size(); i++) {
		lookups.push_back(make_uniq<CallbackAsyncTask>([&, i]() {
			context.InterruptCheck();
			result->inlined_table_columns[i] = GetInlinedTableColumns(read_info, inlined_tables[i]);
		}));
	}
	if (!lookups.empty()) {
		AsyncResult(std::move(lookups), TaskSchedulerType::REGULAR).ExecuteTasksSynchronously(context);
	}
	return std::move(result);
}

ReaderInitializeType DuckLakeMultiFileReader::InitializeReader(MultiFileReaderData &reader_data,
                                                               const MultiFileBindData &bind_data,
                                                               const vector<MultiFileColumnDefinition> &global_columns,
                                                               const vector<ColumnIndex> &global_column_ids,
                                                               optional_ptr<TableFilterSet> table_filters,
                                                               ClientContext &context, MultiFileGlobalState &gstate) {
	auto &file_list = gstate.file_list.Cast<DuckLakeMultiFileList>();
	auto &global_state = gstate.multi_file_reader_state->Cast<DuckLakeMultiFileReaderGlobalState>();
	auto &reader = *reader_data.reader;
	auto file_idx = reader.file_list_idx.GetIndex();

	auto &file_entry = file_list.GetFileEntry(file_idx);
	if (file_entry.data_type == DuckLakeDataType::INLINED_DATA) {
		// the reader of a committed inlined table is created without its columns
		reader.columns = global_state.inlined_table_columns[file_idx - file_list.GetInlinedDataFileStart()];
	}
	if (file_entry.inlined_rows) {
		reader.Cast<DuckLakeInlinedDataReader>().SetCommittedRows(file_entry.inlined_rows);
	}
	if (file_list.GetFilterInfo()) {
		auto &filter_info = *file_list.GetFilterInfo();
		if (CanSkipFileByRuntimeFilter(file_entry, filter_info, context)) {
			return ReaderInitializeType::SKIP_READING_FILE;
		}
	}
	if (!file_list.IsDeleteScan()) {
		// regular scan - read the deletes from the delete file (if any) and apply the max row count
		if (file_entry.data_type != DuckLakeDataType::DATA_FILE) {
			auto transaction = read_info.GetTransaction();
			auto inlined_deletes =
			    read_info.include_local_changes
			        ? transaction->GetInlinedDeletes(read_info.table.GetTableId(), Identifier(file_entry.file.path))
			        : nullptr;
			// the flush source query already excludes these rows
			if (inlined_deletes && read_info.scan_type != DuckLakeScanType::SCAN_FOR_FLUSH) {
				auto delete_filter = make_uniq<DuckLakeDeleteFilter>();
				delete_filter->Initialize(*inlined_deletes);
				reader.deletion_filter = std::move(delete_filter);
			}
		} else if (!file_entry.delete_file.path.empty() || !file_entry.inlined_file_deletions.empty()) {
			auto delete_filter = make_uniq<DuckLakeDeleteFilter>();
			if (!file_entry.delete_file.path.empty()) {
				delete_filter->Initialize(context, file_entry.delete_file);
			}
			auto txn = read_info.GetTransaction();
			bool has_local_delete = read_info.include_local_changes && txn &&
			                        txn->HasLocalDeleteForFile(read_info.table_id, reader.GetFileName());
			shared_ptr<DuckLakeDeleteData> delete_data_copy;
			if (delete_map && !file_entry.delete_file.path.empty()) {
				delete_data_copy = make_shared_ptr<DuckLakeDeleteData>(*delete_filter->delete_data);
				auto &copy_bound = file_entry.delete_snapshot_filter_max;
				if (copy_bound.IsValid() && !has_local_delete && delete_data_copy->HasEmbeddedSnapshots()) {
					// the deletes an ancestor dated past its cap never applied on the branch
					delete_data_copy->TrimToSnapshot(copy_bound.GetIndex());
				}
			}
			if (delete_map && txn->GetCatalog().OnBranch()) {
				// a delete of a branch takes all it reads about the deletes of the file from one scan
				DuckLakeScannedDeletes scanned_deletes;
				scanned_deletes.inherited_inlined_deletions = file_entry.inherited_inlined_deletions;
				if (!has_local_delete && file_entry.delete_file_id.IsValid()) {
					scanned_deletes.delete_file = CommittedDeleteFile(file_entry);
				}
				delete_map->AddScannedDeletes(reader.GetFileName(), std::move(scanned_deletes),
				                              std::move(delete_data_copy));
			} else if (delete_data_copy) {
				delete_map->AddDeleteData(reader.GetFileName(), std::move(delete_data_copy));
			}
			// Apply inlined file deletions (stored in metadata database instead of delete file)
			if (!file_entry.inlined_file_deletions.empty()) {
				DuckLakeInlinedDataDeletes inlined_deletes;
				inlined_deletes.rows = file_entry.inlined_file_deletions;
				delete_filter->Initialize(inlined_deletes);
			}
			if (read_info.scan_type == DuckLakeScanType::SCAN_INSERTIONS) {
				// only the deletes of the snapshot that inserted the rows
				delete_filter->SetSnapshotFilter(file_entry.snapshot_id.GetIndex());
			} else if (!has_local_delete) {
				// We only set snapshot filter if this file is not a current running transaction
				// OW, we are guaranteed to be on the latest valid snapshot
				auto filter_snapshot = read_info.snapshot.snapshot_id;
				auto &delete_bound = file_entry.delete_snapshot_filter_max;
				if (delete_bound.IsValid() && delete_bound.GetIndex() < filter_snapshot) {
					// dated deletes past the cap of the segment that wrote the delete file never apply on a branch
					filter_snapshot = delete_bound.GetIndex();
				}
				delete_filter->SetSnapshotFilter(filter_snapshot);
			}
			reader.deletion_filter = std::move(delete_filter);
		}
	} else {
		// delete scan - we need to read ONLY the entries that have been deleted
		if (file_entry.data_type == DuckLakeDataType::DATA_FILE) {
			auto &delete_entry = file_list.GetDeleteScanEntry(file_idx);
			auto delete_filter = make_uniq<DuckLakeDeleteFilter>();
			delete_filter->Initialize(context, delete_entry);
			reader.deletion_filter = std::move(delete_filter);
		}
	}

	FinalizeBind(reader_data, bind_data.file_options, bind_data.reader_bind, global_columns, global_column_ids, context,
	             global_state);
	auto result =
	    CreateMappingWithGlobalState(context, reader_data, global_columns, global_column_ids, table_filters,
	                                 gstate.file_list, bind_data.reader_bind, bind_data.virtual_columns, global_state);

	// Handle snapshot filters for files with multiple snapshots (partial_max set)
	if (file_entry.snapshot_filter_max.IsValid() || file_entry.snapshot_filter_min.IsValid() ||
	    !file_entry.snapshot_filter_excluded.empty()) {
		// we have a snapshot filter - add it to the filter list
		// find the column we need to filter on
		auto &reader = *reader_data.reader;
		auto snapshot_col = FindColumnByFieldId(reader.columns, LAST_UPDATED_SEQUENCE_NUMBER_ID);
		if (!snapshot_col.IsValid()) {
			throw InvalidInputException("Snapshot filter was specified but snapshot column was not present in file");
		}
		idx_t snapshot_col_id = snapshot_col.GetIndex();
		auto snapshot_col_type = reader.columns[snapshot_col_id].type;
		// check if the column is currently projected
		optional_idx snapshot_local_id;
		for (idx_t i = 0; i < reader.column_ids.size(); i++) {
			if (reader.column_indexes[i].GetPrimaryIndex() == snapshot_col_id) {
				snapshot_local_id = i;
				break;
			}
		}
		if (!snapshot_local_id.IsValid()) {
			snapshot_local_id = reader.column_indexes.size();
			reader.column_indexes.emplace_back(snapshot_col_id);
			reader.column_ids.emplace_back(snapshot_col_id);
		}
		if (!reader.filters) {
			reader.filters = make_uniq<TableFilterSet>();
		}
		ColumnIndex snapshot_col_idx(snapshot_local_id.GetIndex());
		// no global column has this index
		MultiFileGlobalIndex snapshot_filter_identity(global_column_ids.size());

		// Add _ducklake_internal_snapshot_id <= snapshot_filter_max
		if (file_entry.snapshot_filter_max.IsValid()) {
			AddSnapshotFilter(reader, snapshot_col_idx, snapshot_col_type, file_entry.snapshot_filter_max.GetIndex(),
			                  ExpressionType::COMPARE_LESSTHANOREQUALTO, snapshot_filter_identity);
		}

		// Add _ducklake_internal_snapshot_id >= snapshot_filter_min
		if (file_entry.snapshot_filter_min.IsValid()) {
			AddSnapshotFilter(reader, snapshot_col_idx, snapshot_col_type, file_entry.snapshot_filter_min.GetIndex(),
			                  ExpressionType::COMPARE_GREATERTHANOREQUALTO, snapshot_filter_identity);
		}

		for (auto snapshot_id : file_entry.snapshot_filter_excluded) {
			AddSnapshotFilter(reader, snapshot_col_idx, snapshot_col_type, snapshot_id,
			                  ExpressionType::COMPARE_NOTEQUAL, snapshot_filter_identity);
		}
	}
	return result;
}

//! The fields that the column rows hold below a parent, the columns of the table where it is unset
static vector<unique_ptr<DuckLakeFieldId>> FieldIdsFromRows(const map<idx_t, DuckLakeColumnRow> &rows,
                                                            optional_idx parent_column = optional_idx()) {
	vector<unique_ptr<DuckLakeFieldId>> field_ids;
	for (auto &entry : rows) {
		auto &row = entry.second;
		if (row.parent_column != parent_column) {
			continue;
		}
		DuckLakeColumnData column_data;
		column_data.id = FieldIndex(entry.first);
		column_data.initial_default = row.initial_default;
		auto type = row.type;
		vector<unique_ptr<DuckLakeFieldId>> children;
		if (DuckLakeTypes::IsNested(type)) {
			children = FieldIdsFromRows(rows, entry.first);
			const idx_t child_count = type.id() == LogicalTypeId::MAP ? 2 : 1;
			if (children.size() < child_count ||
			    (type.id() != LogicalTypeId::STRUCT && children.size() > child_count)) {
				throw InvalidInputException("Column \"%s\" has the nested type \"%s\" but %d child columns",
				                            row.name.GetIdentifierName(), EnumUtil::ToString(type.id()),
				                            children.size());
			}
			if (type.id() == LogicalTypeId::MAP &&
			    rows.at(children[0]->GetFieldIndex().index).place > rows.at(children[1]->GetFieldIndex().index).place) {
				// the key of a map comes first
				std::swap(children[0], children[1]);
			}
			type = GetNewNestedType(type, children);
		}
		field_ids.push_back(
		    make_uniq<DuckLakeFieldId>(std::move(column_data), row.name, std::move(type), std::move(children)));
	}
	return field_ids;
}

vector<MultiFileColumnDefinition>
DuckLakeMultiFileReader::GetInlinedTableColumns(DuckLakeFunctionInfo &read_info,
                                                const DuckLakeInlinedTableInfo &inlined_table) {
	if (read_info.chain && inlined_table.schema_version != DConstants::INVALID_INDEX) {
		// the attached branch may not read the version, and the number of a table of main names a version of main
		auto chain = inlined_table.branch_id == 0 ? DuckLakeBranchChain::Main() : *read_info.chain;
		auto transaction = read_info.GetTransaction();
		auto rows = transaction->GetMetadataManager().GetTableColumnRowsAtVersion(read_info.table.GetTableId(),
		                                                                          inlined_table.schema_version, chain);
		vector<MultiFileColumnDefinition> columns {RowIdColumn(), SnapshotIdColumn()};
		for (auto &field_id : FieldIdsFromRows(rows)) {
			columns.push_back(CreateColumnFromFieldId(*field_id, true));
		}
		return columns;
	}
	reference<DuckLakeTableEntry> schema_table = read_info.table;
	if (inlined_table.schema_version != DConstants::INVALID_INDEX) {
		// read the table at the specified version
		auto transaction = read_info.GetTransaction();
		auto &catalog = transaction->GetCatalog();
		auto entry = catalog.GetTableAtSchemaVersion(*transaction, read_info.table.GetTableId(),
		                                             inlined_table.schema_version, inlined_table.branch_id);
		if (!entry) {
			throw InvalidInputException(
			    "Failed to read inlined data from DuckLake table %s: table %s does not exist at schema version %llu",
			    inlined_table.table_name, read_info.table.name, inlined_table.schema_version);
		}
		schema_table = *entry;
	} else if (!read_info.chain) {
		// the inlined data is in the schema of the table at the snapshot of the scan, without the changes of the
		// transaction, a read with a chain is given that schema with its table entry
		auto transaction = read_info.GetTransaction();
		auto entry =
		    transaction->GetCatalog().GetEntryById(*transaction, read_info.snapshot, read_info.table.GetTableId());
		if (entry) {
			schema_table = entry->Cast<DuckLakeTableEntry>();
		}
	}
	auto columns = DuckLakeMultiFileReader::ColumnsFromFieldData(schema_table.get().GetFieldData(), true);
	columns.insert(columns.begin(), SnapshotIdColumn());
	columns.insert(columns.begin(), RowIdColumn());
	return columns;
}

shared_ptr<BaseFileReader> DuckLakeMultiFileReader::TryCreateInlinedDataReader(const OpenFileInfo &file) {
	if (!file.extended_info || !file.extended_info->options.count("inlined_data")) {
		return nullptr;
	}
	// this is not a file but inlined data
	string inlined_table_name;
	if (!file.extended_info->TryGetOption("table_name", inlined_table_name)) {
		// scanning transaction local inlined data
		if (!transaction_local_data) {
			throw InternalException("No transaction local data");
		}
		auto columns = DuckLakeMultiFileReader::ColumnsFromFieldData(read_info.table.GetFieldData(), true);
		if (transaction_local_data->HasPreservedRowIds()) {
			// expose the preserved row ids as a row id column, so file row numbers stay positions
			columns.push_back(*row_id_column);
		}
		return make_shared_ptr<DuckLakeInlinedDataReader>(read_info, file, transaction_local_data, std::move(columns));
	}
	// we are reading from a table - set up the inlined data reader that will read this data when requested
	return make_shared_ptr<DuckLakeInlinedDataReader>(read_info, file, Identifier(std::move(inlined_table_name)));
}

shared_ptr<BaseFileReader> DuckLakeMultiFileReader::CreateReader(ClientContext &context,
                                                                 GlobalTableFunctionState &gstate,
                                                                 const OpenFileInfo &file, idx_t file_idx,
                                                                 const MultiFileBindData &bind_data) {
	auto reader = TryCreateInlinedDataReader(file);
	if (reader) {
		return reader;
	}
	return MultiFileReader::CreateReader(context, gstate, file, file_idx, bind_data);
}

// LCOV_EXCL_START
shared_ptr<BaseFileReader> DuckLakeMultiFileReader::CreateReader(ClientContext &context, const OpenFileInfo &file,
                                                                 BaseFileReaderOptions &options,
                                                                 const MultiFileOptions &file_options,
                                                                 MultiFileReaderInterface &interface) {
	auto reader = TryCreateInlinedDataReader(file);
	if (reader) {
		return reader;
	}
	return MultiFileReader::CreateReader(context, file, options, file_options, interface);
}
// LCOV_EXCL_STOP

static vector<MultiFileColumnDefinition> MapColumns(ClientContext &context, MultiFileReaderData &reader_data,
                                                    const vector<MultiFileColumnDefinition> &global_map,
                                                    const vector<unique_ptr<DuckLakeNameMapEntry>> &column_maps,
                                                    bool parent_is_list = false) {
	// create a map of field id -> column map index for the mapping at this level
	unordered_map<idx_t, idx_t> field_id_map;
	for (idx_t column_map_idx = 0; column_map_idx < column_maps.size(); column_map_idx++) {
		auto &column_map = *column_maps[column_map_idx];
		field_id_map.emplace(column_map.target_field_id.index, column_map_idx);
	}
	map<string, string> partitions;

	// make a copy of the global column map
	auto result = global_map;
	// now perform the actual remapping for the file
	for (auto &result_col : result) {
		auto field_id = result_col.identifier.GetValue<idx_t>();
		// look up the field id
		auto entry = field_id_map.find(field_id);
		if (entry == field_id_map.end()) {
			// field-id not found - this means the column is not present in the file
			// replace the identifier with a stub name to ensure it is omitted
			result_col.identifier = Value("__ducklake_unknown_identifier");
			continue;
		}
		// field-id found - add the name-based mapping at this level
		auto &column_map = column_maps[entry->second];
		if (column_map->hive_partition) {
			// this column is read from a hive partition - replace the identifier with a stub name
			result_col.identifier = Value("__ducklake_unknown_identifier");
			// replace the default value with the actual partition value
			if (partitions.empty()) {
				partitions = HivePartitioning::Parse(reader_data.reader->file.path);
			}
			auto entry = partitions.find(column_map->source_name);
			if (entry == partitions.end()) {
				throw InvalidInputException("Column \"%s\" should have been read from hive partitions - but it was not "
				                            "found in filename \"%s\"",
				                            column_map->source_name, reader_data.reader->file.path);
			}
			// Use GetValue to handle NULL values (__HIVE_DEFAULT_PARTITION__) and type casting
			Value partition_val =
			    HivePartitioning::GetValue(context, column_map->source_name, entry->second, result_col.type);
			result_col.default_expression = ConstantExpression::FromValue(partition_val);
			continue;
		}

		auto source_name = column_map->source_name;
		// normalize array element to list, due to old parquet formats
		if (parent_is_list && (source_name == "array" || source_name == "element")) {
			source_name = "list";
		}
		result_col.identifier = Value(source_name);
		// recursively process any child nodes
		if (!column_map->child_entries.empty()) {
			bool is_list = result_col.type.id() == LogicalTypeId::LIST;
			result_col.children =
			    MapColumns(context, reader_data, result_col.children, column_map->child_entries, is_list);
		}
	}
	return result;
}

// LCOV_EXCL_START
ReaderInitializeType DuckLakeMultiFileReader::CreateMapping(
    ClientContext &context, MultiFileReaderData &reader_data, const vector<MultiFileColumnDefinition> &global_columns,
    const vector<ColumnIndex> &global_column_ids, optional_ptr<TableFilterSet> filters, MultiFileList &multi_file_list,
    const MultiFileReaderBindData &bind_data, const virtual_column_map_t &virtual_columns) {
	// LCOV_EXCL_STOP
	throw InternalException("DuckLakeMultiFileReader::CreateMapping is unreachable");
}

ReaderInitializeType DuckLakeMultiFileReader::CreateMappingWithGlobalState(
    ClientContext &context, MultiFileReaderData &reader_data, const vector<MultiFileColumnDefinition> &global_columns,
    const vector<ColumnIndex> &global_column_ids, optional_ptr<TableFilterSet> filters, MultiFileList &multi_file_list,
    const MultiFileReaderBindData &bind_data, const virtual_column_map_t &virtual_columns,
    const DuckLakeMultiFileReaderGlobalState &global_state) {
	NormalizeListChildNames(reader_data.reader->columns);

	// a deletion scan reads the file positions to look up the snapshot of each deleted row
	vector<ColumnIndex> extended_column_ids;
	auto project_file_row_number = global_state.deletion_scan_file_row_number_col.IsValid();
	if (project_file_row_number) {
		extended_column_ids = global_column_ids;
		extended_column_ids.emplace_back(COLUMN_IDENTIFIER_FILE_ROW_NUMBER);
	}

	const auto &column_ids_to_use = project_file_row_number ? extended_column_ids : global_column_ids;

	auto &extended_info = reader_data.reader->file.extended_info;
	idx_t mapping_id;
	if (extended_info && extended_info->TryGetOption("mapping_id", mapping_id)) {
		auto transaction = read_info.GetTransaction();
		auto mapping = transaction->GetMappingById(MappingIndex(mapping_id));
		// use the mapping to generate a new set of global columns for this file
		auto mapped_columns = MapColumns(context, reader_data, global_columns, mapping->column_maps);
		return MultiFileReader::CreateMapping(context, reader_data, mapped_columns, column_ids_to_use, filters,
		                                      multi_file_list, bind_data, virtual_columns,
		                                      MultiFileColumnMappingMode::BY_NAME);
	}
	// Check if file columns have field_id identifiers
	if (!ColumnsHaveFieldIds(reader_data.reader->columns)) {
		// Legacy external file without field_ids and no mapping
		auto &file_columns = reader_data.reader->columns;
		vector<string> source_names;
		vector<FieldIndex> target_field_ids;
		for (idx_t i = 0; i < MinValue(file_columns.size(), global_columns.size()); i++) {
			source_names.push_back(file_columns[i].name.GetIdentifierName());
			target_field_ids.emplace_back(global_columns[i].identifier.GetValue<idx_t>());
		}
		auto positional_map = DuckLakeNameMap::CreatePositionalMapping(source_names, target_field_ids);
		auto mapped_columns = MapColumns(context, reader_data, global_columns, positional_map);
		return MultiFileReader::CreateMapping(context, reader_data, mapped_columns, column_ids_to_use, filters,
		                                      multi_file_list, bind_data, virtual_columns,
		                                      MultiFileColumnMappingMode::BY_NAME);
	}
	return MultiFileReader::CreateMapping(context, reader_data, global_columns, column_ids_to_use, filters,
	                                      multi_file_list, bind_data, virtual_columns);
}

MultiFileReaderVirtualColumnBinding DuckLakeMultiFileReader::GetVirtualColumnExpression(
    ClientContext &context, MultiFileReaderData &reader_data, const vector<MultiFileColumnDefinition> &local_columns,
    const idx_t column_id, const LogicalType &type, MultiFileLocalIndex local_idx) {
	// a file added with a name mapping holds new rows of the table, the lineage columns it may carry are not read
	const auto &file_info = reader_data.file_to_be_opened.extended_info;
	bool mapped = file_info && file_info->options.find("mapping_id") != file_info->options.end();
	if (column_id == COLUMN_IDENTIFIER_ROW_ID) {
		// row id column
		// this is computed as row_id_start + file_row_number OR read from the file
		// first check if the row id is explicitly defined in this file
		if (!mapped && FindColumnByFieldId(local_columns, MultiFileReader::ROW_ID_FIELD_ID).IsValid()) {
			return MultiFileReaderVirtualColumnBinding(*row_id_column.get());
		}
		// get the row id start for this file
		if (!reader_data.file_to_be_opened.extended_info) {
			throw InternalException("Extended info not found for reading row id column");
		}

		idx_t row_id_start;
		if (!reader_data.file_to_be_opened.extended_info->TryGetOption("row_id_start", row_id_start)) {
			throw InvalidInputException("File \"%s\" does not have row_id_start defined, and the file does not have a "
			                            "row_id column written either - row id could not be read",
			                            reader_data.file_to_be_opened.path);
		}
		auto row_id_expr = make_uniq<BoundConstantExpression>(Value::UBIGINT(row_id_start));
		auto file_row_number = make_uniq<BoundReferenceExpression>(type, local_idx.GetIndex());

		// generate the addition
		vector<unique_ptr<Expression>> children;
		children.push_back(std::move(row_id_expr));
		children.push_back(std::move(file_row_number));

		FunctionBinder binder(context);
		auto function_expr = binder.BindScalarFunction(Identifier::DefaultSchema(), "+", std::move(children), true);
		vector<column_t> column_ids;
		column_ids.push_back(MultiFileReader::COLUMN_IDENTIFIER_FILE_ROW_NUMBER);
		return MultiFileReaderVirtualColumnBinding(std::move(function_expr), std::move(column_ids));
	}
	if (column_id == COLUMN_IDENTIFIER_SNAPSHOT_ID) {
		// a data file embeds the insert snapshot of each row, a deletion scan reports the snapshot of its delete
		bool scans_deleted_rows =
		    read_info.scan_type == DuckLakeScanType::SCAN_DELETIONS && reader_data.reader->deletion_filter;
		if (!scans_deleted_rows && !mapped &&
		    FindColumnByFieldId(local_columns, MultiFileReader::LAST_UPDATED_SEQUENCE_NUMBER_ID).IsValid()) {
			return MultiFileReaderVirtualColumnBinding(*snapshot_id_column.get());
		}
		// get the row id start for this file
		if (!reader_data.file_to_be_opened.extended_info) {
			throw InternalException("Extended info not found for reading snapshot id column");
		}
		auto &options = reader_data.file_to_be_opened.extended_info->options;
		auto entry = options.find("snapshot_id");
		if (entry == options.end()) {
			throw InternalException("snapshot_id not found for reading snapshot_id column");
		}
		return MultiFileReaderVirtualColumnBinding(entry->second);
	}
	return MultiFileReader::GetVirtualColumnExpression(context, reader_data, local_columns, column_id, type, local_idx);
}

// Map a global_column_ids index to its output_chunk position by matching the expression pointer (handles
// projection_ids reordering under filter-column removal); invalid when the column is not in the output
static optional_idx RemapDeletionScanOutputColumn(const ExpressionExecutor &executor,
                                                  const MultiFileReaderData &reader_data, optional_idx global_idx) {
	if (!global_idx.IsValid() || global_idx.GetIndex() >= reader_data.expressions.size()) {
		return optional_idx();
	}
	const Expression *target = reader_data.expressions[global_idx.GetIndex()].get();
	for (idx_t out_idx = 0; out_idx < executor.expressions.size(); out_idx++) {
		if (executor.expressions[out_idx] == target) {
			return optional_idx(out_idx);
		}
	}
	// LCOV_EXCL_START
	return optional_idx();
	// LCOV_EXCL_STOP
}

void DuckLakeMultiFileReader::GatherDeletionScanSnapshots(BaseFileReader &reader, const Vector &file_row_numbers,
                                                          Vector &snapshot_vector, idx_t count) const {
	auto &delete_filter = static_cast<DuckLakeDeleteFilter &>(*reader.deletion_filter);
	if (delete_filter.delete_data->scan_snapshot_map.empty()) {
		// We don't have anything to gather
		return;
	}

	snapshot_vector.Flatten();
	auto snapshot_data = FlatVector::GetDataMutable<int64_t>(snapshot_vector);
	auto positions = file_row_numbers.Values<int64_t>();
	for (idx_t i = 0; i < count; i++) {
		auto snapshot =
		    delete_filter.delete_data->GetSnapshotForPosition(NumericCast<idx_t>(positions.GetValueUnsafe(i)));
		if (snapshot.IsValid()) {
			snapshot_data[i] = snapshot.GetIndex();
		}
	}
}

void DuckLakeMultiFileReader::FinalizeChunk(ClientContext &context, const MultiFileBindData &bind_data,
                                            BaseFileReader &reader, const MultiFileReaderData &reader_data,
                                            DataChunk &input_chunk, DataChunk &output_chunk,
                                            ExpressionExecutor &executor,
                                            optional_ptr<MultiFileReaderGlobalState> global_state_p) {
	auto &global_state = global_state_p->Cast<DuckLakeMultiFileReaderGlobalState>();
	MultiFileReader::FinalizeChunk(context, bind_data, reader, reader_data, input_chunk, output_chunk, executor,
	                               global_state);

	if (read_info.scan_type != DuckLakeScanType::SCAN_DELETIONS || !reader.deletion_filter) {
		return;
	}
	// Gather snapshot_id for partial deletion files; remap the global_column_ids indices to output_chunk positions
	auto snapshot_out = RemapDeletionScanOutputColumn(executor, reader_data, global_state.deletion_scan_snapshot_col);
	if (!snapshot_out.IsValid()) {
		return;
	}
	auto expression_idx = global_state.deletion_scan_file_row_number_col.GetIndex();
	D_ASSERT(expression_idx < reader_data.expressions.size());
	Vector file_row_numbers(LogicalType::BIGINT, input_chunk.size());
	ExpressionExecutor file_row_number_executor(context, *reader_data.expressions[expression_idx]);
	file_row_number_executor.ExecuteExpression(input_chunk, file_row_numbers);
	GatherDeletionScanSnapshots(reader, file_row_numbers, output_chunk.data[snapshot_out.GetIndex()],
	                            output_chunk.size());
}

} // namespace duckdb
