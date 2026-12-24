#include "functions/ducklake_table_functions.hpp"
#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/catalog_entry/schema_catalog_entry.hpp"
#include "duckdb/catalog/catalog_entry/table_catalog_entry.hpp"
#include "duckdb/execution/physical_plan_generator.hpp"
#include "duckdb/planner/logical_operator.hpp"
#include "duckdb/common/file_system.hpp"
#include "common/ducklake_util.hpp"
#include "storage/ducklake_transaction.hpp"
#include "storage/ducklake_catalog.hpp"
#include "storage/ducklake_schema_entry.hpp"
#include "storage/ducklake_table_entry.hpp"
#include "storage/ducklake_insert.hpp"
#include "storage/ducklake_multi_file_reader.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/planner/operator/logical_copy_to_file.hpp"
#include "duckdb/planner/operator/logical_extension_operator.hpp"
#include "storage/ducklake_compaction.hpp"
#include "duckdb/common/multi_file/multi_file_function.hpp"
#include "storage/ducklake_multi_file_list.hpp"
#include "duckdb/planner/tableref/bound_at_clause.hpp"
#include "duckdb/planner/operator/logical_empty_result.hpp"
#include "storage/ducklake_flush_data.hpp"
#include "duckdb/planner/operator/logical_projection.hpp"
#include "duckdb/planner/operator/logical_set_operation.hpp"
#include "duckdb/planner/operator/logical_aggregate.hpp"
#include "duckdb/planner/operator/logical_filter.hpp"
#include "duckdb/planner/expression/bound_comparison_expression.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/function/builtin_function_lookup.hpp"
#include "duckdb/function/function_binder.hpp"
#include "duckdb/planner/expression/bound_aggregate_expression.hpp"
#include "storage/ducklake_delete.hpp"
#include "storage/ducklake_delete_filter.hpp"
#include "common/ducklake_row_helpers.hpp"
#include "functions/ducklake_compaction_functions.hpp"
#include "storage/ducklake_sort_data.hpp"
#include "common/parquet_file_scanner.hpp"
#include "duckdb/parallel/callback_async_task.hpp"
#include "duckdb/storage/buffer_manager.hpp"

namespace duckdb {

//===--------------------------------------------------------------------===//
// Flush Data Operator
//===--------------------------------------------------------------------===//
DuckLakeFlushData::DuckLakeFlushData(PhysicalPlan &physical_plan, const vector<LogicalType> &types,
                                     DuckLakeTableEntry &table, DuckLakeInlinedTableInfo inlined_table_p,
                                     string encryption_key_p, optional_idx partition_id,
                                     shared_ptr<DuckLakeInlinedRowEnds> row_ends_p, PhysicalOperator &child)
    : PhysicalOperator(physical_plan, PhysicalOperatorType::EXTENSION, types, 0), table(table),
      inlined_table(std::move(inlined_table_p)), encryption_key(std::move(encryption_key_p)),
      partition_id(partition_id), row_ends(std::move(row_ends_p)) {
	children.push_back(child);
}

//===--------------------------------------------------------------------===//
// GetData
//===--------------------------------------------------------------------===//
SourceResultType DuckLakeFlushData::GetDataInternal(ExecutionContext &context, DataChunk &chunk,
                                                    OperatorSourceInput &input) const {
	auto &gstate = this->sink_state->Cast<DuckLakeInsertGlobalState>();
	// the table can have been renamed since its rows were inlined
	auto &catalog = table.ParentCatalog().Cast<DuckLakeCatalog>();
	auto &transaction = DuckLakeTransaction::Get(context.client, catalog);
	auto &latest_table = DuckLakeCompactor::GetLatestTableEntry(transaction, table);
	chunk.data[0].Append(Value(latest_table.schema.GetSchemaName()));
	chunk.data[1].Append(Value(latest_table.name));
	chunk.data[2].Append(Value::BIGINT(static_cast<int64_t>(gstate.rows_flushed)));
	chunk.SetChildCardinality(1);
	return SourceResultType::FINISHED;
}

//===--------------------------------------------------------------------===//
// Sink
//===--------------------------------------------------------------------===//
unique_ptr<GlobalSinkState> DuckLakeFlushData::GetGlobalSinkState(ClientContext &context) const {
	auto &catalog = table.ParentCatalog().Cast<DuckLakeCatalog>();
	auto &transaction = DuckLakeTransaction::Get(context, catalog);
	if (catalog.OnBranch() && transaction.InlinedTableFlushed(inlined_table.table_name)) {
		// a recursive CTE runs the operator once per iteration, a second run would move the rows again
		transaction.ThrowBranchFlushNotAlone();
	}
	return make_uniq<DuckLakeInsertGlobalState>(table);
}

SinkResultType DuckLakeFlushData::Sink(ExecutionContext &context, DataChunk &chunk, OperatorSinkInput &input) const {
	auto &global_state = input.global_state.Cast<DuckLakeInsertGlobalState>();
	DuckLakeInsert::AddWrittenFiles(global_state, chunk, encryption_key, partition_id, true);
	return SinkResultType::NEED_MORE_INPUT;
}

//===--------------------------------------------------------------------===//
// Delete File Tasks
//===--------------------------------------------------------------------===//
//! Reads and writes delete files side by side, as many at a time as fit in an eighth of the memory limit
//! Flushes of inlined rows that run at the same time have a bound each
//! Unless Finish succeeds, it removes the files that the tasks created
class DeleteFileTasks {
	static constexpr idx_t MAX_MEMORY_FRACTION = 8;
	//! Object storage buffers a part of every file that is written
	static constexpr idx_t BYTES_PER_FILE = 8ULL * 1024ULL * 1024ULL;
	//! A delete is held in up to three sets until its delete file is written
	static constexpr idx_t BYTES_PER_DELETE = 160;

public:
	DeleteFileTasks(ClientContext &context, DuckLakeTransaction &transaction)
	    : context(context), transaction(transaction),
	      max_bytes(BufferManager::GetBufferManager(context).GetMaxMemory() / MAX_MEMORY_FRACTION) {
	}
	~DeleteFileTasks() {
		try {
			tasks.clear();
			for (auto &entry : created_files) {
				tasks.push_back(make_uniq<CallbackAsyncTask>(
				    [&]() { DuckLakeUtil::TryRemoveFiles(FileSystem::GetFileSystem(context), entry.second); }));
			}
			RunBatch();
		} catch (...) {
			// an orphan cleanup finds the files that are left
		}
	}

	//! Adds a task that writes a delete file, the delete files that it replaces are read into memory
	void Add(idx_t delete_count, idx_t replaced_file_size, std::function<void()> write_file) {
		auto file_bytes = BYTES_PER_FILE + delete_count * BYTES_PER_DELETE + replaced_file_size;
		if (batch_bytes + file_bytes > max_bytes) {
			RunBatch();
		}
		tasks.push_back(make_uniq<CallbackAsyncTask>(std::move(write_file)));
		batch_bytes += file_bytes;
	}

	//! A task passes on the path of its delete file ahead of the creation
	void AddFile(const string &path) {
		transaction.AddPendingFile(path);
		lock_guard<mutex> guard(lock);
		created_files[StringUtil::GetFilePath(path)].push_back(path);
	}

	//! Writes the last files, the caller owns all of them from here on
	void Finish() {
		RunBatch();
		created_files.clear();
	}

private:
	void RunBatch() {
		if (tasks.empty()) {
			return;
		}
		// on the async scheduler since the tasks mostly wait on storage
		AsyncResult(std::move(tasks), TaskSchedulerType::ASYNC).ExecuteTasksSynchronously(context);
		tasks.clear();
		batch_bytes = 0;
	}

private:
	ClientContext &context;
	DuckLakeTransaction &transaction;
	const idx_t max_bytes;
	idx_t batch_bytes = 0;
	vector<unique_ptr<AsyncTask>> tasks;
	//! Guards the files that the running tasks add
	mutex lock;
	//! By directory, so that a table without access does not keep the files of another one from being removed
	unordered_map<string, vector<string>> created_files;
};

//===--------------------------------------------------------------------===//
// Finalize
//===--------------------------------------------------------------------===//
//! Partitioned writes can reorder rows, so positions come from the written file
static set<PositionWithSnapshot> GetWrittenFileDeletes(ClientContext &context, const DuckLakeTableEntry &table,
                                                       DuckLakeDataFile &file, const string &encryption_key,
                                                       const DuckLakeDeletedRowVersions &deleted_rows,
                                                       const DuckLakeRehomedRowEnds &rehomed_rows,
                                                       vector<DuckLakeRehomedEnd> &rehomed_ends) {
	DuckLakeFileData file_data;
	file_data.path = file.file_name;
	file_data.encryption_key = encryption_key;
	file_data.file_size_bytes = file.file_size_bytes;
	ParquetFileScanner scanner(context, file_data, true);
	auto &field_data = table.GetFieldData();
	auto row_id_column =
	    scanner.FindColumn(DuckLakeInsert::InternalColumnName(field_data, DuckLakeInsert::ROW_ID_COLUMN));
	auto snapshot_column =
	    scanner.FindColumn(DuckLakeInsert::InternalColumnName(field_data, DuckLakeInsert::SNAPSHOT_ID_COLUMN));
	if (!row_id_column.IsValid() || !snapshot_column.IsValid()) {
		throw InternalException("Flushed file \"%s\" has no embedded row or snapshot ids", file.file_name);
	}
	scanner.SetColumnIds({row_id_column.GetIndex(), snapshot_column.GetIndex()});
	DataChunk chunk;
	chunk.Initialize(context, {LogicalType::BIGINT, LogicalType::BIGINT});
	set<PositionWithSnapshot> result;
	int64_t position = 0;
	while (scanner.Scan(chunk)) {
		auto row_ids = chunk.data[0].Values<int64_t>();
		auto snapshot_ids = chunk.data[1].Values<int64_t>();
		for (idx_t i = 0; i < chunk.size(); i++, position++) {
			auto version = make_pair(row_ids[i].GetValue(), snapshot_ids[i].GetValue());
			auto entry = deleted_rows.find(version);
			if (entry != deleted_rows.end()) {
				result.insert(PositionWithSnapshot {position, entry->second});
			}
			auto rehomed = rehomed_rows.find(version);
			if (rehomed == rehomed_rows.end()) {
				continue;
			}
			// the ends of other branches on this row become deletion rows of the file, keyed to those branches
			for (auto &end : rehomed->second) {
				file.rehomed_deletions.push_back({NumericCast<idx_t>(position), end.snapshot_id, end.branch_id});
				rehomed_ends.push_back(
				    {end.branch_id, NumericCast<idx_t>(version.first), NumericCast<idx_t>(version.second)});
			}
		}
	}
	return result;
}

//! Names the newest snapshot id that a delete file holds, a deletion vector of one date holds none
static void SetNewestSnapshot(DuckLakeDeleteFile &delete_file, idx_t max_snapshot) {
	if (delete_file.format != DeleteFileFormat::PUFFIN || delete_file.footer_size > 0) {
		delete_file.max_snapshot = max_snapshot;
	}
}

SinkFinalizeType DuckLakeFlushData::Finalize(Pipeline &pipeline, Event &event, ClientContext &context,
                                             OperatorSinkFinalizeInput &input) const {
	auto &global_state = input.global_state.Cast<DuckLakeInsertGlobalState>();
	auto &transaction = DuckLakeTransaction::Get(context, global_state.table.catalog);
	auto &metadata_manager = transaction.GetMetadataManager();
	auto snapshot = transaction.GetSnapshot();

	DuckLakeInsert::RemoveEmptyFiles(context, global_state);
	vector<DuckLakeRehomedEnd> rehomed_ends;
	if (!global_state.written_files.empty()) {
		DuckLakeInlinedRowEnds read_ends;
		if (!row_ends) {
			read_ends.deleted_rows = metadata_manager.GetDeletedInlinedRowVersions(table, inlined_table.table_name,
			                                                                       snapshot, read_ends.rehomed_rows);
		}
		auto &ends = row_ends ? *row_ends : read_ends;
		if (!ends.deleted_rows.empty() || !ends.rehomed_rows.empty()) {
			auto &fs = FileSystem::GetFileSystem(context);
			auto &catalog = table.catalog.Cast<DuckLakeCatalog>();
			bool use_deletion_vectors = catalog.WriteDeletionVectors(table);
			vector<vector<DuckLakeRehomedEnd>> file_rehomed_ends(global_state.written_files.size());
			DeleteFileTasks tasks(context, transaction);
			idx_t file_idx = 0;
			for (auto &file : global_state.written_files) {
				auto &file_ends = file_rehomed_ends[file_idx++];
				auto max_delete_count = MinValue<idx_t>(file.row_count, ends.deleted_rows.size());
				tasks.Add(max_delete_count, 0, [&]() {
					auto deletes = GetWrittenFileDeletes(context, table, file, encryption_key, ends.deleted_rows,
					                                     ends.rehomed_rows, file_ends);
					if (deletes.empty()) {
						return;
					}
					auto max_snapshot = MaxSnapshotId(deletes);
					// write single file, begin_snapshot is the minimum snapshot
					WriteDeleteFileWithSnapshotsInput file_input {context,
					                                              transaction,
					                                              fs,
					                                              table.DataPath(),
					                                              encryption_key,
					                                              file.file_name,
					                                              std::move(deletes),
					                                              DeleteFileSource::FLUSH,
					                                              [&](const string &path) {
						                                              tasks.AddFile(path);
					                                              }};
					auto delete_file = DuckLakeDeleteFileWriter::Write(file_input, use_deletion_vectors);
					if (catalog.OnBranch()) {
						SetNewestSnapshot(delete_file, max_snapshot);
					}
					file.delete_files.push_back(std::move(delete_file));
				});
			}
			tasks.Finish();
			for (auto &file_ends : file_rehomed_ends) {
				rehomed_ends.insert(rehomed_ends.end(), file_ends.begin(), file_ends.end());
			}
		}
	}

	// Compute total rows flushed before moving files
	for (auto &file : global_state.written_files) {
		global_state.rows_flushed += file.row_count;
	}

	bool wrote_files = !global_state.written_files.empty();
	transaction.AppendFiles(global_state.table.GetTableId(), std::move(global_state.written_files));
	transaction.MarkInlinedDataForDeletion(inlined_table, snapshot.snapshot_id, wrote_files, std::move(rehomed_ends));
	return SinkFinalizeType::READY;
}

//===--------------------------------------------------------------------===//
// Helpers
//===--------------------------------------------------------------------===//
string DuckLakeFlushData::GetName() const {
	return "DUCKLAKE_FLUSH_DATA";
}

//===--------------------------------------------------------------------===//
// Logical Operator
//===--------------------------------------------------------------------===//
class DuckLakeLogicalFlush : public LogicalExtensionOperator {
public:
	DuckLakeLogicalFlush(TableIndex table_index, DuckLakeTableEntry &table, DuckLakeInlinedTableInfo inlined_table_p,
	                     string encryption_key_p, optional_idx partition_id_p)
	    : table_index(table_index), table(table), inlined_table(std::move(inlined_table_p)),
	      encryption_key(std::move(encryption_key_p)), partition_id(partition_id_p) {
	}

	TableIndex table_index;
	DuckLakeTableEntry &table;
	DuckLakeInlinedTableInfo inlined_table;
	string encryption_key;
	optional_idx partition_id;
	shared_ptr<DuckLakeInlinedRowEnds> row_ends;

public:
	PhysicalOperator &CreatePlan(ClientContext &context, PhysicalPlanGenerator &planner) override {
		auto &child = planner.CreatePlan(*children[0]);
		return planner.Make<DuckLakeFlushData>(types, table, std::move(inlined_table), std::move(encryption_key),
		                                       partition_id, std::move(row_ends), child);
	}

	string GetName() const override {
		return "DUCKLAKE_FLUSH_DATA";
	}

	string GetExtensionName() const override {
		return "ducklake";
	}
	vector<ColumnBinding> GetColumnBindings() override {
		return GenerateColumnBindings(table_index, GetResultTypes().size());
	}

	void ResolveTypes() override {
		types = GetResultTypes();
	}

	static vector<LogicalType> GetResultTypes() {
		return {LogicalType::VARCHAR, LogicalType::VARCHAR, LogicalType::BIGINT};
	}
};

////===--------------------------------------------------------------------===//
//// Compaction Command Generator
////===--------------------------------------------------------------------===//
static string GetFlushSortOrderSQL(ClientContext &context, DuckLakeTransaction &transaction, Binder &binder,
                                   const DuckLakeTableEntry &table) {
	// use the latest sort setting, including one set earlier in this transaction
	auto &latest_table = DuckLakeCompactor::GetLatestTableEntry(transaction, table);
	auto sort_data = latest_table.GetSortData();
	if (!sort_data) {
		return string();
	}
	auto orders = DuckLakeCompactor::ParseSortOrders(*sort_data);
	// bind in the user context so an invalid sort reports the same error as an insert
	auto bound_orders = DuckLakeCompactor::BindSortOrders(binder, latest_table.schema, latest_table.GetColumns(),
	                                                      latest_table.name, binder.GenerateTableIndex(), orders);
	for (auto &order : bound_orders) {
		if (order.expression->IsVolatile()) {
			// a volatile key has no stable order to sort the flushed rows by
			return string();
		}
	}
	return DuckLakeSort::BuildSortOrderSQL(context, bound_orders, latest_table, table);
}

static unique_ptr<LogicalOperator> GenerateFlushCommand(ClientContext &context, DuckLakeCatalog &catalog,
                                                        DuckLakeTransaction &transaction, Binder &binder,
                                                        TableIndex table_id,
                                                        const DuckLakeInlinedTableInfo &inlined_table) {
	auto table_entry =
	    catalog.GetTableAtSchemaVersion(transaction, table_id, inlined_table.schema_version, inlined_table.branch_id);
	if (!table_entry) {
		throw InternalException("DuckLakeDataFlusher: failed to find table entry for given schema version");
	}
	auto &table = *table_entry;

	auto sort_order_sql = GetFlushSortOrderSQL(context, transaction, binder, table);
	optional_idx partition_id;
	auto partition_data = table.GetPartitionData();
	if (partition_data) {
		partition_id = partition_data->partition_id;
	}

	shared_ptr<DuckLakeInlinedRowEnds> row_ends;
	if (catalog.OnBranch()) {
		row_ends = make_shared_ptr<DuckLakeInlinedRowEnds>();
	}

	DuckLakeCopyInput copy_input(context, table);
	unique_ptr<LogicalCopyToFile> copy;
	auto root = DuckLakeCompactor::PlanRewriteScan(
	    context, binder, table, copy_input, true,
	    [&](DuckLakeFunctionInfo &read_info) {
		    read_info.scan_type = DuckLakeScanType::SCAN_FOR_FLUSH;
		    read_info.flush_sort_order_sql = sort_order_sql;
		    read_info.flush_row_ends = row_ends;
		    return make_uniq<DuckLakeMultiFileList>(read_info, inlined_table);
	    },
	    copy);

	copy->table_index = binder.GenerateTableIndex();
	copy->children.push_back(std::move(root));

	// followed by the compaction operator (that writes the results back to the
	auto compaction = make_uniq<DuckLakeLogicalFlush>(binder.GenerateTableIndex(), table, inlined_table,
	                                                  std::move(copy_input.encryption_key), partition_id);
	compaction->row_ends = std::move(row_ends);
	compaction->children.push_back(std::move(copy));
	return std::move(compaction);
}

//===--------------------------------------------------------------------===//
// Flush Inlined File Deletions
//===--------------------------------------------------------------------===//

struct FileDeleteInfo {
	string file_path;
	set<PositionWithSnapshot> deletions;
	idx_t max_snapshot = 0;

	//! The delete file of the data file, the id is invalid if it has none
	DataFileIndex existing_delete_file_id;
	DuckLakeFileData existing_delete_file;
	idx_t existing_delete_begin_snapshot = 0;
	//! The delete file with the new deletes of this transaction, if it wrote one
	optional<DuckLakeDeleteFile> local_delete_file;
};

//! Moves the inlined file deletions of the attached branch into one delete file per live data file of its view
static void FlushBranchInlinedFileDeletions(ClientContext &context, DuckLakeCatalog &catalog,
                                            DuckLakeTransaction &transaction, DuckLakeTableEntry &table) {
	auto table_id = table.GetTableId();
	if (transaction.InlinedFileDeletionsFlushed(table_id)) {
		// an earlier plan of the flush wrote the delete files of the table
		return;
	}
	auto snapshot = transaction.GetSnapshot();
	auto branch_id = catalog.AttachedBranchId();
	auto &fs = FileSystem::GetFileSystem(context);
	string encryption_key;
	if (catalog.IsEncrypted()) {
		encryption_key = catalog.GenerateEncryptionKey(context);
	}
	bool use_deletion_vectors = catalog.WriteDeletionVectors(table);
	vector<DuckLakeDeleteFile> delete_files;
	set<DataFileIndex> flushed_files;
	// removes the written files when a later one fails
	DeleteFileTasks tasks(context, transaction);
	// the reads of a scan of the branch, the deletions before the files and without local changes
	auto files = transaction.GetMetadataManager().GetFilesForTable(table, snapshot, nullptr, false);
	transaction.VerifyAttachedBranchRow();
	for (auto &file_entry : files) {
		auto &moved_deletions = file_entry.own_inlined_deletions;
		if (moved_deletions.empty()) {
			continue;
		}
		set<PositionWithSnapshot> deletions;
		if (file_entry.delete_file_id.IsValid()) {
			// the delete file of the view, the file of an ancestor up to the cap of the segment that wrote it
			auto existing_deletions = DuckLakeDeleteFilter::ScanDeleteFile(
			    context, file_entry.delete_file, optional_idx(), file_entry.delete_snapshot_filter_max);
			MergeDeletesWithSnapshots(existing_deletions, file_entry.delete_file_begin_snapshot.GetIndex(), deletions);
		}
		MergeDatedDeletes(file_entry.inherited_inlined_deletions, deletions);
		MergeDatedDeletes(moved_deletions, deletions);
		auto max_snapshot = MaxSnapshotId(deletions);

		WriteDeleteFileWithSnapshotsInput file_input {context,
		                                              transaction,
		                                              fs,
		                                              table.DataPath(),
		                                              encryption_key,
		                                              file_entry.file.path,
		                                              std::move(deletions),
		                                              DeleteFileSource::FLUSH,
		                                              [&](const string &path) {
			                                              tasks.AddFile(path);
		                                              }};
		auto delete_file = DuckLakeDeleteFileWriter::Write(file_input, use_deletion_vectors);
		delete_file.data_file_id = file_entry.file_id;
		SetNewestSnapshot(delete_file, max_snapshot);
		// the file begins at its first moved deletion, the writer would take a date an ancestor wrote
		idx_t begin_snapshot = max_snapshot;
		for (auto &deletion : moved_deletions) {
			begin_snapshot = MinValue(begin_snapshot, deletion.second);
		}
		auto committed_delete_file = CommittedDeleteFile(file_entry);
		if (committed_delete_file.delete_file_id.IsValid() && committed_delete_file.branch_id == branch_id) {
			// a branch replaces a delete file of its own alone, the written file keeps the earlier begin of the two
			delete_file.overwrites_existing_delete = true;
			begin_snapshot = MinValue(begin_snapshot, committed_delete_file.begin_snapshot.GetIndex());
			delete_file.overwritten_delete_file = std::move(committed_delete_file);
		}
		delete_file.begin_snapshot = begin_snapshot;
		flushed_files.insert(file_entry.file_id);
		delete_files.push_back(std::move(delete_file));
	}
	tasks.Finish();
	if (delete_files.empty()) {
		return;
	}
	transaction.AddDeletes(context, table_id, std::move(delete_files));
	transaction.MarkInlinedFileDeletionsFlushed(table_id, snapshot.snapshot_id, std::move(flushed_files));
}

//! The inlined deletions of a table by data file, and the delete files they are flushed to
struct TableDeleteInfo {
	explicit TableDeleteInfo(DuckLakeTableEntry &table) : table(table) {
	}

	DuckLakeTableEntry &table;
	string encryption_key;
	bool use_deletion_vectors = false;
	unordered_map<idx_t, FileDeleteInfo> files_to_flush;
	vector<DuckLakeDeleteFile> delete_files;
};

static unique_ptr<TableDeleteInfo> GetTableDeletes(ClientContext &context, DuckLakeCatalog &catalog,
                                                   DuckLakeTransaction &transaction, DuckLakeTableEntry &table,
                                                   DuckLakeSnapshot snapshot) {
	auto &metadata_manager = transaction.GetMetadataManager();
	auto result = make_uniq<TableDeleteInfo>(table);
	auto &files_to_flush = result->files_to_flush;
	for (auto &deletion : metadata_manager.GetInlinedFileDeletionsForFlush(table, snapshot)) {
		auto file_id = deletion.file_id.index;
		auto begin_snapshot = deletion.begin_snapshot;

		auto &file_info = files_to_flush[file_id];

		// Initialize file info on first encounter
		if (file_info.file_path.empty()) {
			file_info.file_path = deletion.data_file_path;
			file_info.existing_delete_file_id = deletion.delete_file_id;
			file_info.existing_delete_file = deletion.delete_file;
			file_info.existing_delete_begin_snapshot = deletion.delete_file_begin_snapshot;
			DuckLakeDeleteFile local_delete;
			if (transaction.GetLocalDeleteFile(table.GetTableId(), file_info.file_path, local_delete) &&
			    local_delete.source == DeleteFileSource::REGULAR) {
				file_info.local_delete_file = std::move(local_delete);
			}
		}
		file_info.max_snapshot = MaxValue(file_info.max_snapshot, begin_snapshot);

		PositionWithSnapshot pos_with_snap;
		pos_with_snap.position = static_cast<int64_t>(deletion.row_id);
		pos_with_snap.snapshot_id = static_cast<int64_t>(begin_snapshot);
		file_info.deletions.insert(pos_with_snap);
	}
	if (files_to_flush.empty()) {
		return result;
	}

	// Get encryption key if the catalog is encrypted
	if (catalog.IsEncrypted()) {
		result->encryption_key = catalog.GenerateEncryptionKey(context);
	}
	result->use_deletion_vectors = catalog.WriteDeletionVectors(table);
	result->delete_files.resize(files_to_flush.size());
	return result;
}

//! Writes the deletions of a data file to a delete file, merged with those of the delete files it already has
static DuckLakeDeleteFile FlushFileDeletions(ClientContext &context, DuckLakeTransaction &transaction,
                                             DuckLakeSnapshot snapshot, const TableDeleteInfo &table_info,
                                             idx_t data_file_id, FileDeleteInfo &file_info,
                                             const std::function<void(const string &)> &on_create) {
	auto &table = table_info.table;
	auto &deletions = file_info.deletions;
	bool overwrites_existing = file_info.existing_delete_file_id.IsValid();
	if (overwrites_existing) {
		// the inlined deletions are merged with those of the existing delete file
		auto existing_deletions = DuckLakeDeleteFilter::ScanDeleteFile(context, file_info.existing_delete_file);
		MergeDeletesWithSnapshots(existing_deletions, file_info.existing_delete_begin_snapshot, deletions);
		file_info.max_snapshot = MaxValue(file_info.max_snapshot, MaxSnapshotId(deletions));
	}

	auto source = DeleteFileSource::FLUSH;
	if (file_info.local_delete_file) {
		auto local_deletions = DuckLakeDeleteFilter::ScanDeleteFile(
		    context, DuckLakeMultiFileList::GetDeleteData(*file_info.local_delete_file));
		// new deletes are dated to the expected commit snapshot
		MergeDeletesWithSnapshots(local_deletions, snapshot.snapshot_id + 1, deletions);
		file_info.max_snapshot = MaxValue(file_info.max_snapshot, MaxSnapshotId(deletions));
		source = DeleteFileSource::REGULAR;
	}

	WriteDeleteFileWithSnapshotsInput file_input {context,
	                                              transaction,
	                                              FileSystem::GetFileSystem(context),
	                                              table.DataPath(),
	                                              table_info.encryption_key,
	                                              file_info.file_path,
	                                              std::move(deletions),
	                                              source,
	                                              on_create};
	auto delete_file = DuckLakeDeleteFileWriter::Write(file_input, table_info.use_deletion_vectors);
	delete_file.data_file_id = DataFileIndex(data_file_id);
	delete_file.max_snapshot = file_info.max_snapshot;

	if (overwrites_existing) {
		delete_file.overwrites_existing_delete = true;
		delete_file.overwritten_delete_file.delete_file_id = file_info.existing_delete_file_id;
		delete_file.overwritten_delete_file.path = file_info.existing_delete_file.path;
	}
	return delete_file;
}

static void FlushInlinedFileDeletions(ClientContext &context, DuckLakeCatalog &catalog,
                                      DuckLakeTransaction &transaction,
                                      const vector<reference<DuckLakeTableEntry>> &tables) {
	if (catalog.OnBranch()) {
		// the delete files of a branch are written where the statement is planned
		return;
	}
	auto snapshot = transaction.GetSnapshot();
	// the tasks refer to the deletions of their table, which are read when the files of the table are next
	vector<unique_ptr<TableDeleteInfo>> table_deletes;

	// Write delete files
	DeleteFileTasks tasks(context, transaction);
	for (auto &table : tables) {
		table_deletes.push_back(GetTableDeletes(context, catalog, transaction, table.get(), snapshot));
		auto &table_info = *table_deletes.back();
		idx_t file_idx = 0;
		for (auto &entry : table_info.files_to_flush) {
			auto &file_info = entry.second;
			auto &delete_file = table_info.delete_files[file_idx++];
			auto delete_count = file_info.deletions.size();
			auto replaced_file_size = file_info.existing_delete_file.file_size_bytes;
			if (file_info.existing_delete_file.row_count.IsValid()) {
				delete_count += file_info.existing_delete_file.row_count.GetIndex();
			}
			if (file_info.local_delete_file) {
				delete_count += file_info.local_delete_file->delete_count;
				replaced_file_size += file_info.local_delete_file->file_size_bytes;
			}
			tasks.Add(delete_count, replaced_file_size, [&]() {
				delete_file = FlushFileDeletions(context, transaction, snapshot, table_info, entry.first, file_info,
				                                 [&](const string &path) { tasks.AddFile(path); });
			});
		}
	}
	tasks.Finish();

	// Register the delete files
	for (auto &table_info : table_deletes) {
		if (table_info->delete_files.empty()) {
			continue;
		}
		auto table_id = table_info->table.GetTableId();
		transaction.AddDeletes(context, table_id, std::move(table_info->delete_files));
		transaction.MarkInlinedFileDeletionsFlushed(table_id, snapshot.snapshot_id);
	}
}

//===--------------------------------------------------------------------===//
// Branch Flush
//===--------------------------------------------------------------------===//
//! A flush on a branch, marked or refused where a statement plans it and not where a listing binds a view over it
class DuckLakeLogicalBranchFlush : public LogicalExtensionOperator {
public:
	DuckLakeLogicalBranchFlush(DuckLakeCatalog &catalog, vector<reference<DuckLakeTableEntry>> tables_p, bool prepared,
	                           unique_ptr<LogicalOperator> child)
	    : catalog(catalog), tables(std::move(tables_p)), prepared(prepared) {
		children.push_back(std::move(child));
	}

	DuckLakeCatalog &catalog;
	vector<reference<DuckLakeTableEntry>> tables;
	bool prepared;

public:
	PhysicalOperator &CreatePlan(ClientContext &context, PhysicalPlanGenerator &planner) override {
		auto &transaction = DuckLakeTransaction::Get(context, catalog);
		// ahead of the first write, a transaction that flushes on a branch holds nothing else
		transaction.MarkBranchFlush(context, prepared);
		for (auto &table : tables) {
			FlushBranchInlinedFileDeletions(context, catalog, transaction, table.get());
		}
		transaction.VerifyAttachedBranchRow();
		return planner.CreatePlan(*children[0]);
	}

	vector<ColumnBinding> GetColumnBindings() override {
		return children[0]->GetColumnBindings();
	}

	void ResolveTypes() override {
		types = children[0]->types;
	}

	void Serialize(Serializer &serializer) const override {
		// a common table expression that is read twice is then computed once instead of copied
		throw NotImplementedException("The flush of a branch cannot be copied");
	}
};

//===--------------------------------------------------------------------===//
// Function
//===--------------------------------------------------------------------===//
static unique_ptr<LogicalOperator> FlushInlinedDataBind(ClientContext &context, TableFunctionBindInput &input,
                                                        TableIndex bind_index, vector<Identifier> &return_names) {
	auto &ducklake_catalog = DuckLakeBaseMetadataFunction::GetCatalog(context, input);
	DuckLakeTableFunctionUtil::VerifyMaintenanceWrite(context, ducklake_catalog);
	auto &transaction = DuckLakeTransaction::Get(context, ducklake_catalog);
	// a flush and a planned cherry pick share no statement, also where the flush finds no inlined table
	transaction.BindWithoutPick(context, "ducklake_flush_inlined_data");
	bool on_branch = ducklake_catalog.OnBranch();
	bool prepared = input.binder->GetBindingMode() == BindingMode::PREPARE;
	return_names.push_back("schema_name");
	return_names.push_back("table_name");
	return_names.push_back("rows_flushed");
	if (ducklake_catalog.IsREST()) {
		return BindRESTCompaction(input, bind_index, ducklake_catalog, RESTCompactionKind::FLUSH_INLINED_DATA,
		                          return_names, DuckLakeLogicalFlush::GetResultTypes());
	}

	auto schema = DuckLakeTableFunctionUtil::GetStringOption(input, "schema_name");
	auto table = DuckLakeTableFunctionUtil::GetStringOption(input, "table_name");
	vector<unique_ptr<LogicalOperator>> flushes;
	auto tables_in_scope = DuckLakeBaseMetadataFunction::GetTablesInScope(context, ducklake_catalog, schema, table);
	vector<reference<DuckLakeTableEntry>> tables;
	for (auto &table_ref : tables_in_scope) {
		auto &table_entry = table_ref.get();
		if (!ducklake_catalog.AutoCompactEnabled(table_entry)) {
			continue;
		}
		// the listing of a branch leaves out the local changes, a flush beside others is refused where it is planned
		auto inlined_tables = table_entry.GetInlinedDataTables(transaction, transaction.GetSnapshot(), !on_branch);
		for (auto &inlined_table : inlined_tables) {
			if (on_branch && inlined_table.branch_id != ducklake_catalog.AttachedBranchId()) {
				// the rows of a table another branch registered leave by a flush of that branch
				continue;
			}
			flushes.push_back(GenerateFlushCommand(context, ducklake_catalog, transaction, *input.binder,
			                                       table_entry.GetTableId(), inlined_table));
		}
		tables.push_back(table_entry);
	}
	// a listing binds a view over the flush for its columns while a planned cherry pick writes its delete files
	if (!transaction.QueryPlannedPick(context)) {
		FlushInlinedFileDeletions(context, ducklake_catalog, transaction, tables);
	}
	auto plan_flush = [&](unique_ptr<LogicalOperator> plan) -> unique_ptr<LogicalOperator> {
		if (!on_branch) {
			return plan;
		}
		return make_uniq<DuckLakeLogicalBranchFlush>(ducklake_catalog, std::move(tables), prepared, std::move(plan));
	};
	if (flushes.empty()) {
		// nothing to write - generate empty result
		auto return_types = DuckLakeLogicalFlush::GetResultTypes();
		auto bindings = LogicalOperator::GenerateColumnBindings(bind_index, return_types.size());
		return plan_flush(make_uniq<LogicalEmptyResult>(std::move(return_types), std::move(bindings)));
	}

	auto child = input.binder->UnionOperators(std::move(flushes), DuckLakeLogicalFlush::GetResultTypes().size());
	if (child->type == LogicalOperatorType::LOGICAL_UNION) {
		// the flushes are independent, so their pipelines may run concurrently
		child->Cast<LogicalSetOperation>().allow_out_of_order = true;
	}
	// We want to construct the query tree equivalent to the SQL query below.
	// That way we can return the number of rows that were flushed for each table
	//
	//   SELECT
	//     schema_name,
	//     table_name,
	//     SUM(rows_flushed) AS rows_flushed
	//   FROM (flush_1 UNION ALL flush_2 UNION ALL flush_3 UNION ALL ...) t
	//   GROUP BY schema_name, table_name
	//   HAVING rows_flushed > 0;

	// Resolve columns are: [0] schema_name (VARCHAR), [1] table_name (VARCHAR), [2] rows_flushed (BIGINT)
	child->ResolveOperatorTypes();
	auto child_bindings = child->GetColumnBindings();

	// Create GROUP BY expressions (schema_name, table_name)
	vector<unique_ptr<Expression>> groups;
	groups.push_back(make_uniq<BoundColumnRefExpression>(child->types[0], child_bindings[0]));
	groups.push_back(make_uniq<BoundColumnRefExpression>(child->types[1], child_bindings[1]));

	// Create SUM(rows_flushed) aggregate
	vector<unique_ptr<Expression>> sum_args;
	sum_args.push_back(make_uniq<BoundColumnRefExpression>(child->types[2], child_bindings[2]));
	auto sum_func = GetBuiltinAggregateFunction(context, "sum", {sum_args[0]->GetReturnType()});
	FunctionBinder function_binder(context);
	auto sum_aggregate = function_binder.BindAggregateFunction(std::move(sum_func), std::move(sum_args));

	// Create LogicalAggregate with GROUP BY schema_name, table_name and SUM(rows_flushed)
	auto group_index = input.binder->GenerateTableIndex();
	auto aggregate_index = input.binder->GenerateTableIndex();

	vector<unique_ptr<Expression>> aggregates;
	aggregates.push_back(std::move(sum_aggregate));

	auto aggregate = make_uniq<LogicalAggregate>(group_index, aggregate_index, std::move(aggregates));
	aggregate->groups = std::move(groups);
	aggregate->children.push_back(std::move(child));
	// Resolved columns are: [0] schema_name (VARCHAR), [1] table_name (VARCHAR), [2] SUM(rows_flushed) (HUGEINT)
	aggregate->ResolveOperatorTypes();

	// Create HAVING filter (SUM(rows_flushed) > 0)
	auto agg_bindings = aggregate->GetColumnBindings();
	unique_ptr<Expression> sum_col_ref = make_uniq<BoundColumnRefExpression>(aggregate->types[2], agg_bindings[2]);
	// Note: SUM(BIGINT) returns HUGEINT. We must use the its output type for the 0 constant
	unique_ptr<Expression> zero_const = make_uniq<BoundConstantExpression>(Value::Numeric(aggregate->types[2], 0));
	unique_ptr<Expression> filter_expr = BoundComparisonExpression::Create(
	    ExpressionType::COMPARE_GREATERTHAN, std::move(sum_col_ref), std::move(zero_const));

	auto filter = make_uniq<LogicalFilter>(std::move(filter_expr));
	filter->children.push_back(std::move(aggregate));

	// Need a projection to set the correct table index for column binding resolution
	return plan_flush(LogicalProjection::CreateIdentity(bind_index, std::move(filter)));
}

DuckLakeFlushInlinedDataFunction::DuckLakeFlushInlinedDataFunction()
    : TableFunction("ducklake_flush_inlined_data",
                    FunctionSignature().AddPositionalOnly("catalog", LogicalType::VARCHAR), nullptr, nullptr, nullptr) {
	GetSignature().WithTypedKwargs("options", [&](TypedKwargs &options) {
		options.Add("schema_name", LogicalType::VARCHAR).Add("table_name", LogicalType::VARCHAR);
	});
	bind_operator = FlushInlinedDataBind;
}

} // namespace duckdb
