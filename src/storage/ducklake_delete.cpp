#include "storage/ducklake_catalog.hpp"
#include "storage/ducklake_puffin.hpp"
#include "duckdb/common/algorithm.hpp"
#include "duckdb/common/encryption_state.hpp"
#include "duckdb/common/map.hpp"
#include "duckdb/execution/physical_plan_generator.hpp"
#include "duckdb/common/file_system.hpp"
#include "duckdb/common/file_open_flags.hpp"
#include "duckdb/planner/operator/logical_delete.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/common/multi_file/multi_file_function.hpp"
#include "duckdb/common/multi_file/multi_file_reader.hpp"
#include "duckdb/catalog/catalog_entry/copy_function_catalog_entry.hpp"
#include "duckdb/planner/operator/logical_dummy_scan.hpp"
#include "duckdb/planner/operator/logical_projection.hpp"
#include "storage/ducklake_scan.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/expression/bound_reference_expression.hpp"
#include "duckdb/planner/operator/logical_copy_to_file.hpp"
#include "duckdb/planner/operator/logical_filter.hpp"
#include "duckdb/planner/operator/logical_set_operation.hpp"
#include "duckdb/planner/operator/logical_empty_result.hpp"
#include "duckdb/planner/expression_iterator.hpp"
#include "duckdb/planner/filter/expression_filter.hpp"
#include "duckdb/common/types/uuid.hpp"
#include "duckdb/execution/operator/filter/physical_filter.hpp"
#include "duckdb/execution/operator/projection/physical_projection.hpp"
#include "storage/ducklake_delete.hpp"
#include "duckdb/execution/operator/persistent/physical_merge_into.hpp"
#include "storage/ducklake_table_entry.hpp"
#include "storage/ducklake_schema_entry.hpp"
#include "common/ducklake_data_file.hpp"
#include "storage/ducklake_multi_file_list.hpp"
#include "duckdb/parallel/thread_context.hpp"
#include "duckdb/execution/operator/scan/physical_table_scan.hpp"
#include "storage/ducklake_multi_file_reader.hpp"
#include "duckdb/common/types/column/column_data_collection.hpp"
#include "common/ducklake_util.hpp"

namespace duckdb {

template <typename InputType>
static DuckLakeDeleteFile WriteParquetDeleteFile(InputType &input) {
	constexpr bool with_snapshots = std::is_same<InputType, WriteDeleteFileWithSnapshotsInput>::value;
	auto &context = input.context;

	auto delete_file_uuid = "ducklake-" + input.transaction.GenerateUUID() + "-delete.parquet";
	string delete_file_path = DuckLakeUtil::JoinPath(input.fs, input.data_path, delete_file_uuid);
	if (input.on_create) {
		input.on_create(delete_file_path);
	}

	// generate the field ids to be written by the parquet writer
	// these field ids follow icebergs' ids and names for the delete files
	child_list_t<Value> values;
	values.emplace_back("file_path", Value::INTEGER(MultiFileReader::DELETE_FILE_PATH_FIELD_ID));
	values.emplace_back("pos", Value::INTEGER(MultiFileReader::DELETE_POS_FIELD_ID));
	if (with_snapshots) {
		// add the snapshot_id column to track when each deletion became valid
		values.emplace_back(DuckLakeInsert::SNAPSHOT_ID_COLUMN,
		                    Value::INTEGER(MultiFileReader::LAST_UPDATED_SEQUENCE_NUMBER_ID));
	}
	auto info =
	    DuckLakeInsert::GetParquetCopyInfo(delete_file_path, Value::STRUCT(std::move(values)), input.encryption_key);

	// get the actual copy function and bind it
	auto &copy_fun = DuckLakeFunctions::GetCopyFunction(context, "parquet");
	CopyFunctionBindInput bind_input(*info);

	vector<Identifier> names_to_write {"file_path", "pos"};
	vector<LogicalType> types_to_write {LogicalType::VARCHAR, LogicalType::BIGINT};
	if (with_snapshots) {
		names_to_write.push_back(DuckLakeInsert::SNAPSHOT_ID_COLUMN);
		types_to_write.push_back(LogicalType::BIGINT);
	}

	DuckLakeUtil::EnsureDirectoryExists(input.fs, input.data_path);

	cow_ptr<FunctionData> function_data =
	    copy_fun.function.copy_to_bind(context, bind_input, names_to_write, types_to_write);
	// the delete file columns never hold NULL, so they are written as required
	vector<BaseStatistics> not_null_stats;
	vector<optional_ptr<BaseStatistics>> column_stats;
	for (const auto &type : types_to_write) {
		not_null_stats.push_back(BaseStatistics::CreateEmpty(type));
		not_null_stats.back().SetHasNoNull();
	}
	for (auto &stats : not_null_stats) {
		column_stats.push_back(&stats);
	}
	CopyToPropagateStatsInput stats_input {context, function_data, column_stats};
	copy_fun.function.copy_to_propagate_statistics(stats_input);
	auto copy_global_state = copy_fun.function.copy_to_initialize_global(context, *function_data, delete_file_path);

	// set up stats to get them from function
	CopyFunctionFileStatistics stats;
	copy_fun.function.copy_to_get_written_statistics(context, *function_data, *copy_global_state, stats);

	ThreadContext thread_context(context);
	ExecutionContext execution_context(context, thread_context, nullptr);
	auto copy_local_state = copy_fun.function.copy_to_initialize_local(execution_context, *function_data);

	DataChunk write_chunk;
	write_chunk.Initialize(context, types_to_write);
	// the first vector is constant (the file name)
	Value filename_val(input.data_file_path);
	write_chunk.data[0].Reference(filename_val, count_t(STANDARD_VECTOR_SIZE));

	optional_idx begin_snapshot;
	idx_t row_count = 0;
	auto pos_data = FlatVector::GetDataMutable<int64_t>(write_chunk.data[1]);
	int64_t *snapshot_data = nullptr;
	if (with_snapshots) {
		snapshot_data = FlatVector::GetDataMutable<int64_t>(write_chunk.data[2]);
	}

	for (auto &entry : input.positions) {
		if constexpr (with_snapshots) {
			if (!begin_snapshot.IsValid() || entry.snapshot_id < begin_snapshot.GetIndex()) {
				begin_snapshot = entry.snapshot_id;
			}
			pos_data[row_count] = NumericCast<int64_t>(entry.position);
			snapshot_data[row_count] = NumericCast<int64_t>(entry.snapshot_id);
		} else {
			pos_data[row_count] = NumericCast<int64_t>(entry);
		}
		row_count++;
		if (row_count >= STANDARD_VECTOR_SIZE) {
			write_chunk.SetChildCardinality(row_count);
			copy_fun.function.copy_to_sink(execution_context, *function_data, *copy_global_state, *copy_local_state,
			                               write_chunk);
			row_count = 0;
		}
	}
	if (row_count > 0) {
		write_chunk.SetChildCardinality(row_count);
		copy_fun.function.copy_to_sink(execution_context, *function_data, *copy_global_state, *copy_local_state,
		                               write_chunk);
	}

	copy_fun.function.copy_to_combine(execution_context, *function_data, *copy_global_state, *copy_local_state);
	copy_fun.function.copy_to_finalize(context, *function_data, *copy_global_state);

	// add to the written files
	DuckLakeDeleteFile delete_file;
	delete_file.data_file_path = input.data_file_path;
	delete_file.file_name = delete_file_path;
	delete_file.format = DeleteFileFormat::PARQUET;
	delete_file.delete_count = stats.row_count;
	delete_file.file_size_bytes = stats.file_size_bytes;
	delete_file.footer_size = stats.footer_size_bytes.GetValue<idx_t>();
	auto rg_entry = stats.extra_info.find("row_group_count");
	if (rg_entry != stats.extra_info.end() && !rg_entry->second.IsNull()) {
		delete_file.row_group_count = rg_entry->second.GetValue<idx_t>();
	}
	delete_file.encryption_key = input.encryption_key;
	delete_file.source = input.source;
	if (with_snapshots) {
		delete_file.begin_snapshot = begin_snapshot;
	}
	return delete_file;
}

template <typename InputType>
static DuckLakeDeleteFile WritePuffinDeleteFile(InputType &input,
                                                const vector<DuckLakePuffinWriter::BlobInput> &blobs) {
	auto delete_file_uuid = "ducklake-" + input.transaction.GenerateUUID() + "-delete.puffin";
	string delete_file_path = DuckLakeUtil::JoinPath(input.fs, input.data_path, delete_file_uuid);
	if (input.on_create) {
		input.on_create(delete_file_path);
	}

	DuckLakeUtil::EnsureDirectoryExists(input.fs, input.data_path);
	auto result = DuckLakePuffinWriter::Write(input.fs, delete_file_path, input.data_file_path, blobs);

	DuckLakeDeleteFile delete_file;
	delete_file.data_file_path = input.data_file_path;
	delete_file.file_name = delete_file_path;
	delete_file.format = DeleteFileFormat::PUFFIN;
	delete_file.delete_count = result.delete_count;
	delete_file.file_size_bytes = result.file_size_bytes;
	delete_file.footer_size = result.footer_size;
	// puffin files are written in plaintext
	delete_file.encryption_key = input.encryption_key;
	delete_file.source = input.source;
	return delete_file;
}

DuckLakeDeleteFile DuckLakeDeleteFileWriter::Write(WriteDeleteFileInput &input, bool use_deletion_vectors) {
	if (!use_deletion_vectors) {
		return WriteParquetDeleteFile(input);
	}
	// single blob - its snapshot is the metadata begin_snapshot assigned at commit
	vector<DuckLakePuffinWriter::BlobInput> blobs;
	DuckLakePuffinWriter::BlobInput blob;
	blob.positions = &input.positions;
	blobs.push_back(blob);
	return WritePuffinDeleteFile(input, blobs);
}

DuckLakeDeleteFile DuckLakeDeleteFileWriter::Write(WriteDeleteFileWithSnapshotsInput &input,
                                                   bool use_deletion_vectors) {
	if (!use_deletion_vectors) {
		return WriteParquetDeleteFile(input);
	}
	// group positions into per-snapshot deltas
	map<idx_t, set<idx_t>> deltas;
	for (auto &entry : input.positions) {
		deltas[NumericCast<idx_t>(entry.snapshot_id)].insert(NumericCast<idx_t>(entry.position));
	}
	if (deltas.size() > 1 && !input.transaction.GetCatalog().SupportsV1_1Metadata()) {
		// DuckLake 1.0 reads one deletion vector per file, so the snapshots go into a parquet delete file
		return WriteParquetDeleteFile(input);
	}
	// one cumulative deletion vector per snapshot
	vector<set<idx_t>> cumulative;
	cumulative.reserve(deltas.size());
	set<idx_t> running;
	for (auto &entry : deltas) {
		running.insert(entry.second.begin(), entry.second.end());
		cumulative.push_back(running);
	}
	// snapshot ids are pre-commit values, matching the parquet writer
	vector<DuckLakePuffinWriter::BlobInput> blobs;
	idx_t blob_idx = 0;
	for (auto &entry : deltas) {
		DuckLakePuffinWriter::BlobInput blob;
		blob.snapshot_id = entry.first;
		blob.positions = &cumulative[blob_idx++];
		blobs.push_back(blob);
	}
	auto delete_file = WritePuffinDeleteFile(input, blobs);
	if (!deltas.empty()) {
		delete_file.begin_snapshot = deltas.begin()->first;
	}
	return delete_file;
}

void DuckLakeDeleteFileWriter::SetCommitSnapshot(ClientContext &context, DuckLakeTransaction &transaction,
                                                 DuckLakeDeleteFile &delete_file, idx_t commit_snapshot) {
	// earlier deletes are dated to snapshots before the transaction started
	auto new_delete_snapshot = delete_file.max_snapshot.GetIndex();
	if (new_delete_snapshot == commit_snapshot) {
		return;
	}
	auto deletes = DuckLakeDeleteFilter::ScanDeleteFile(context, DuckLakeMultiFileList::GetDeleteData(delete_file),
	                                                    optional_idx(), optional_idx());
	for (auto &snapshot_id : deletes.snapshot_ids) {
		if (snapshot_id == new_delete_snapshot) {
			snapshot_id = commit_snapshot;
		}
	}
	auto &fs = FileSystem::GetFileSystem(context);
	auto &file_name = delete_file.file_name;
	WriteDeleteFileWithSnapshotsInput input {context,
	                                         transaction,
	                                         fs,
	                                         StringUtil::GetFilePath(file_name),
	                                         delete_file.encryption_key,
	                                         delete_file.data_file_path,
	                                         {},
	                                         delete_file.source};
	MergeDeletesWithSnapshots(deletes, 0, input.positions);
	auto written_file = Write(input, delete_file.format == DeleteFileFormat::PUFFIN);
	fs.TryRemoveFile(file_name);

	written_file.data_file_id = delete_file.data_file_id;
	written_file.overwrites_existing_delete = delete_file.overwrites_existing_delete;
	written_file.overwritten_delete_file = delete_file.overwritten_delete_file;
	written_file.max_snapshot = commit_snapshot;
	delete_file = std::move(written_file);
}

DuckLakeDeleteFile DuckLakeDeleteFileWriter::MoveSnapshots(ClientContext &context, DuckLakeTransaction &transaction,
                                                           const DuckLakeMergedDeleteFile &delete_file, idx_t fork,
                                                           idx_t offset,
                                                           const std::function<void(const string &)> &on_create) {
	DuckLakeFileData committed_file;
	committed_file.path = delete_file.path;
	committed_file.encryption_key = delete_file.encryption_key;
	committed_file.file_size_bytes = delete_file.file_size_bytes;
	committed_file.footer_size = delete_file.footer_size;
	committed_file.format = delete_file.format;
	auto deletes = DuckLakeDeleteFilter::ScanDeleteFile(context, committed_file, optional_idx(), optional_idx());
	auto &fs = FileSystem::GetFileSystem(context);
	if (deletes.snapshot_ids.empty()) {
		// the deletes of such a file are dated by its event alone
		if (!delete_file.data_file_moved) {
			return DuckLakeDeleteFile();
		}
		WriteDeleteFileInput undated_input {context,
		                                    transaction,
		                                    fs,
		                                    StringUtil::GetFilePath(delete_file.path),
		                                    delete_file.encryption_key,
		                                    delete_file.data_file_path,
		                                    {},
		                                    DeleteFileSource::REGULAR,
		                                    on_create};
		undated_input.positions.insert(deletes.deleted_rows.begin(), deletes.deleted_rows.end());
		auto undated_file = Write(undated_input, delete_file.format == DeleteFileFormat::PUFFIN);
		undated_file.data_file_id = delete_file.data_file_id;
		return undated_file;
	}
	for (auto &snapshot_id : deletes.snapshot_ids) {
		if (snapshot_id > fork) {
			snapshot_id += offset;
		}
	}
	WriteDeleteFileWithSnapshotsInput input {context,
	                                         transaction,
	                                         fs,
	                                         StringUtil::GetFilePath(delete_file.path),
	                                         delete_file.encryption_key,
	                                         delete_file.data_file_path,
	                                         {},
	                                         DeleteFileSource::REGULAR,
	                                         on_create};
	MergeDeletesWithSnapshots(deletes, 0, input.positions);
	auto max_snapshot = MaxSnapshotId(input.positions);
	auto written_file = Write(input, delete_file.format == DeleteFileFormat::PUFFIN);
	written_file.data_file_id = delete_file.data_file_id;
	written_file.max_snapshot = max_snapshot;
	return written_file;
}

//===--------------------------------------------------------------------===//
// DuckLakeDelete
//===--------------------------------------------------------------------===//
DuckLakeDelete::DuckLakeDelete(PhysicalPlan &physical_plan, DuckLakeTableEntry &table, PhysicalOperator &child,
                               shared_ptr<DuckLakeDeleteMap> delete_map_p, vector<idx_t> row_id_indexes_p,
                               string encryption_key_p, bool allow_duplicates)
    : PhysicalOperator(physical_plan, PhysicalOperatorType::EXTENSION, {LogicalType::BIGINT}, 1), table(table),
      delete_map(std::move(delete_map_p)), row_id_indexes(std::move(row_id_indexes_p)),
      encryption_key(std::move(encryption_key_p)), allow_duplicates(allow_duplicates) {
	children.push_back(child);
}

static bool TryDropDataFile(ClientContext &context, DuckLakeTransaction &transaction, TableIndex table_id,
                            DataFileIndex data_file_id, const DuckLakeFileListExtendedEntry &data_file_info) {
	if (!data_file_id.IsValid()) {
		auto drop_result = transaction.TryDropTransactionLocalFile(context, table_id, data_file_info.file.path);
		if (drop_result == LocalFileDropResult::NOT_FOUND) {
			throw InternalException("Failed to find matching transaction-local file for TryDropTransactionLocalFile");
		}
		return drop_result == LocalFileDropResult::DROPPED;
	}
	transaction.DropFile(table_id, data_file_id, data_file_info.file.path, data_file_info.row_count,
	                     data_file_info.file.file_size_bytes);
	return true;
}

class DuckLakeMetadataDeleteGlobalState : public GlobalSourceState {
public:
	mutex lock;
	bool finished = false;
};

class DuckLakeMetadataDelete : public PhysicalOperator {
public:
	DuckLakeMetadataDelete(PhysicalPlan &physical_plan, DuckLakeTableEntry &table,
	                       vector<DuckLakeFileListExtendedEntry> files)
	    : PhysicalOperator(physical_plan, PhysicalOperatorType::EXTENSION, {LogicalType::BIGINT}, 1), table(table),
	      files(std::move(files)) {
	}

	DuckLakeTableEntry &table;
	vector<DuckLakeFileListExtendedEntry> files;

public:
	bool IsSource() const override {
		return true;
	}

	unique_ptr<GlobalSourceState> GetGlobalSourceState(ClientContext &context) const override {
		return make_uniq<DuckLakeMetadataDeleteGlobalState>();
	}

	SourceResultType GetDataInternal(ExecutionContext &context, DataChunk &chunk,
	                                 OperatorSourceInput &input) const override {
		auto &state = input.global_state.Cast<DuckLakeMetadataDeleteGlobalState>();
		lock_guard<mutex> guard(state.lock);
		if (state.finished) {
			return SourceResultType::FINISHED;
		}

		auto &transaction = DuckLakeTransaction::Get(context.client, table.catalog);
		transaction.MarkDeleteAttempted(table.GetTableId());
		idx_t count = 0;
		for (auto &file : files) {
			if (file.data_type != DuckLakeDataType::DATA_FILE) {
				throw InternalException("DuckLakeMetadataDelete can only drop data files");
			}
			count += file.row_count;
			if (!TryDropDataFile(context.client, transaction, table.GetTableId(), file.file_id, file)) {
				throw InternalException("DuckLakeMetadataDelete cannot drop a file with historical rows");
			}
		}

		chunk.SetChildCardinality(1);
		chunk.data[0].SetValue(0, Value::BIGINT(NumericCast<int64_t>(count)));
		state.finished = true;
		return SourceResultType::HAVE_MORE_OUTPUT;
	}

	string GetName() const override {
		return "DUCKLAKE_METADATA_DELETE";
	}

	InsertionOrderPreservingMap<string> ParamsToString() const override {
		InsertionOrderPreservingMap<string> result;
		result["Table Name"] = table.name.GetIdentifierName();
		result["Files"] = std::to_string(files.size());
		return result;
	}
};

//===--------------------------------------------------------------------===//
// States
//===--------------------------------------------------------------------===//
class DuckLakeDeleteLocalState : public LocalSinkState {
public:
	optional_idx current_file_index;
	vector<idx_t> file_row_numbers;
	unordered_map<idx_t, string> filenames;
};

class DuckLakeDeleteGlobalState : public GlobalSinkState {
public:
	mutex lock;
	unordered_map<string, DuckLakeDeleteFile> written_files;
	idx_t total_deleted_count = 0;
	unordered_map<uint64_t, unique_ptr<ColumnDataCollection>> deleted_rows;
	unordered_map<idx_t, string> filenames;

	void Flush(ClientContext &context, DuckLakeDeleteLocalState &local_state) {
		auto &local_entry = local_state.file_row_numbers;
		if (local_entry.empty()) {
			return;
		}
		lock_guard<mutex> guard(lock);
		auto deleted_row_idx = local_state.current_file_index.GetIndex();
		auto global_entry = deleted_rows.find(deleted_row_idx);
		vector<LogicalType> row_id_types {LogicalType::UBIGINT};

		optional_ptr<ColumnDataCollection> deleted_row_collection;
		if (global_entry == deleted_rows.end()) {
			auto collection = make_uniq<ColumnDataCollection>(context, row_id_types);
			deleted_row_collection = collection.get();
			deleted_rows[deleted_row_idx] = std::move(collection);
		} else {
			deleted_row_collection = global_entry->second.get();
		}
		ColumnDataAppendState append_state;
		deleted_row_collection->InitializeAppend(append_state);
		DataChunk file_row_id_chunk;
		file_row_id_chunk.InitializeEmpty(row_id_types);
		for (idx_t offset = 0; offset < local_entry.size(); offset += STANDARD_VECTOR_SIZE) {
			auto count = MinValue<idx_t>(STANDARD_VECTOR_SIZE, local_entry.size() - offset);
			file_row_id_chunk.data[0].Reference(
			    Vector(LogicalType::UBIGINT, data_ptr_cast(local_entry.data() + offset), count));
			file_row_id_chunk.SetChildCardinality(count);
			deleted_row_collection->Append(append_state, file_row_id_chunk);
		}
		local_entry.clear();
	}

	void FinalFlush(ClientContext &context, DuckLakeDeleteLocalState &local_state) {
		Flush(context, local_state);
		// flush the file names to the global state
		lock_guard<mutex> guard(lock);
		for (auto &entry : local_state.filenames) {
			filenames.emplace(entry.first, entry.second);
		}
	}
};

unique_ptr<GlobalSinkState> DuckLakeDelete::GetGlobalSinkState(ClientContext &context) const {
	return make_uniq<DuckLakeDeleteGlobalState>();
}

unique_ptr<LocalSinkState> DuckLakeDelete::GetLocalSinkState(ExecutionContext &context) const {
	return make_uniq<DuckLakeDeleteLocalState>();
}

//===--------------------------------------------------------------------===//
// Sink
//===--------------------------------------------------------------------===//
SinkResultType DuckLakeDelete::Sink(ExecutionContext &context, DataChunk &chunk, OperatorSinkInput &input) const {
	auto &global_state = input.global_state.Cast<DuckLakeDeleteGlobalState>();
	auto &local_state = input.local_state.Cast<DuckLakeDeleteLocalState>();

	auto file_names = chunk.data[row_id_indexes[0]].Values<string_t>();
	auto file_indexes = chunk.data[row_id_indexes[1]].Values<uint64_t>();
	auto file_row_numbers = chunk.data[row_id_indexes[2]].Values<int64_t>();
	for (idx_t i = 0; i < chunk.size(); i++) {
		auto file_index_entry = file_indexes[i];
		if (!file_index_entry.IsValid()) {
			throw InternalException("File index cannot be NULL!");
		}
		auto file_index = file_index_entry.GetValue();
		if (!local_state.current_file_index.IsValid() || file_index != local_state.current_file_index.GetIndex()) {
			// file has changed - flush
			global_state.Flush(context.client, local_state);
			local_state.current_file_index = file_index;
			// insert the file name for the file if it has not yet been inserted
			auto entry = local_state.filenames.find(file_index);
			if (entry == local_state.filenames.end()) {
				auto file_name = file_names[i];
				if (!file_name.IsValid()) {
					throw InternalException("Filename cannot be NULL!");
				}
				auto file_path = file_name.GetValue().GetString();
				auto &catalog = table.catalog.Cast<DuckLakeCatalog>();
				// a branch cannot end an inlined row yet, the statement fails before it writes a delete file
				if (catalog.OnBranch() &&
				    delete_map->GetExtendedFileInfo(file_path).data_type == DuckLakeDataType::INLINED_DATA) {
					catalog.ThrowUnsupportedOnBranch(
					    "deleting or updating inlined rows",
					    "flush them with ducklake_flush_inlined_data on an attach of main while main has the table");
				}
				local_state.filenames.emplace(file_index, std::move(file_path));
			}
		}
		local_state.file_row_numbers.push_back(file_row_numbers.GetValueUnsafe(i));
	}
	return SinkResultType::NEED_MORE_INPUT;
}

//===--------------------------------------------------------------------===//
// Combine
//===--------------------------------------------------------------------===//
SinkCombineResultType DuckLakeDelete::Combine(ExecutionContext &context, OperatorSinkCombineInput &input) const {
	auto &global_state = input.global_state.Cast<DuckLakeDeleteGlobalState>();
	auto &local_state = input.local_state.Cast<DuckLakeDeleteLocalState>();
	global_state.FinalFlush(context.client, local_state);
	return SinkCombineResultType::FINISHED;
}

//===--------------------------------------------------------------------===//
// Finalize
//===--------------------------------------------------------------------===//
bool DuckLakeDelete::TryDropFullyDeletedFile(ClientContext &context, DuckLakeTransaction &transaction,
                                             const DuckLakeDeleteFile &delete_file,
                                             const DuckLakeFileListExtendedEntry &data_file_info,
                                             idx_t delete_count) const {
	if (delete_count != data_file_info.row_count) {
		return false;
	}
	return TryDropDataFile(context, transaction, table.GetTableId(), delete_file.data_file_id, data_file_info);
}

//! Writes the delete file of a data file of the table, which takes over the pending state of delete_file
template <class POSITION>
static DuckLakeDeleteFile WriteTableDeleteFile(const DuckLakeDelete &op, ClientContext &context,
                                               DuckLakeTransaction &transaction, const string &filename,
                                               const set<POSITION> &positions, const DuckLakeDeleteFile &delete_file) {
	WriteDeleteFileInputBase<POSITION> input {
	    context,  transaction, FileSystem::GetFileSystem(context), op.table.DataPath(), op.encryption_key,
	    filename, positions,   DeleteFileSource::REGULAR};
	auto &catalog = op.table.catalog.Cast<DuckLakeCatalog>();
	auto written_file = DuckLakeDeleteFileWriter::Write(input, catalog.WriteDeletionVectors(op.table));
	written_file.data_file_id = delete_file.data_file_id;
	written_file.overwrites_existing_delete = delete_file.overwrites_existing_delete;
	return written_file;
}

void DuckLakeDelete::FlushDeleteWithSnapshots(DuckLakeTransaction &transaction, ClientContext &context,
                                              DuckLakeDeleteGlobalState &global_state, const string &filename,
                                              const DuckLakeFileListExtendedEntry &data_file_info,
                                              optional_ptr<DuckLakeDeleteData> existing_delete_data,
                                              const DuckLakeScannedDeletes &scanned_deletes,
                                              const set<idx_t> &sorted_deletes, DuckLakeDeleteFile &delete_file) const {
	// new deletes are dated to the expected commit snapshot, the commit rewrites the file if it differs
	const auto current_snapshot = transaction.GetSnapshot();
	const idx_t new_delete_snapshot = current_snapshot.snapshot_id + 1;
	auto &catalog = table.catalog.Cast<DuckLakeCatalog>();
	auto &committed_delete_file = scanned_deletes.delete_file;

	set<PositionWithSnapshot> sorted_deletes_with_snapshots;
	if (existing_delete_data) {
		// add existing deletes with their snapshot IDs
		idx_t fallback_snapshot = 0;
		if (!existing_delete_data->HasEmbeddedSnapshots()) {
			if (!catalog.OnBranch()) {
				fallback_snapshot = data_file_info.delete_file_begin_snapshot.GetIndex();
			} else if (committed_delete_file.delete_file_id.IsValid()) {
				fallback_snapshot = committed_delete_file.begin_snapshot.GetIndex();
			} else {
				// the undated delete file of the transaction holds deletes of the transaction alone
				fallback_snapshot = new_delete_snapshot;
			}
		}
		MergeDeletesWithSnapshots(*existing_delete_data, fallback_snapshot, sorted_deletes_with_snapshots);
	}
	// the delete file of a branch also names what its ancestors deleted inlined, a flush removes those rows
	for (auto &inlined_deletion : scanned_deletes.inherited_inlined_deletions) {
		PositionWithSnapshot pos_with_snap;
		pos_with_snap.position = static_cast<int64_t>(inlined_deletion.first);
		pos_with_snap.snapshot_id = static_cast<int64_t>(inlined_deletion.second);
		sorted_deletes_with_snapshots.insert(pos_with_snap);
	}

	// add new deletes with the commit snapshot
	for (auto &pos : sorted_deletes) {
		PositionWithSnapshot pos_with_snap;
		pos_with_snap.position = static_cast<int64_t>(pos);
		pos_with_snap.snapshot_id = static_cast<int64_t>(new_delete_snapshot);
		sorted_deletes_with_snapshots.insert(pos_with_snap);
	}

	// clear the deletes from the map
	delete_map->ClearDeletes(filename);

	// set the delete file as overwriting existing deletes
	delete_file.overwrites_existing_delete = true;

	if (TryDropFullyDeletedFile(context, transaction, delete_file, data_file_info,
	                            sorted_deletes_with_snapshots.size())) {
		return;
	}

	auto written_file =
	    WriteTableDeleteFile(*this, context, transaction, filename, sorted_deletes_with_snapshots, delete_file);
	// track the old delete file for deletion from metadata
	if (!catalog.OnBranch()) {
		written_file.overwritten_delete_file.delete_file_id = data_file_info.delete_file_id;
		written_file.overwritten_delete_file.path = data_file_info.delete_file.path;
	} else if (committed_delete_file.branch_id == catalog.AttachedBranchId()) {
		// a branch replaces a delete file of its own alone, the file of an ancestor stays as it is
		written_file.overwritten_delete_file = committed_delete_file;
	}

	written_file.max_snapshot = MaxSnapshotId(sorted_deletes_with_snapshots);

	global_state.written_files.emplace(filename, std::move(written_file));
}

void DuckLakeDelete::FlushDelete(DuckLakeTransaction &transaction, ClientContext &context,
                                 DuckLakeDeleteGlobalState &global_state, const string &filename,
                                 ColumnDataCollection &deleted_rows) const {
	// find the matching data file for the deletion
	auto data_file_info = delete_map->GetExtendedFileInfo(filename);

	// sort and duplicate eliminate the deletes
	set<idx_t> sorted_deletes;
	for (auto &chunk : deleted_rows.Chunks()) {
		auto row_data = FlatVector::GetData<uint64_t>(chunk.data[0]);
		for (idx_t r = 0; r < chunk.size(); r++) {
			sorted_deletes.insert(row_data[r]);
		}
	}
	if (sorted_deletes.size() != deleted_rows.Count() && !allow_duplicates) {
		// LCOV_EXCL_START
		throw NotImplementedException("The same row was updated multiple times - this is not (yet) supported in "
		                              "DuckLake. Eliminate duplicate matches prior to running the UPDATE");
		// LCOV_EXCL_STOP
	}
	global_state.total_deleted_count += sorted_deletes.size();

	if (data_file_info.data_type == DuckLakeDataType::TRANSACTION_LOCAL_INLINED_DATA) {
		// deletes from transaction-local inlined data are directly deleted from the inlined data
		transaction.DeleteFromLocalInlinedData(context, table, std::move(sorted_deletes));
		return;
	}
	if (data_file_info.data_type == DuckLakeDataType::INLINED_DATA) {
		// deletes from inlined data are not written to a file but pushed directly into the metadata manager
		transaction.AddNewInlinedDeletes(table.GetTableId(), Identifier(data_file_info.file.path),
		                                 std::move(sorted_deletes));
		return;
	}
	DuckLakeDeleteFile delete_file;
	delete_file.data_file_path = filename;
	delete_file.data_file_id = data_file_info.file_id;
	// check if the file already has deletes
	auto existing_delete_data = delete_map->GetDeleteData(filename);
	auto &catalog = table.catalog.Cast<DuckLakeCatalog>();
	// a branch takes the committed delete file and the inlined deletions of its ancestors from what the scan read
	DuckLakeScannedDeletes scanned_deletes;
	if (catalog.OnBranch()) {
		scanned_deletes = delete_map->GetScannedDeletes(filename);
	}
	bool copies_committed_deletes =
	    scanned_deletes.delete_file.delete_file_id.IsValid() || !scanned_deletes.inherited_inlined_deletions.empty();

	if (!existing_delete_data && !copies_committed_deletes &&
	    TryDropFullyDeletedFile(context, transaction, delete_file, data_file_info, sorted_deletes.size())) {
		return;
	}

	// check if we should use inlined file deletions instead of creating a delete file
	if (data_file_info.file_id.IsValid()) {
		auto threshold = catalog.DataInliningRowLimit(context, table);
		if (threshold > 0 && sorted_deletes.size() <= threshold) {
			// use inlined file deletions
			if (catalog.CheckInlinedDeletionTableCache(table.GetTableId(), transaction.GetSnapshot()) !=
			    InlinedDeletionCacheResult::EXISTS) {
				// this commit may create the inlined-delete table - take the client-side path
				transaction.SetRequiresNewInlinedTable(true);
			}
			transaction.AddNewInlinedFileDeletes(table.GetTableId(), data_file_info.file_id.index,
			                                     std::move(sorted_deletes));
			return;
		}
	}

	bool write_with_snapshots = existing_delete_data && existing_delete_data->HasEmbeddedSnapshots();
	if (catalog.OnBranch()) {
		// the entry of the data file is of an earlier listing than the scan the deletes were copied from
		write_with_snapshots = write_with_snapshots || copies_committed_deletes;
	} else if (existing_delete_data) {
		write_with_snapshots = write_with_snapshots || data_file_info.delete_file_id.IsValid() ||
		                       data_file_info.delete_file_begin_snapshot.IsValid();
	}
	if (write_with_snapshots) {
		FlushDeleteWithSnapshots(transaction, context, global_state, filename, data_file_info, existing_delete_data,
		                         scanned_deletes, sorted_deletes, delete_file);
		return;
	}
	if (existing_delete_data) {
		// transaction-local deletes without metadata
		auto &existing_deletes = existing_delete_data->deleted_rows;
		sorted_deletes.insert(existing_deletes.begin(), existing_deletes.end());

		// clear the deletes
		delete_map->ClearDeletes(filename);

		// set the delete file as overwriting existing deletes
		delete_file.overwrites_existing_delete = true;
	}
	if (TryDropFullyDeletedFile(context, transaction, delete_file, data_file_info, sorted_deletes.size())) {
		return;
	}

	auto written_file = WriteTableDeleteFile(*this, context, transaction, filename, sorted_deletes, delete_file);
	global_state.written_files.emplace(filename, std::move(written_file));
}

SinkFinalizeType DuckLakeDelete::Finalize(Pipeline &pipeline, Event &event, ClientContext &context,
                                          OperatorSinkFinalizeInput &input) const {
	auto &global_state = input.global_state.Cast<DuckLakeDeleteGlobalState>();
	auto &transaction = DuckLakeTransaction::Get(context, table.catalog);
	transaction.MarkDeleteAttempted(table.GetTableId());
	if (global_state.deleted_rows.empty()) {
		return SinkFinalizeType::READY;
	}

	// write out the delete rows
	for (auto &entry : global_state.deleted_rows) {
		auto filename_entry = global_state.filenames.find(entry.first);
		if (filename_entry == global_state.filenames.end()) {
			throw InternalException("Filename not found for file index");
		}
		FlushDelete(transaction, context, global_state, filename_entry->second, *entry.second);
	}
	vector<DuckLakeDeleteFile> delete_files;
	for (auto &entry : global_state.written_files) {
		auto &data_file_path = entry.first;
		auto delete_file = std::move(entry.second);
		if (delete_file.data_file_id.IsValid()) {
			// deleting from a committed file - add to delete files directly
			delete_files.push_back(std::move(delete_file));
		} else {
			// deleting from a transaction local file - find the file we are deleting from
			delete_file.overwrites_existing_delete = false;
			transaction.TransactionLocalDelete(context, table.GetTableId(), data_file_path, std::move(delete_file));
		}
	}
	transaction.AddDeletes(context, table.GetTableId(), std::move(delete_files));
	return SinkFinalizeType::READY;
}

//===--------------------------------------------------------------------===//
// GetData
//===--------------------------------------------------------------------===//
SourceResultType DuckLakeDelete::GetDataInternal(ExecutionContext &context, DataChunk &chunk,
                                                 OperatorSourceInput &input) const {
	auto &global_state = sink_state->Cast<DuckLakeDeleteGlobalState>();
	auto value = Value::BIGINT(NumericCast<int64_t>(global_state.total_deleted_count));
	chunk.data[0].Append(value);
	chunk.SetChildCardinality(1);
	return SourceResultType::FINISHED;
}

//===--------------------------------------------------------------------===//
// Helpers
//===--------------------------------------------------------------------===//
string DuckLakeDelete::GetName() const {
	return "DUCKLAKE_DELETE";
}

InsertionOrderPreservingMap<string> DuckLakeDelete::ParamsToString() const {
	InsertionOrderPreservingMap<string> result;
	result["Table Name"] = table.name.GetIdentifierName();
	return result;
}

DuckLakeFileListExtendedEntry DuckLakeDeleteMap::GetExtendedFileInfo(const string &filename) {
	lock_guard<mutex> guard(lock);
	auto delete_entry = file_map.find(filename);
	if (delete_entry == file_map.end() && !file_lists.empty()) {
		for (auto &file_list : file_lists) {
			for (auto &file_entry : file_list->Cast<DuckLakeMultiFileList>().GetFilesExtended()) {
				auto path = file_entry.file.path;
				file_map.emplace(std::move(path), std::move(file_entry));
			}
		}
		delete_entry = file_map.find(filename);
		if (delete_entry == file_map.end()) {
			throw TransactionException("Transaction conflict - attempting to delete from file \"%s\" - but another "
			                           "transaction has rewritten it",
			                           filename);
		}
	}
	if (delete_entry == file_map.end()) {
		throw InternalException("Could not find matching file for written delete file");
	}
	return delete_entry->second;
}

//! Whether the scan reads the current rows of the table, a MERGE can also read its source or an older version
static bool ScansCurrentRows(PhysicalTableScan &scan, DuckLakeTableEntry &table) {
	if (scan.function.GetName() != "ducklake_scan") {
		return false;
	}
	auto &read_info = scan.function.function_info->Cast<DuckLakeFunctionInfo>();
	return &read_info.table.ParentCatalog() == &table.ParentCatalog() && read_info.table_id == table.GetTableId() &&
	       read_info.scan_type == DuckLakeScanType::SCAN_TABLE && read_info.include_local_changes;
}

//! The scans of the current rows of the table that emit the row numbers of its files
static void FindDeleteSources(PhysicalOperator &plan, DuckLakeTableEntry &table,
                              vector<reference<PhysicalTableScan>> &result) {
	if (plan.type == PhysicalOperatorType::MERGE_ACTION_SOURCE) {
		// the rows of a merge action are pushed into the source by the merge into - look for the scan in the plan
		// that the merge into reads from
		auto &merge_input = plan.Cast<PhysicalMergeActionSource>().merge_input;
		if (merge_input) {
			FindDeleteSources(*merge_input, table, result);
		}
		return;
	}
	if (plan.type == PhysicalOperatorType::TABLE_SCAN) {
		auto &scan = plan.Cast<PhysicalTableScan>();
		if (!ScansCurrentRows(scan, table)) {
			return;
		}
		// does this emit the virtual columns?
		bool found = std::any_of(scan.column_ids.begin(), scan.column_ids.end(), [](const ColumnIndex &col) {
			return col.GetPrimaryIndex() == MultiFileReader::COLUMN_IDENTIFIER_FILE_ROW_NUMBER;
		});
		if (found) {
			result.push_back(scan);
		}
		return;
	}
	for (auto &child : plan.children) {
		FindDeleteSources(child.get(), table, result);
	}
}

static bool IsRootOptionalTableFilter(const TableFilter &filter) {
	if (filter.filter_type == TableFilterType::LEGACY_OPTIONAL_FILTER) {
		return true;
	}
	return filter.filter_type == TableFilterType::EXPRESSION_FILTER && ExpressionFilter::IsRootOptionalFilter(filter);
}

static unique_ptr<Expression> MetadataFieldReference(DuckLakeTableEntry &table, PhysicalTableScan &scan,
                                                     idx_t column_index) {
	if (column_index >= scan.column_ids.size()) {
		return nullptr;
	}
	auto &column_id = scan.column_ids[column_index];
	if (column_id.IsVirtualColumn() || column_id.HasChildren()) {
		return nullptr;
	}
	auto &field = table.GetFieldId(PhysicalIndex(column_id.GetPrimaryIndex()));
	return make_uniq<BoundReferenceExpression>(field.Type(), field.GetFieldIndex().index);
}

static bool NormalizeMetadataReferences(DuckLakeTableEntry &table, PhysicalTableScan &scan,
                                        unique_ptr<Expression> &expr) {
	if (expr->GetExpressionClass() == ExpressionClass::BOUND_REF) {
		auto index = expr->Cast<BoundReferenceExpression>().Index();
		if (!scan.projection_ids.empty()) {
			if (index >= scan.projection_ids.size()) {
				return false;
			}
			index = scan.projection_ids[index];
		}
		auto reference = MetadataFieldReference(table, scan, index);
		if (!reference) {
			return false;
		}
		expr = std::move(reference);
		return true;
	}
	if (expr->GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF) {
		return false;
	}
	bool success = true;
	ExpressionIterator::EnumerateChildren(*expr, [&](unique_ptr<Expression> &child) {
		if (success && !NormalizeMetadataReferences(table, scan, child)) {
			success = false;
		}
	});
	return success;
}

static bool AddMetadataTableFilter(const TableFilter &filter, unique_ptr<Expression> reference,
                                   vector<unique_ptr<Expression>> &filters) {
	if (IsRootOptionalTableFilter(filter)) {
		return true;
	}
	if (!reference) {
		return false;
	}
	// ToExpression substitutes a single column, so multi-column filters need their own reference mapping.
	if (filter.GetColumnIndexes().size() > 1) {
		return false;
	}
	filters.push_back(filter.ToExpression(*reference));
	return true;
}

static bool IsPassThroughProjection(PhysicalProjection &projection) {
	for (idx_t expr_idx = 0; expr_idx < projection.select_list.size(); expr_idx++) {
		auto &expr = projection.select_list[expr_idx];
		if (!expr || expr->GetExpressionClass() != ExpressionClass::BOUND_REF) {
			return false;
		}
		if (expr->Cast<BoundReferenceExpression>().Index() != expr_idx) {
			return false;
		}
	}
	return true;
}

static optional_ptr<PhysicalTableScan> FindMetadataDeleteSource(PhysicalOperator &plan,
                                                                vector<const Expression *> &filter_expressions) {
	if (plan.type == PhysicalOperatorType::TABLE_SCAN) {
		return plan.Cast<PhysicalTableScan>();
	}
	if (plan.type == PhysicalOperatorType::PROJECTION && plan.children.size() == 1) {
		auto &projection = plan.Cast<PhysicalProjection>();
		if (!IsPassThroughProjection(projection)) {
			return nullptr;
		}
		return FindMetadataDeleteSource(plan.children[0].get(), filter_expressions);
	}
	if (plan.type == PhysicalOperatorType::FILTER && plan.children.size() == 1) {
		auto scan = FindMetadataDeleteSource(plan.children[0].get(), filter_expressions);
		if (!scan) {
			return nullptr;
		}
		auto &filter = plan.Cast<PhysicalFilter>();
		if (!filter.expression) {
			return nullptr;
		}
		filter_expressions.push_back(filter.expression.get());
		return scan;
	}
	return nullptr;
}

static bool CollectMetadataDeleteFilters(DuckLakeTableEntry &table, PhysicalTableScan &scan,
                                         DuckLakeMultiFileList &file_list,
                                         const vector<const Expression *> &filter_expressions,
                                         vector<unique_ptr<Expression>> &filters) {
	if (scan.dynamic_filters && scan.dynamic_filters->HasFilters()) {
		return false;
	}
	for (auto filter : filter_expressions) {
		auto expression = filter->Copy();
		if (!NormalizeMetadataReferences(table, scan, expression)) {
			return false;
		}
		filters.push_back(std::move(expression));
	}
	auto filter_info = file_list.GetFilterInfo();
	if (filter_info) {
		for (auto &entry : filter_info->column_filters) {
			auto field = table.GetFieldId(FieldIndex(entry.first));
			if (!field || !entry.second.table_filter ||
			    !AddMetadataTableFilter(*entry.second.table_filter,
			                            make_uniq<BoundReferenceExpression>(field->Type(), entry.first), filters)) {
				return false;
			}
		}
	}
	if (scan.table_filters) {
		if (scan.table_filters->HasMultiColumnFilters()) {
			return false;
		}
		for (auto &entry : scan.table_filters->ColumnFilters()) {
			if (!AddMetadataTableFilter(entry.Filter(),
			                            MetadataFieldReference(table, scan, entry.GetIndex().GetIndex()), filters)) {
				return false;
			}
		}
	}
	return !filters.empty();
}

struct MetadataPartitionExpression {
	idx_t key_index;
	FieldIndex field_index;
	unique_ptr<Expression> expression;
};

static bool MetadataIdentityHasExactValues(const LogicalType &type) {
	switch (type.id()) {
	case LogicalTypeId::BOOLEAN:
	case LogicalTypeId::TINYINT:
	case LogicalTypeId::SMALLINT:
	case LogicalTypeId::INTEGER:
	case LogicalTypeId::BIGINT:
	case LogicalTypeId::HUGEINT:
	case LogicalTypeId::UTINYINT:
	case LogicalTypeId::USMALLINT:
	case LogicalTypeId::UINTEGER:
	case LogicalTypeId::UBIGINT:
	case LogicalTypeId::UHUGEINT:
	case LogicalTypeId::DECIMAL:
	case LogicalTypeId::DATE:
	case LogicalTypeId::TIME:
	case LogicalTypeId::TIMESTAMP_SEC:
	case LogicalTypeId::TIMESTAMP_MS:
	case LogicalTypeId::TIMESTAMP:
	case LogicalTypeId::TIMESTAMP_NS:
	case LogicalTypeId::UUID:
	case LogicalTypeId::BLOB:
		return true;
	case LogicalTypeId::VARCHAR:
		return StringType::GetCollation(type).empty();
	default:
		// Partition equality can group observably different values (signed zeros, intervals, nested values).
		return false;
	}
}

static vector<MetadataPartitionExpression> GetMetadataPartitionExpressions(ClientContext &context,
                                                                           DuckLakeTableEntry &table) {
	vector<MetadataPartitionExpression> result;
	for (auto &field : table.GetPartitionData()->fields) {
		auto field_id = table.GetFieldId(field.field_id);
		if (!field_id) {
			continue;
		}
		if (field.transform.type != DuckLakeTransformType::IDENTITY ||
		    !MetadataIdentityHasExactValues(field_id->Type())) {
			continue;
		}
		auto reference = make_uniq<BoundReferenceExpression>(field_id->Type(), field.field_id.index);
		auto expression = DuckLakePartitionUtils::ApplyPartitionTransform(context, std::move(reference), field);
		result.push_back({field.partition_key_index, field.field_id, std::move(expression)});
	}
	return result;
}

static bool GetFilePartitionValue(DuckLakeTableEntry &table, const DuckLakeFileListExtendedEntry &file,
                                  const MetadataPartitionExpression &partition, Value &partition_value) {
	auto partition_data = table.GetPartitionData();
	// Only values of the current partition_id count, since specs can reuse a partition_key_index.
	if (!partition_data || file.partition_id != partition_data->partition_id) {
		return false;
	}
	optional_ptr<const DuckLakeFilePartition> matching_partition;
	for (auto &file_partition : file.partition_values) {
		if (file_partition.partition_column_idx != partition.key_index) {
			continue;
		}
		if (matching_partition) {
			return false;
		}
		matching_partition = file_partition;
	}
	if (!matching_partition) {
		return false;
	}
	auto entry = file.column_min_max.find(partition.field_index.index);
	if (entry == file.column_min_max.end() || !entry->second.null_count.IsValid()) {
		return false;
	}
	auto &stats = entry->second;
	auto partition_type = partition_value.type();
	if (matching_partition->partition_value.IsNull()) {
		partition_value = Value(partition_type);
		return stats.null_count.GetIndex() == file.row_count;
	}
	if (stats.null_count.GetIndex() != 0 || !stats.has_min || !stats.has_max) {
		return false;
	}
	auto cast_value = matching_partition->partition_value.DefaultTryCastAs(partition_type, nullptr, true);
	if (!cast_value) {
		return false;
	}
	partition_value = std::move(*cast_value);
	// Compacted imports lose their mapping id but can retain an outdated partition value.
	if (partition_type.id() == LogicalTypeId::BLOB) {
		// Parquet stores BLOB statistics as hex rather than the escaped partition value.
		auto &bytes = StringValue::Get(partition_value);
		string hex(bytes.size() * 2, '\0');
		CryptoHash::ToHex(const_data_ptr_cast(bytes.data()), bytes.size(), &hex[0]);
		return StringUtil::CIEquals(stats.min, hex) && StringUtil::CIEquals(stats.max, hex);
	}
	auto min = TryCastStatsBound(stats.min, partition_type);
	auto max = TryCastStatsBound(stats.max, partition_type);
	return min && max && *min == partition_value && *max == partition_value;
}

enum class MetadataDeleteFileMatch { MATCH, NO_MATCH, UNKNOWN };

static bool ReplaceMetadataPartitionExpressions(DuckLakeTableEntry &table,
                                                const vector<MetadataPartitionExpression> &partitions,
                                                optional_ptr<const DuckLakeFileListExtendedEntry> file,
                                                unique_ptr<Expression> &expr, bool &has_partition) {
	for (auto &partition : partitions) {
		if (!expr->Equals(*partition.expression)) {
			continue;
		}
		Value value(partition.expression->GetReturnType());
		if (file && !GetFilePartitionValue(table, *file, partition, value)) {
			return false;
		}
		expr = make_uniq<BoundConstantExpression>(std::move(value));
		has_partition = true;
		return true;
	}
	if (expr->GetExpressionClass() == ExpressionClass::BOUND_REF ||
	    expr->GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF || expr->IsVolatile()) {
		return false;
	}
	bool success = true;
	ExpressionIterator::EnumerateChildren(*expr, [&](unique_ptr<Expression> &child) {
		if (success && !ReplaceMetadataPartitionExpressions(table, partitions, file, child, has_partition)) {
			success = false;
		}
	});
	return success;
}

static MetadataDeleteFileMatch GetMetadataDeleteFileMatch(ClientContext &context, DuckLakeTableEntry &table,
                                                          const vector<MetadataPartitionExpression> &partitions,
                                                          const vector<unique_ptr<Expression>> &filters,
                                                          const DuckLakeFileListExtendedEntry &file) {
	for (auto &filter : filters) {
		auto expression = filter->Copy();
		bool has_partition = false;
		Value result;
		if (!ReplaceMetadataPartitionExpressions(table, partitions, &file, expression, has_partition) ||
		    !ExpressionExecutor::TryEvaluateScalar(context, *expression, result) ||
		    result.type().id() != LogicalTypeId::BOOLEAN) {
			return MetadataDeleteFileMatch::UNKNOWN;
		}
		if (result.IsNull() || !result.GetValue<bool>()) {
			return MetadataDeleteFileMatch::NO_MATCH;
		}
	}
	return MetadataDeleteFileMatch::MATCH;
}

static bool CanUseMetadataDelete(ClientContext &context, DuckLakeTableEntry &table, PhysicalOperator &child_plan,
                                 unique_ptr<vector<DuckLakeFileListExtendedEntry>> &files) {
	// REST file lists do not include the partition statistics needed to prove whole-file matches.
	if (table.catalog.Cast<DuckLakeCatalog>().IsREST()) {
		return false;
	}
	vector<const Expression *> filter_expressions;
	auto scan = FindMetadataDeleteSource(child_plan, filter_expressions);
	if (!scan || !table.GetPartitionData()) {
		return false;
	}

	auto &bind_data = scan->bind_data->Cast<MultiFileBindData>();
	auto &file_list = bind_data.file_list->Cast<DuckLakeMultiFileList>();
	if (&file_list.GetTable().catalog != &table.catalog || file_list.GetTable().GetTableId() != table.GetTableId()) {
		return false;
	}
	vector<unique_ptr<Expression>> filters;
	if (!CollectMetadataDeleteFilters(table, *scan, file_list, filter_expressions, filters)) {
		return false;
	}
	auto partitions = GetMetadataPartitionExpressions(context, table);
	bool has_partition = false;
	for (auto &filter : filters) {
		auto expression = filter->Copy();
		if (!ReplaceMetadataPartitionExpressions(table, partitions, nullptr, expression, has_partition) ||
		    !expression->IsScalar() || !expression->IsFoldable()) {
			return false;
		}
	}
	if (!has_partition) {
		return false;
	}
	auto &transaction = DuckLakeTransaction::Get(context, table.catalog);
	if (transaction.HasLocalInlinedFileDeletes(table.GetTableId())) {
		return false;
	}
	if (!transaction.GetMetadataManager()
	         .GetInlinedDeletionTableName(table.GetTableId(), transaction.GetSnapshot())
	         .empty()) {
		return false;
	}

	vector<idx_t> stats_columns;
	for (auto &partition : partitions) {
		stats_columns.push_back(partition.field_index.index);
	}
	files = make_uniq<vector<DuckLakeFileListExtendedEntry>>(file_list.GetFilesExtended(true, stats_columns));
	vector<idx_t> matching_file_indexes;
	optional_idx inlined_row_count;
	for (idx_t file_idx = 0; file_idx < files->size(); file_idx++) {
		auto &file = (*files)[file_idx];
		if (file.data_type != DuckLakeDataType::DATA_FILE) {
			if (file.data_type == DuckLakeDataType::INLINED_DATA) {
				if (!inlined_row_count.IsValid()) {
					inlined_row_count = table.GetNetInlinedRowCount(transaction, transaction.GetSnapshot());
				}
				if (inlined_row_count.GetIndex() == 0) {
					continue;
				}
			} else if (file.data_type == DuckLakeDataType::TRANSACTION_LOCAL_INLINED_DATA && file.row_count == 0) {
				continue;
			}
			return false;
		}
		// Imported partition values can differ from the values read after a type change.
		if (file.mapping_id.IsValid()) {
			return false;
		}
		// Transaction-local flushes must keep rows from earlier snapshots.
		if (!file.file_id.IsValid() && file.max_partial_file_snapshot.IsValid()) {
			return false;
		}
		// Partial files only expose rows at or below the read snapshot, so row_count overstates the delete.
		if (file.max_partial_file_snapshot.IsValid() &&
		    file.max_partial_file_snapshot.GetIndex() > transaction.GetSnapshot().snapshot_id) {
			return false;
		}
		// Existing row-level deletes make the raw file row count different from the visible DELETE count.
		if (file.delete_file_id.IsValid() || !file.delete_file.path.empty()) {
			return false;
		}
		auto file_match = GetMetadataDeleteFileMatch(context, table, partitions, filters, file);
		if (file_match == MetadataDeleteFileMatch::UNKNOWN) {
			return false;
		}
		if (file_match == MetadataDeleteFileMatch::NO_MATCH) {
			continue;
		}
		matching_file_indexes.push_back(file_idx);
	}
	vector<DuckLakeFileListExtendedEntry> data_files;
	data_files.reserve(matching_file_indexes.size());
	for (auto file_idx : matching_file_indexes) {
		data_files.push_back(std::move((*files)[file_idx]));
	}
	*files = std::move(data_files);
	return true;
}

PhysicalOperator &DuckLakeDelete::PlanDelete(ClientContext &context, PhysicalPlanGenerator &planner,
                                             DuckLakeTableEntry &table, PhysicalOperator &child_plan,
                                             vector<idx_t> row_id_indexes, string encryption_key, bool allow_duplicates,
                                             bool allow_metadata_delete) {
	unique_ptr<vector<DuckLakeFileListExtendedEntry>> extended_files;
	if (allow_metadata_delete && CanUseMetadataDelete(context, table, child_plan, extended_files)) {
		return planner.Make<DuckLakeMetadataDelete>(table, std::move(*extended_files));
	}

	vector<reference<PhysicalTableScan>> delete_sources;
	FindDeleteSources(child_plan, table, delete_sources);
	auto delete_map = make_shared_ptr<DuckLakeDeleteMap>();
	for (auto &delete_source : delete_sources) {
		auto &bind_data = delete_source.get().bind_data->Cast<MultiFileBindData>();
		auto &reader = bind_data.multi_file_reader->Cast<DuckLakeMultiFileReader>();
		auto &file_list = bind_data.file_list->Cast<DuckLakeMultiFileList>();
		auto files =
		    extended_files && delete_sources.size() == 1 ? std::move(*extended_files) : file_list.GetFilesExtended();
		for (auto &file_entry : files) {
			delete_map->AddExtendedFileInfo(std::move(file_entry));
		}
		delete_map->file_lists.push_back(bind_data.file_list);
		reader.delete_map = delete_map;
	}
	return planner.Make<DuckLakeDelete>(table, child_plan, std::move(delete_map), std::move(row_id_indexes),
	                                    std::move(encryption_key), allow_duplicates);
}

PhysicalOperator &DuckLakeCatalog::PlanDelete(ClientContext &context, PhysicalPlanGenerator &planner, LogicalDelete &op,
                                              PhysicalOperator &child_plan) {
	if (op.return_chunk) {
		throw BinderException("RETURNING clause not yet supported for deletion of a DuckLake table");
	}
	auto encryption_key = GenerateEncryptionKey(context);
	vector<idx_t> row_id_indexes;
	for (idx_t i = 0; i < 3; i++) {
		auto &bound_ref = op.expressions[i + 1]->Cast<BoundReferenceExpression>();
		row_id_indexes.push_back(bound_ref.Index());
	}
	return DuckLakeDelete::PlanDelete(context, planner, op.table.Cast<DuckLakeTableEntry>(), child_plan,
	                                  std::move(row_id_indexes), std::move(encryption_key), true, true);
}

} // namespace duckdb
