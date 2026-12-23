#include "storage/ducklake_catalog.hpp"
#include "storage/ducklake_puffin.hpp"
#include "duckdb/common/algorithm.hpp"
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
#include "duckdb/common/types/uuid.hpp"
#include "storage/ducklake_delete.hpp"
#include "storage/ducklake_delete_file_tasks.hpp"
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

static void SetDeleteRow(idx_t position, idx_t row, int64_t *pos_data, int64_t *, optional_idx &) {
	pos_data[row] = NumericCast<int64_t>(position);
}

static void SetDeleteRow(const PositionWithSnapshot &entry, idx_t row, int64_t *pos_data, int64_t *snapshot_data,
                         optional_idx &begin_snapshot) {
	if (!begin_snapshot.IsValid() || entry.snapshot_id < begin_snapshot.GetIndex()) {
		begin_snapshot = entry.snapshot_id;
	}
	pos_data[row] = NumericCast<int64_t>(entry.position);
	snapshot_data[row] = NumericCast<int64_t>(entry.snapshot_id);
}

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

	input.positions.ForEach([&](const auto &entry) {
		SetDeleteRow(entry, row_count, pos_data, snapshot_data, begin_snapshot);
		row_count++;
		if (row_count >= STANDARD_VECTOR_SIZE) {
			write_chunk.SetChildCardinality(row_count);
			copy_fun.function.copy_to_sink(execution_context, *function_data, *copy_global_state, *copy_local_state,
			                               write_chunk);
			row_count = 0;
		}
	});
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
	auto result = DuckLakePuffinWriter::Write(input.context, input.fs, delete_file_path, input.data_file_path, blobs);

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
	if (!input.transaction.GetCatalog().SupportsV1_1Metadata() && input.positions.HasMultipleSnapshots()) {
		// DuckLake 1.0 reads one deletion vector per file, so the snapshots go into a parquet delete file
		return WriteParquetDeleteFile(input);
	}
	// group positions into per-snapshot deltas
	map<idx_t, DuckLakeDeletedRows> deltas;
	auto row_bound = input.positions.RowBound();
	input.positions.ForEach([&](const PositionWithSnapshot &entry) {
		auto delta = deltas.try_emplace(NumericCast<idx_t>(entry.snapshot_id), input.context, row_bound).first;
		delta->second.Add(NumericCast<idx_t>(entry.position));
	});
	// one deletion vector per snapshot, snapshot ids are pre-commit values, matching the parquet writer
	vector<DuckLakePuffinWriter::BlobInput> blobs;
	for (auto &entry : deltas) {
		entry.second.Finalize();
		DuckLakePuffinWriter::BlobInput blob;
		blob.snapshot_id = entry.first;
		blob.positions = &entry.second;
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
	DuckLakeDeletesWithSnapshots positions(context, deletes.deleted_rows.size());
	MergeDeletesWithSnapshots(deletes, 0, positions);
	positions.Finalize();
	WriteDeleteFileWithSnapshotsInput input {context,
	                                         transaction,
	                                         fs,
	                                         StringUtil::GetFilePath(file_name),
	                                         delete_file.encryption_key,
	                                         delete_file.data_file_path,
	                                         positions,
	                                         delete_file.source};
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
		// one past the highest position, a delete file holds them in ascending order
		auto row_bound = deletes.deleted_rows.empty() ? 0 : deletes.deleted_rows.back() + 1;
		DuckLakeDeletedRows positions(context, row_bound, deletes.deleted_rows.size());
		for (auto position : deletes.deleted_rows) {
			positions.Add(position);
		}
		positions.Finalize();
		WriteDeleteFileInput undated_input {context,
		                                    transaction,
		                                    fs,
		                                    StringUtil::GetFilePath(delete_file.path),
		                                    delete_file.encryption_key,
		                                    delete_file.data_file_path,
		                                    positions,
		                                    DeleteFileSource::REGULAR,
		                                    on_create};
		auto undated_file = Write(undated_input, delete_file.format == DeleteFileFormat::PUFFIN);
		undated_file.data_file_id = delete_file.data_file_id;
		return undated_file;
	}
	for (auto &snapshot_id : deletes.snapshot_ids) {
		if (snapshot_id > fork) {
			snapshot_id += offset;
		}
	}
	DuckLakeDeletesWithSnapshots positions(context, deletes.deleted_rows.size());
	MergeDeletesWithSnapshots(deletes, 0, positions);
	positions.Finalize();
	WriteDeleteFileWithSnapshotsInput input {context,
	                                         transaction,
	                                         fs,
	                                         StringUtil::GetFilePath(delete_file.path),
	                                         delete_file.encryption_key,
	                                         delete_file.data_file_path,
	                                         positions,
	                                         DeleteFileSource::REGULAR,
	                                         on_create};
	auto written_file = Write(input, delete_file.format == DeleteFileFormat::PUFFIN);
	written_file.data_file_id = delete_file.data_file_id;
	written_file.max_snapshot = positions.MaxSnapshot();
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
				// an inlined row the branch inherits fails the statement before it writes a delete file
				if (catalog.OnBranch()) {
					auto file_info = delete_map->GetExtendedFileInfo(file_path);
					if (file_info.data_type == DuckLakeDataType::INLINED_DATA &&
					    file_info.registrar_branch_id != catalog.AttachedBranchId()) {
						string main_hint =
						    "flush them with ducklake_flush_inlined_data on an attach of main while main has the table";
						if (catalog.IsREST()) {
							// a REST client is not told which branch inlined a row
							catalog.ThrowUnsupportedOnBranch("deleting or updating inlined rows",
							                                 main_hint + ", or on a direct attach of the branch that "
							                                             "inlined them while that branch has a name");
						}
						string branch_hint =
						    "flush them with ducklake_flush_inlined_data on an attach of the branch that "
						    "inlined them while that branch has a name";
						catalog.ThrowUnsupportedOnBranch("deleting or updating inlined rows it inherits",
						                                 file_info.registrar_branch_id == 0 ? main_hint : branch_hint);
					}
				}
				local_state.filenames.emplace(file_index, std::move(file_path));
			}
		}
		local_state.file_row_numbers.push_back(file_row_numbers.GetValueUnsafe(i));
	}
	// only the global state counts against memory_limit
	if (local_state.file_row_numbers.size() >= DEFAULT_ROW_GROUP_SIZE) {
		global_state.Flush(context.client, local_state);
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
	if (!delete_file.data_file_id.IsValid()) {
		auto drop_result =
		    transaction.TryDropTransactionLocalFile(context, table.GetTableId(), data_file_info.file.path);
		if (drop_result == LocalFileDropResult::NOT_FOUND) {
			throw InternalException("Failed to find matching transaction-local file for TryDropTransactionLocalFile");
		}
		return drop_result == LocalFileDropResult::DROPPED;
	}
	transaction.DropFile(table.GetTableId(), delete_file.data_file_id, data_file_info.file.path,
	                     data_file_info.row_count, data_file_info.file.file_size_bytes);
	return true;
}

//! Writes the delete file of a data file of the table, which takes over the pending state of delete_file
template <class POSITIONS>
static DuckLakeDeleteFile WriteTableDeleteFile(const DuckLakeDelete &op, ClientContext &context,
                                               DuckLakeTransaction &transaction, DeleteFileTasks &tasks,
                                               const string &filename, const POSITIONS &positions,
                                               const DuckLakeDeleteFile &delete_file) {
	WriteDeleteFileInputBase<POSITIONS> input {
	    context,  transaction, FileSystem::GetFileSystem(context), op.table.DataPath(), op.encryption_key,
	    filename, positions,   DeleteFileSource::REGULAR};
	input.on_create = [&](const string &path) {
		tasks.AddFile(path);
	};
	auto &catalog = op.table.catalog.Cast<DuckLakeCatalog>();
	auto written_file = DuckLakeDeleteFileWriter::Write(input, catalog.WriteDeletionVectors(op.table));
	written_file.data_file_id = delete_file.data_file_id;
	written_file.overwrites_existing_delete = delete_file.overwrites_existing_delete;
	return written_file;
}

void DuckLakeDelete::FlushDeleteWithSnapshots(
    DuckLakeTransaction &transaction, ClientContext &context, DuckLakeDeleteGlobalState &global_state,
    DeleteFileTasks &tasks, const string &filename, const DuckLakeFileListExtendedEntry &data_file_info,
    optional_ptr<DuckLakeDeleteData> existing_delete_data, const DuckLakeScannedDeletes &scanned_deletes,
    const DuckLakeDeletedRows &new_deletes, DuckLakeDeleteFile &delete_file) const {
	// new deletes are dated to the expected commit snapshot, the commit rewrites the file if it differs
	const auto current_snapshot = transaction.GetSnapshot();
	const idx_t new_delete_snapshot = current_snapshot.snapshot_id + 1;
	auto &catalog = table.catalog.Cast<DuckLakeCatalog>();
	auto &committed_delete_file = scanned_deletes.delete_file;

	idx_t expected = new_deletes.Count() + scanned_deletes.inherited_inlined_deletions.size() +
	                 (existing_delete_data ? existing_delete_data->deleted_rows.size() : 0);
	DuckLakeDeletesWithSnapshots deletes(context, expected);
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
		MergeDeletesWithSnapshots(*existing_delete_data, fallback_snapshot, deletes);
	}
	// the delete file of a branch also names what its ancestors deleted inlined, a flush removes those rows
	MergeDatedDeletes(scanned_deletes.inherited_inlined_deletions, deletes);

	// add new deletes with the commit snapshot
	new_deletes.ForEach([&](idx_t pos) { deletes.Add(pos, new_delete_snapshot); });
	deletes.Finalize();

	// clear the deletes from the map
	delete_map->ClearDeletes(filename);

	// set the delete file as overwriting existing deletes
	delete_file.overwrites_existing_delete = true;

	if (TryDropFullyDeletedFile(context, transaction, delete_file, data_file_info, deletes.Count())) {
		return;
	}

	auto written_file = WriteTableDeleteFile(*this, context, transaction, tasks, filename, deletes, delete_file);
	// track the old delete file for deletion from metadata
	if (!catalog.OnBranch()) {
		written_file.overwritten_delete_file.delete_file_id = data_file_info.delete_file_id;
		written_file.overwritten_delete_file.path = data_file_info.delete_file.path;
	} else if (committed_delete_file.branch_id == catalog.AttachedBranchId()) {
		// a branch replaces a delete file of its own alone, the file of an ancestor stays as it is
		written_file.overwritten_delete_file = committed_delete_file;
	}

	written_file.max_snapshot = deletes.MaxSnapshot();

	global_state.written_files.emplace(filename, std::move(written_file));
}

void DuckLakeDelete::FlushDelete(DuckLakeTransaction &transaction, ClientContext &context,
                                 DuckLakeDeleteGlobalState &global_state, DeleteFileTasks &tasks,
                                 const string &filename, ColumnDataCollection &deleted_rows) const {
	// find the matching data file for the deletion
	auto data_file_info = delete_map->GetExtendedFileInfo(filename);

	auto throw_on_duplicates = [&](idx_t unique_count) {
		if (unique_count != deleted_rows.Count() && !allow_duplicates) {
			// LCOV_EXCL_START
			throw NotImplementedException("The same row was updated multiple times - this is not (yet) supported in "
			                              "DuckLake. Eliminate duplicate matches prior to running the UPDATE");
			// LCOV_EXCL_STOP
		}
	};

	if (data_file_info.data_type == DuckLakeDataType::TRANSACTION_LOCAL_INLINED_DATA ||
	    data_file_info.data_type == DuckLakeDataType::INLINED_DATA) {
		// the row ids of inlined rows can be too far apart for a mask, the transaction takes them as a set
		set<idx_t> sorted_deletes;
		for (auto &chunk : deleted_rows.Chunks()) {
			auto row_data = FlatVector::GetData<uint64_t>(chunk.data[0]);
			for (idx_t r = 0; r < chunk.size(); r++) {
				sorted_deletes.insert(row_data[r]);
			}
		}
		throw_on_duplicates(sorted_deletes.size());
		global_state.total_deleted_count += sorted_deletes.size();
		if (data_file_info.data_type == DuckLakeDataType::TRANSACTION_LOCAL_INLINED_DATA) {
			// deletes from transaction-local inlined data are directly deleted from the inlined data
			transaction.DeleteFromLocalInlinedData(context, table, std::move(sorted_deletes));
		} else {
			// deletes from inlined data are not written to a file but pushed directly into the metadata manager
			transaction.AddNewInlinedDeletes(table.GetTableId(), Identifier(data_file_info.file.path),
			                                 std::move(sorted_deletes));
		}
		return;
	}

	// sort and duplicate eliminate the deletes
	DuckLakeDeletedRows new_deletes(context, data_file_info.row_count, deleted_rows.Count());
	for (auto &chunk : deleted_rows.Chunks()) {
		auto row_data = FlatVector::GetData<uint64_t>(chunk.data[0]);
		for (idx_t r = 0; r < chunk.size(); r++) {
			new_deletes.Add(row_data[r]);
		}
	}
	new_deletes.Finalize();
	throw_on_duplicates(new_deletes.Count());
	global_state.total_deleted_count += new_deletes.Count();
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
	    TryDropFullyDeletedFile(context, transaction, delete_file, data_file_info, new_deletes.Count())) {
		return;
	}

	// check if we should use inlined file deletions instead of creating a delete file
	if (data_file_info.file_id.IsValid()) {
		auto threshold = catalog.DataInliningRowLimit(context, table);
		if (threshold > 0 && new_deletes.Count() <= threshold) {
			// use inlined file deletions
			if (catalog.CheckInlinedDeletionTableCache(table.GetTableId(), transaction.GetSnapshot()) !=
			    InlinedDeletionCacheResult::EXISTS) {
				// this commit may create the inlined-delete table - take the client-side path
				transaction.SetRequiresNewInlinedTable(true);
			}
			transaction.AddNewInlinedFileDeletes(table.GetTableId(), data_file_info.file_id.index, new_deletes.ToSet());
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
		FlushDeleteWithSnapshots(transaction, context, global_state, tasks, filename, data_file_info,
		                         existing_delete_data, scanned_deletes, new_deletes, delete_file);
		return;
	}
	if (existing_delete_data) {
		// transaction-local deletes without metadata
		for (auto existing_delete : existing_delete_data->deleted_rows) {
			new_deletes.Add(existing_delete);
		}
		new_deletes.Finalize();

		// clear the deletes
		delete_map->ClearDeletes(filename);

		// set the delete file as overwriting existing deletes
		delete_file.overwrites_existing_delete = true;
	}
	if (TryDropFullyDeletedFile(context, transaction, delete_file, data_file_info, new_deletes.Count())) {
		return;
	}

	auto written_file = WriteTableDeleteFile(*this, context, transaction, tasks, filename, new_deletes, delete_file);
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
	DeleteFileTasks tasks(context, transaction);
	for (auto &entry : global_state.deleted_rows) {
		auto filename_entry = global_state.filenames.find(entry.first);
		if (filename_entry == global_state.filenames.end()) {
			throw InternalException("Filename not found for file index");
		}
		FlushDelete(transaction, context, global_state, tasks, filename_entry->second, *entry.second);
	}
	tasks.Finish();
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

PhysicalOperator &DuckLakeDelete::PlanDelete(ClientContext &context, PhysicalPlanGenerator &planner,
                                             DuckLakeTableEntry &table, PhysicalOperator &child_plan,
                                             vector<idx_t> row_id_indexes, string encryption_key,
                                             bool allow_duplicates) {
	vector<reference<PhysicalTableScan>> delete_sources;
	FindDeleteSources(child_plan, table, delete_sources);
	auto delete_map = make_shared_ptr<DuckLakeDeleteMap>();
	for (auto &delete_source : delete_sources) {
		auto &bind_data = delete_source.get().bind_data->Cast<MultiFileBindData>();
		auto &reader = bind_data.multi_file_reader->Cast<DuckLakeMultiFileReader>();
		auto &file_list = bind_data.file_list->Cast<DuckLakeMultiFileList>();
		auto files = file_list.GetFilesExtended();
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
	                                  std::move(row_id_indexes), std::move(encryption_key));
}

} // namespace duckdb
