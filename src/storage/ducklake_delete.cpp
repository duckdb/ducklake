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
static DuckLakeDeleteFile WriteDeleteFileInternal(ClientContext &context, InputType &input) {
	constexpr bool with_snapshots = std::is_same<InputType, WriteDeleteFileWithSnapshotsInput>::value;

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
		values.emplace_back("_ducklake_internal_snapshot_id",
		                    Value::INTEGER(MultiFileReader::LAST_UPDATED_SEQUENCE_NUMBER_ID));
	}
	auto info =
	    DuckLakeInsert::GetParquetCopyInfo(delete_file_path, Value::STRUCT(std::move(values)), input.encryption_key);

	// get the actual copy function and bind it
	auto &copy_fun = DuckLakeFunctions::GetCopyFunction(input.context, "parquet");
	CopyFunctionBindInput bind_input(*info);

	vector<Identifier> names_to_write {"file_path", "pos"};
	vector<LogicalType> types_to_write {LogicalType::VARCHAR, LogicalType::BIGINT};
	if (with_snapshots) {
		names_to_write.push_back("_ducklake_internal_snapshot_id");
		types_to_write.push_back(LogicalType::BIGINT);
	}

	DuckLakeUtil::EnsureDirectoryExists(input.fs, input.data_path);

	auto function_data = copy_fun.function.copy_to_bind(input.context, bind_input, names_to_write, types_to_write);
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
	CopyToPropagateStatsInput stats_input {input.context, *function_data, column_stats};
	copy_fun.function.copy_to_propagate_statistics(stats_input);
	auto copy_global_state = copy_fun.function.copy_to_initialize_global(context, *function_data, delete_file_path);

	// set up stats to get them from function
	CopyFunctionFileStatistics stats;
	copy_fun.function.copy_to_get_written_statistics(context, *function_data, *copy_global_state, stats);

	ThreadContext thread_context(context);
	ExecutionContext execution_context(context, thread_context, nullptr);
	auto copy_local_state = copy_fun.function.copy_to_initialize_local(execution_context, *function_data);

	DataChunk write_chunk;
	write_chunk.Initialize(input.context, types_to_write);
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
		if (with_snapshots) {
			// entry is PositionWithSnapshot
			auto &pos_with_snap = reinterpret_cast<const PositionWithSnapshot &>(entry);
			if (!begin_snapshot.IsValid() || pos_with_snap.snapshot_id < begin_snapshot.GetIndex()) {
				begin_snapshot = pos_with_snap.snapshot_id;
			}
			pos_data[row_count] = NumericCast<int64_t>(pos_with_snap.position);
			snapshot_data[row_count] = NumericCast<int64_t>(pos_with_snap.snapshot_id);
		} else {
			// entry is idx_t
			pos_data[row_count] = NumericCast<int64_t>(reinterpret_cast<const idx_t &>(entry));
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

DuckLakeDeleteFile DuckLakeDeleteFileWriter::WriteDeleteFile(ClientContext &context, WriteDeleteFileInput &input) {
	return WriteDeleteFileInternal(context, input);
}

DuckLakeDeleteFile DuckLakeDeleteFileWriter::WriteDeleteFileWithSnapshots(ClientContext &context,
                                                                          WriteDeleteFileWithSnapshotsInput &input) {
	return WriteDeleteFileInternal(context, input);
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

DuckLakeDeleteFile DuckLakeDeleteFileWriter::WriteDeletionVectorFile(ClientContext &context,
                                                                     WriteDeleteFileInput &input) {
	// single blob - its snapshot is the metadata begin_snapshot assigned at commit
	vector<DuckLakePuffinWriter::BlobInput> blobs;
	DuckLakePuffinWriter::BlobInput blob;
	blob.positions = &input.positions;
	blobs.push_back(blob);
	return WritePuffinDeleteFile(input, blobs);
}

DuckLakeDeleteFile
DuckLakeDeleteFileWriter::WriteDeletionVectorFileWithSnapshots(ClientContext &context,
                                                               WriteDeleteFileWithSnapshotsInput &input) {
	// group positions into per-snapshot deltas
	map<idx_t, set<idx_t>> deltas;
	for (auto &entry : input.positions) {
		deltas[NumericCast<idx_t>(entry.snapshot_id)].insert(NumericCast<idx_t>(entry.position));
	}
	if (deltas.size() > 1 && !input.transaction.GetCatalog().SupportsV1_1Metadata()) {
		// DuckLake 1.0 reads one deletion vector per file, so the snapshots go into a parquet delete file
		return WriteDeleteFileInternal(context, input);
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

DuckLakeDeleteFile DuckLakeDeleteFileWriter::Write(ClientContext &context, WriteDeleteFileInput &input,
                                                   bool use_deletion_vectors) {
	return use_deletion_vectors ? WriteDeletionVectorFile(context, input) : WriteDeleteFile(context, input);
}

DuckLakeDeleteFile DuckLakeDeleteFileWriter::Write(ClientContext &context, WriteDeleteFileWithSnapshotsInput &input,
                                                   bool use_deletion_vectors) {
	return use_deletion_vectors ? WriteDeletionVectorFileWithSnapshots(context, input)
	                            : WriteDeleteFileWithSnapshots(context, input);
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
	auto written_file = Write(context, input, delete_file.format == DeleteFileFormat::PUFFIN);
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
		auto undated_file = Write(context, undated_input, delete_file.format == DeleteFileFormat::PUFFIN);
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
	auto written_file = Write(context, input, delete_file.format == DeleteFileFormat::PUFFIN);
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
bool DuckLakeDelete::TryDropFullyDeletedFile(DuckLakeTransaction &transaction, const DuckLakeDeleteFile &delete_file,
                                             const DuckLakeFileListExtendedEntry &data_file_info,
                                             idx_t delete_count) const {
	if (delete_count != data_file_info.row_count) {
		return false;
	}
	if (!delete_file.data_file_id.IsValid()) {
		return transaction.TryDropTransactionLocalFile(table.GetTableId(), data_file_info.file.path);
	}
	transaction.DropFile(table.GetTableId(), delete_file.data_file_id, data_file_info.file.path,
	                     data_file_info.row_count, data_file_info.file.file_size_bytes);
	return true;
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

	if (TryDropFullyDeletedFile(transaction, delete_file, data_file_info, sorted_deletes_with_snapshots.size())) {
		return;
	}

	auto &fs = FileSystem::GetFileSystem(context);
	WriteDeleteFileWithSnapshotsInput input {context,
	                                         transaction,
	                                         fs,
	                                         table.DataPath(),
	                                         encryption_key,
	                                         filename,
	                                         sorted_deletes_with_snapshots,
	                                         DeleteFileSource::REGULAR};
	auto written_file = DuckLakeDeleteFileWriter::Write(context, input, catalog.WriteDeletionVectors(table));

	written_file.data_file_id = delete_file.data_file_id;
	written_file.overwrites_existing_delete = delete_file.overwrites_existing_delete;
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
		transaction.DeleteFromLocalInlinedData(table, std::move(sorted_deletes));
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
	    TryDropFullyDeletedFile(transaction, delete_file, data_file_info, sorted_deletes.size())) {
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
	if (TryDropFullyDeletedFile(transaction, delete_file, data_file_info, sorted_deletes.size())) {
		return;
	}

	auto &fs = FileSystem::GetFileSystem(context);
	bool use_deletion_vectors = catalog.WriteDeletionVectors(table);

	WriteDeleteFileInput input {context,
	                            transaction,
	                            fs,
	                            table.DataPath(),
	                            encryption_key,
	                            filename,
	                            sorted_deletes,
	                            DeleteFileSource::REGULAR};
	auto written_file = DuckLakeDeleteFileWriter::Write(context, input, use_deletion_vectors);

	written_file.data_file_id = delete_file.data_file_id;
	written_file.overwrites_existing_delete = delete_file.overwrites_existing_delete;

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
			transaction.TransactionLocalDelete(table.GetTableId(), data_file_path, std::move(delete_file));
		}
	}
	transaction.AddDeletes(table.GetTableId(), std::move(delete_files));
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
