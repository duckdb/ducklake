//===----------------------------------------------------------------------===//
//                         DuckDB
//
// storage/ducklake_delete.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "storage/ducklake_insert.hpp"
#include "duckdb/execution/physical_plan_generator.hpp"
#include "duckdb/common/file_system.hpp"
#include "storage/ducklake_delete_filter.hpp"
#include "storage/ducklake_metadata_info.hpp"
#include "common/ducklake_data_file.hpp"

namespace duckdb {
class DuckLakeTableEntry;
class DuckLakeDeleteGlobalState;
class DuckLakeTransaction;
class MultiFileList;

//! A deletion position with the snapshot ID from which it became valid
struct PositionWithSnapshot {
	int64_t position;
	int64_t snapshot_id;

	bool operator<(const PositionWithSnapshot &other) const {
		return position < other.position;
	}
};

inline idx_t MaxSnapshotId(const set<PositionWithSnapshot> &positions) {
	idx_t result = 0;
	for (auto &pos : positions) {
		result = MaxValue(result, static_cast<idx_t>(pos.snapshot_id));
	}
	return result;
}

template <class T>
void MergeDeletesWithSnapshots(const T &deletes, idx_t fallback_snapshot, set<PositionWithSnapshot> &result) {
	bool has_snapshots = !deletes.snapshot_ids.empty();
	for (idx_t i = 0; i < deletes.deleted_rows.size(); i++) {
		PositionWithSnapshot pos_with_snap;
		pos_with_snap.position = static_cast<int64_t>(deletes.deleted_rows[i]);
		auto snapshot_id = has_snapshots ? deletes.snapshot_ids[i] : fallback_snapshot;
		pos_with_snap.snapshot_id = static_cast<int64_t>(snapshot_id);
		result.insert(pos_with_snap);
	}
}

//! Adds the positions with their snapshots, a position the result holds keeps its snapshot
inline void MergeDatedDeletes(const unordered_map<idx_t, idx_t> &deletes, set<PositionWithSnapshot> &result) {
	for (auto &entry : deletes) {
		PositionWithSnapshot pos_with_snap;
		pos_with_snap.position = static_cast<int64_t>(entry.first);
		pos_with_snap.snapshot_id = static_cast<int64_t>(entry.second);
		result.insert(pos_with_snap);
	}
}

//! The committed delete file the listing of a branch chose for the data file of the entry
inline DuckLakeOverwrittenDeleteFile CommittedDeleteFile(const DuckLakeFileListEntry &file_entry) {
	DuckLakeOverwrittenDeleteFile result;
	result.delete_file_id = file_entry.delete_file_id;
	result.path = file_entry.delete_file.path;
	result.branch_id = file_entry.delete_file_branch_id;
	result.begin_snapshot = file_entry.delete_file_begin_snapshot;
	return result;
}

//! Input parameters for writing a delete file
template <typename PositionType>
struct WriteDeleteFileInputBase {
	ClientContext &context;
	DuckLakeTransaction &transaction;
	FileSystem &fs;
	string data_path;
	string encryption_key;
	string data_file_path;
	set<PositionType> positions;
	DeleteFileSource source;
	//! Told the path of the file ahead of its creation, by a writer whose file no local change names
	std::function<void(const string &)> on_create;
};

//! Input for writing a delete file without per-position snapshot IDs, used for deletion
using WriteDeleteFileInput = WriteDeleteFileInputBase<idx_t>;

//! Input for writing a delete file with per-position snapshot IDs, used for flushing
using WriteDeleteFileWithSnapshotsInput = WriteDeleteFileInputBase<PositionWithSnapshot>;

//! Util class for writing delete files
struct DuckLakeDeleteFileWriter {
	//! Write a puffin deletion vector or a parquet delete file depending on use_deletion_vectors
	static DuckLakeDeleteFile Write(WriteDeleteFileInput &input, bool use_deletion_vectors);
	//! With snapshots a puffin file holds one cumulative deletion vector per snapshot
	static DuckLakeDeleteFile Write(WriteDeleteFileWithSnapshotsInput &input, bool use_deletion_vectors);
	//! Rewrite the file if its new deletes are not dated to the commit snapshot
	static void SetCommitSnapshot(ClientContext &context, DuckLakeTransaction &transaction,
	                              DuckLakeDeleteFile &delete_file, idx_t commit_snapshot);
	//! Write a committed delete file again for a merge, with its snapshots above the fork moved
	static DuckLakeDeleteFile MoveSnapshots(ClientContext &context, DuckLakeTransaction &transaction,
	                                        const DuckLakeMergedDeleteFile &delete_file, idx_t fork, idx_t offset,
	                                        const std::function<void(const string &)> &on_create);
};

//! What a scan of a branch read about the deletes of a data file
struct DuckLakeScannedDeletes {
	//! The snapshots of the inlined file deletions that other branches of the chain wrote, by row position
	unordered_map<idx_t, idx_t> inherited_inlined_deletions;
	//! The committed delete file the copy was read from, unset when the transaction holds one of its own
	DuckLakeOverwrittenDeleteFile delete_file;
};

struct DuckLakeDeleteMap {
	void AddExtendedFileInfo(DuckLakeFileListExtendedEntry file_entry) {
		auto filename = file_entry.file.path;
		file_map.emplace(std::move(filename), std::move(file_entry));
	}

	DuckLakeFileListExtendedEntry GetExtendedFileInfo(const string &filename);

	optional_ptr<DuckLakeDeleteData> GetDeleteData(const string &filename) {
		lock_guard<mutex> guard(lock);
		auto entry = delete_data_map.find(filename);
		if (entry == delete_data_map.end()) {
			return nullptr;
		}
		return entry->second.get();
	}

	void ClearDeletes(const string &filename) {
		lock_guard<mutex> guard(lock);
		delete_data_map.erase(filename);
		scanned_deletes_map.erase(filename);
	}

	void AddDeleteData(const string &filename, shared_ptr<DuckLakeDeleteData> delete_data) {
		lock_guard<mutex> guard(lock);
		delete_data_map.emplace(filename, std::move(delete_data));
	}

	//! The copy of a delete file is kept with the record of the same scan, the first scan of a data file wins both
	void AddScannedDeletes(const string &filename, DuckLakeScannedDeletes scanned_deletes,
	                       shared_ptr<DuckLakeDeleteData> delete_data) {
		lock_guard<mutex> guard(lock);
		if (!scanned_deletes_map.emplace(filename, std::move(scanned_deletes)).second) {
			return;
		}
		if (delete_data) {
			delete_data_map.emplace(filename, std::move(delete_data));
		}
	}

	//! Empty for a data file the scan of a branch read no deletes of
	DuckLakeScannedDeletes GetScannedDeletes(const string &filename) {
		lock_guard<mutex> guard(lock);
		auto entry = scanned_deletes_map.find(filename);
		if (entry == scanned_deletes_map.end()) {
			return DuckLakeScannedDeletes();
		}
		return entry->second;
	}

	//! The file lists of the scans, read again for a file that a concurrent flush or compaction added to a scan
	vector<shared_ptr<MultiFileList>> file_lists;

private:
	mutex lock;
	unordered_map<string, DuckLakeFileListExtendedEntry> file_map;
	unordered_map<string, shared_ptr<DuckLakeDeleteData>> delete_data_map;
	unordered_map<string, DuckLakeScannedDeletes> scanned_deletes_map;
};

class DuckLakeDelete : public PhysicalOperator {
public:
	DuckLakeDelete(PhysicalPlan &physical_plan, DuckLakeTableEntry &table, PhysicalOperator &child,
	               shared_ptr<DuckLakeDeleteMap> delete_map, vector<idx_t> row_id_indexes, string encryption_key,
	               bool allow_duplicates);

	//! The table to delete from
	DuckLakeTableEntry &table;
	//! A map of filename -> data file index and filename -> delete data
	shared_ptr<DuckLakeDeleteMap> delete_map;
	//! The column indexes for the relevant row-id columns
	vector<idx_t> row_id_indexes;
	//! The encryption key used to encrypt the written files
	string encryption_key;
	//! Whether or not we allow duplicate deletes
	bool allow_duplicates;

public:
	// // Source interface
	SourceResultType GetDataInternal(ExecutionContext &context, DataChunk &chunk,
	                                 OperatorSourceInput &input) const override;

	bool IsSource() const override {
		return true;
	}

	static PhysicalOperator &PlanDelete(ClientContext &context, PhysicalPlanGenerator &planner,
	                                    DuckLakeTableEntry &table, PhysicalOperator &child_plan,
	                                    vector<idx_t> row_id_indexes, string encryption_key,
	                                    bool allow_duplicates = true);

public:
	// Sink interface
	SinkResultType Sink(ExecutionContext &context, DataChunk &chunk, OperatorSinkInput &input) const override;
	SinkCombineResultType Combine(ExecutionContext &context, OperatorSinkCombineInput &input) const override;
	SinkFinalizeType Finalize(Pipeline &pipeline, Event &event, ClientContext &context,
	                          OperatorSinkFinalizeInput &input) const override;
	unique_ptr<GlobalSinkState> GetGlobalSinkState(ClientContext &context) const override;
	unique_ptr<LocalSinkState> GetLocalSinkState(ExecutionContext &context) const override;

	bool IsSink() const override {
		return true;
	}

	bool ParallelSink() const override {
		return true;
	}

	string GetName() const override;
	InsertionOrderPreservingMap<string> ParamsToString() const override;

private:
	void FlushDelete(DuckLakeTransaction &transaction, ClientContext &context, DuckLakeDeleteGlobalState &global_state,
	                 const string &filename, ColumnDataCollection &deleted_rows) const;
	//! The scanned deletes are those of a branch, on main the entry of the data file names its delete file
	void FlushDeleteWithSnapshots(DuckLakeTransaction &transaction, ClientContext &context,
	                              DuckLakeDeleteGlobalState &global_state, const string &filename,
	                              const DuckLakeFileListExtendedEntry &data_file_info,
	                              optional_ptr<DuckLakeDeleteData> existing_delete_data,
	                              const DuckLakeScannedDeletes &scanned_deletes, const set<idx_t> &sorted_deletes,
	                              DuckLakeDeleteFile &delete_file) const;
	//! Try to drop a file if all rows are deleted. Returns true if the file was dropped.
	bool TryDropFullyDeletedFile(ClientContext &context, DuckLakeTransaction &transaction,
	                             const DuckLakeDeleteFile &delete_file,
	                             const DuckLakeFileListExtendedEntry &data_file_info, idx_t delete_count) const;
};

} // namespace duckdb
