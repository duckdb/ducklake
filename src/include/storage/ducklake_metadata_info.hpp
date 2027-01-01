//===----------------------------------------------------------------------===//
//                         DuckDB
//
// storage/ducklake_metadata_info.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/common.hpp"
#include "duckdb/common/set.hpp"
#include "duckdb/common/unordered_set.hpp"
#include "duckdb/common/unordered_map.hpp"
#include "duckdb/common/case_insensitive_map.hpp"
#include "duckdb/common/optional_idx.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/reference_map.hpp"
#include "duckdb/common/types/value.hpp"
#include "common/index.hpp"
#include "common/ducklake_branch_chain.hpp"
#include "common/ducklake_data_file.hpp"
#include "common/ducklake_name_map.hpp"
#include "common/ducklake_snapshot.hpp"
#include "storage/ducklake_inlined_data.hpp"
#include "duckdb/parser/parsed_expression.hpp"
#include "duckdb/common/enums/order_type.hpp"

namespace duckdb {
struct DuckLakeVariantStatsInfo;

//===--------------------------------------------------------------------===//
// Compaction Type
//===--------------------------------------------------------------------===//

enum class CompactionType {
	MERGE_ADJACENT_TABLES, // Merge adjacent tables
	REWRITE_DELETES        // Rewrite deletes that delete more than a % of the table, might also do merge of files.
};

inline const char *CompactionTypeToString(CompactionType type) {
	return type == CompactionType::REWRITE_DELETES ? "rewrite_delete" : "merge_adjacent";
}

inline CompactionType CompactionTypeFromString(const string &str) {
	return str == "rewrite_delete" ? CompactionType::REWRITE_DELETES : CompactionType::MERGE_ADJACENT_TABLES;
}

enum class CleanupType {
	OLD_FILES,     // If the files are old, e.g., from an expired snapshot and can now be removed.
	ORPHANED_FILES // If the file is an orphan e.g., the file was generated but never committed to the catalog
};

struct DuckLakeTag {
	string key;
	string value;
};

struct DuckLakeSchemaSetting {
	SchemaIndex schema_id;
	DuckLakeTag tag;
};

struct DuckLakeTableSetting {
	TableIndex table_id;
	DuckLakeTag tag;
};

struct DuckLakeMetadata {
	vector<DuckLakeTag> tags;
	vector<DuckLakeSchemaSetting> schema_settings;
	vector<DuckLakeTableSetting> table_settings;
};

struct DuckLakeSchemaInfo {
	SchemaIndex id;
	SchemaIndex parent_id;
	string uuid;
	Identifier name;
	string path;
	vector<DuckLakeTag> tags;
};

struct DuckLakeColumnInfo {
	FieldIndex id;
	Identifier name;
	string type;
	Value initial_default;
	Value default_value;
	string default_value_type;
	bool nulls_allowed {};
	vector<DuckLakeColumnInfo> children;
	vector<DuckLakeTag> tags;
};

struct DuckLakeInlinedTableInfo {
	Identifier table_name;
	idx_t schema_version;
	//! The branch that registered the table, 0 for main
	idx_t branch_id = 0;
};

//! The schema versions of the creation and the last schema change of a table
struct DuckLakeTableSchemaVersions {
	optional_idx creation;
	optional_idx last_change;

	bool ChangedSinceCreation() const {
		return creation.IsValid() && last_change.IsValid() && creation.GetIndex() != last_change.GetIndex();
	}
};

struct DuckLakeTableInfo {
	TableIndex id;
	SchemaIndex schema_id;
	string uuid;
	Identifier name;
	string path;
	vector<DuckLakeColumnInfo> columns;
	vector<DuckLakeTag> tags;
	vector<DuckLakeInlinedTableInfo> inlined_data_tables;
	//! The next free column id, if known
	optional_idx next_column_id;
};

//! Empty dialects default to DuckDB
inline bool IsDuckDBDialect(const string &dialect) {
	return dialect.empty() || StringUtil::CIEquals(dialect, "duckdb");
}

//! Stores the information on macro parameters
struct DuckLakeMacroParameters {
	Identifier parameter_name;
	string parameter_type;
	Value default_value;
	string default_value_type;
};

//! Stores information on macro implementations, since one macro can have multiple implementations
struct DuckLakeMacroImplementation {
	string dialect;
	string sql;
	string type;
	vector<DuckLakeMacroParameters> parameters;
};

//! Stores the actual macro info
struct DuckLakeMacroInfo {
	SchemaIndex schema_id;
	MacroIndex macro_id;
	Identifier macro_name;
	vector<DuckLakeMacroImplementation> implementations;
};

struct DuckLakeColumnStatsInfo {
	FieldIndex column_id;
	string value_count;
	string null_count;
	string column_size_bytes;
	string min_val;
	string max_val;
	string contains_nan;
	string extra_stats;
	string min_is_exact;
	string max_is_exact;
	vector<DuckLakeVariantStatsInfo> variant_stats;

	static DuckLakeColumnStatsInfo FromColumnStats(FieldIndex field_id, const DuckLakeColumnStats &stats);
};

struct DuckLakeVariantStatsInfo {
	string field_name;
	string shredded_type;
	DuckLakeColumnStatsInfo field_stats;
};

struct DuckLakeFileInfo {
	DataFileIndex id;
	TableIndex table_id;
	string file_name;
	idx_t row_count;
	idx_t file_size_bytes;
	optional_idx footer_size;
	optional_idx row_group_count;
	optional_idx row_id_start;
	optional_idx partition_id;
	optional_idx begin_snapshot;
	optional_idx max_partial_file_snapshot;
	string encryption_key;
	MappingIndex mapping_id;
	map<FieldIndex, DuckLakeColumnStats> column_stats;
	vector<DuckLakeFilePartition> partition_values;
	//! The ends of other branches on the rows of a flushed file
	vector<DuckLakeRehomedDeletion> rehomed_deletions;
};

struct DuckLakeInlinedDataInfo {
	TableIndex table_id;
	idx_t row_id_start;
	optional_ptr<DuckLakeInlinedData> data;
};

struct DuckLakeDeletedInlinedDataInfo {
	TableIndex table_id;
	Identifier table_name;
	vector<idx_t> deleted_row_ids;
};

//! An end of another branch on a row of a flushed file, keyed by the file id the commit allocated
struct DuckLakeRehomedFileDeletion {
	DataFileIndex file_id;
	idx_t position;
	idx_t snapshot_id;
	idx_t branch_id;
};

//! Info for all inlined file deletions for a single table
struct DuckLakeInlinedFileDeletionInfo {
	TableIndex table_id;
	//! Maps file_id -> set of deleted row_ids
	DuckLakeInlinedFileDeletes file_deletions;
	//! The ends of other branches a flush rehomes onto its files, deletion rows of those branches
	vector<DuckLakeRehomedFileDeletion> rehomed_deletions;
};

struct DuckLakeDeleteFileInfo {
	DataFileIndex id;
	TableIndex table_id;
	DataFileIndex data_file_id;
	string path;
	DeleteFileFormat format = DeleteFileFormat::PARQUET;
	idx_t delete_count;
	idx_t file_size_bytes;
	idx_t footer_size;
	optional_idx row_group_count;
	string encryption_key;
	optional_idx begin_snapshot;
	//! Optional max_snapshot information for partial deletion files.
	optional_idx max_snapshot;
};

struct DuckLakePartitionFieldInfo {
	idx_t partition_key_index = 0;
	FieldIndex field_id;
	string transform;
	bool operator==(const DuckLakePartitionFieldInfo &new_field) const {
		return field_id == new_field.field_id && transform == new_field.transform;
	}
};

struct DuckLakePartitionInfo {
	optional_idx id;
	TableIndex table_id;
	vector<DuckLakePartitionFieldInfo> fields;
	//! Replaces the current spec even if it has the same fields
	bool replaces_equal_spec = false;
	bool operator==(const DuckLakePartitionInfo &new_partition) const {
		return table_id == new_partition.table_id && fields == new_partition.fields;
	}
};

struct DuckLakeSortFieldInfo {
	idx_t sort_key_index = 0;
	string expression;
	string dialect;
	OrderType sort_direction;
	OrderByNullType null_order;
	bool operator==(const DuckLakeSortFieldInfo &new_field) const {
		return expression == new_field.expression && dialect == new_field.dialect &&
		       sort_direction == new_field.sort_direction && null_order == new_field.null_order;
	}
};

struct DuckLakeSortInfo {
	optional_idx id;
	TableIndex table_id;
	vector<DuckLakeSortFieldInfo> fields;
	bool operator==(const DuckLakeSortInfo &new_sort) const {
		return table_id == new_sort.table_id && fields == new_sort.fields;
	}
};

struct DuckLakeGlobalColumnStatsInfo {
	FieldIndex column_id;

	bool contains_null = false;
	bool has_contains_null = false;

	bool contains_nan = false;
	bool has_contains_nan = false;

	string min_val;
	bool has_min = false;

	string max_val;
	bool has_max = false;

	string extra_stats;
	bool has_extra_stats = false;

	bool min_is_exact = false;
	bool max_is_exact = false;
};

struct DuckLakeGlobalStatsInfo {
	TableIndex table_id;
	bool initialized;
	idx_t record_count;
	idx_t next_row_id;
	idx_t table_size_bytes;
	//! The stats row has no record_count
	bool record_count_unknown = false;
	//! The stats row has no file_size_bytes
	bool missing_table_size = false;
	//! Whether the table has a stats row, which a commit of a 2.0 catalog reads before it writes one
	bool stats_row_exists = true;
	//! The row counter the commit read, set when it numbers rows
	optional_idx row_id_base;
	vector<DuckLakeGlobalColumnStatsInfo> column_stats;

	bool MayHaveRows() const {
		return record_count_unknown || record_count > 0;
	}
};

struct SnapshotChangeInfo {
	string changes_made;
};

struct SnapshotDeletedFromFiles {
	set<DataFileIndex> deleted_from_files;
};

//! Selects snapshots, an empty filter selects all snapshots
struct DuckLakeSnapshotFilter {
	//! Exclude the latest snapshot, which can never be expired
	bool exclude_latest = false;
	//! Only snapshots older than this ISO 8601 timestamp, if set
	string older_than;
	//! Only these snapshots, if set
	bool has_snapshot_ids = false;
	vector<idx_t> snapshot_ids;
	//! Only the snapshots of this branch, if set
	optional_idx branch_id;
	//! Only the snapshots in the view of the attached chain
	bool chain_only = false;
};

struct DuckLakeSnapshotInfo {
	idx_t id;
	timestamp_tz_t time;
	idx_t schema_version;
	idx_t next_file_id;
	SnapshotChangeInfo change_info;
	Value author;
	Value commit_message;
	Value commit_extra_info;
};

//! A snapshot of a side that has a snapshot row, a changes row or both
struct DuckLakeBranchStep {
	idx_t snapshot_id;
	//! Whether the snapshot row exists, an expiry deletes it and keeps the changes row
	bool has_snapshot;
	//! The change list of the snapshot, empty without a changes row
	string changes_made;
};

//! The snapshot ids of a side that have no snapshot row
struct DuckLakeExpiredBranchSteps {
	idx_t count = 0;
	//! The oldest and the newest of them, read when there is one
	idx_t first_snapshot = 0;
	idx_t last_snapshot = 0;
};

//! A version row of a table in the view of a side, with whether it lives at the two ends of the side
struct DuckLakeTableVersion {
	TableIndex table_id;
	idx_t begin_snapshot;
	SchemaIndex schema_id;
	string table_name;
	//! Whether the row lives at the head of the side, and at the snapshot the side begins above
	bool at_head;
	bool at_shared;
};

//! The row of the id counter table, the next catalog id and file id of every branch
struct DuckLakeIdCounter {
	idx_t next_catalog_id = 0;
	idx_t next_file_id = 0;
};

//! The next column id of a table before and after the alters of a transaction
struct DuckLakeColumnCounterMove {
	idx_t read = 0;
	idx_t ended = 0;
};

struct DuckLakeBranchInfo {
	idx_t branch_id = 0;
	string name;
	//! The parent branch and the snapshot of it the branch continues from, unset on main
	optional_idx parent_id;
	optional_idx parent_branch_snapshot;
	//! Whether the parent held a name when the branch was queued, false on a committed row
	bool parent_named = false;
};

//! The inlined tables a commit clears for the branches it deletes, and the inlined data tables it drops
struct DuckLakeInlinedTables {
	vector<Identifier> payloads;
	vector<Identifier> deletion_tables;
	//! The inlined data tables each branch a commit ends registered, by the id of the branch
	map<idx_t, vector<Identifier>> branch_payloads;

	//! The inlined data tables a branch registered, none for a branch without an entry
	vector<Identifier> BranchPayloads(idx_t branch_id) const {
		auto entry = branch_payloads.find(branch_id);
		return entry == branch_payloads.end() ? vector<Identifier>() : entry->second;
	}
};

//! A snapshot of a merged branch and the snapshot of the target it becomes
struct DuckLakeMergedSnapshot {
	idx_t source_snapshot = 0;
	idx_t snapshot = 0;
	string changes_made;
	//! The first commit of the target since the fork that the snapshot cannot follow, empty without one
	string conflict;
	//! The table that conflict stands on without an answer, unset for a rule that no answer of a call reaches
	TableIndex conflict_table;
	//! The files the snapshot added that the merge writes again, those that hold snapshot ids and those that name one
	idx_t rewritten_files = 0;
	//! The tables the snapshot changed that the answers of the call leave out of the merge
	set<TableIndex> resolved_main;
	//! The tables the snapshot changed whose rules on rows the answers of the call pass
	set<TableIndex> resolved_both;
};

//! The delete file of a merged branch on a data file, with what the target holds on that data file
struct DuckLakeMergedDeleteFile {
	DataFileIndex delete_file_id;
	TableIndex table_id;
	DataFileIndex data_file_id;
	string path;
	bool path_is_relative = false;
	//! The snapshot of the add event of the delete file
	idx_t begin_snapshot = 0;
	//! The newest snapshot the file holds, set when it holds deletions of more than one snapshot
	optional_idx partial_max;
	//! The snapshot at which the branch ended the file, as a rewrite of its data file does
	optional_idx end_snapshot;
	//! What a reader of the file and the writer of its successor need
	DeleteFileFormat format = DeleteFileFormat::PARQUET;
	idx_t file_size_bytes = 0;
	idx_t footer_size = 0;
	string encryption_key;
	string data_file_path;
	bool data_file_path_is_relative = false;
	//! The table the row of the data file names
	TableIndex data_file_table_id;
	//! The delete file of the target that the file of the branch stands in for
	DuckLakeOverwrittenDeleteFile replaced;
	bool replaced_path_is_relative = false;
	optional_idx replaced_begin_snapshot;
	//! The earliest inlined deletion of the target on the data file that the file of the branch carries
	optional_idx folded_begin_snapshot;
	//! Whether the merge writes the data file again, its delete file then names the new file
	bool data_file_moved = false;
	//! The file the merge wrote in place of this one, without a name when the merge keeps the file
	DuckLakeDeleteFile rewritten {};

	//! Whether the file holds snapshot ids, a merge above commits of the target has to move them
	bool HoldsSnapshots() const {
		return partial_max.IsValid() || replaced_begin_snapshot.IsValid() || folded_begin_snapshot.IsValid();
	}
};

//! A data file of a merged branch that holds the snapshot of each of its rows
struct DuckLakeMergedDataFile {
	DataFileIndex data_file_id;
	TableIndex table_id;
	SchemaIndex schema_id;
	string path;
	bool path_is_relative = false;
	//! The snapshot of the add event of the file
	idx_t begin_snapshot = 0;
	idx_t file_size_bytes = 0;
	idx_t footer_size = 0;
	string encryption_key;
	//! The types of the columns of its table by field id, as the branch holds them at its head
	map<idx_t, LogicalType> column_types;
	//! The variant columns the catalog holds shredded fields of this file for
	set<idx_t> variant_columns;
	//! The file the merge wrote in place of this one
	DuckLakeDataFile rewritten {};
};

//! An inlined data table a merged branch registered, with what its probe found
struct DuckLakeMergedInlinedTable {
	Identifier table_name;
	TableIndex table_id;
	idx_t schema_version = 0;
	//! Whether the table holds a row, a table without one goes with the branch
	bool holds_rows = false;
	//! The top level columns of the table, read by the check of its columns
	vector<Identifier> columns;
};

//! How a call of a merge answers the conflicts of a table: main leaves out what the branch did to it, both keeps it
enum class DuckLakeMergeAnswer : uint8_t { MAIN, BOTH };

//! What a merge with answers keeps from its call for the attempts of its commit
struct DuckLakeMergeCall {
	//! The answers the call applied, by table
	map<TableIndex, DuckLakeMergeAnswer> answers;
	//! The newest snapshot of the branch the plan of the call read
	idx_t head = 0;
};

//! What a conflict of a merge is about: a table, a data file, or neither of them
enum class DuckLakeMergeConflictUnit : uint8_t { TABLE, DATA_FILE, OTHER };

//! A rule that sets snapshots of a merged branch against commits of the target, one per unit and rule
struct DuckLakeMergeConflict {
	DuckLakeMergeConflictUnit unit = DuckLakeMergeConflictUnit::OTHER;
	//! The table of the rule or of the data file, and the data file
	TableIndex table_id;
	DataFileIndex data_file_id;
	//! The text of the rule as the conflict of a snapshot names it
	string rule;
	//! The place of a rule for a table among those rules, in the order a commit checks them
	idx_t rule_order = 0;
	//! The changes of the branch and of the target that a rule for a table joins, as the change lists spell them
	string branch_change;
	string main_change;
	//! Whether a rule for a table leaves room for both sides
	bool takes_both = false;
	//! The first snapshot of the branch and the oldest commit of the target that show the conflict
	idx_t first_source_snapshot = 0;
	idx_t main_snapshot = 0;
	//! The snapshots of the branch that show it, oldest first, and how many they are
	vector<idx_t> source_snapshots;
	idx_t snapshots = 0;
	//! The answers the table can take by this conflict
	vector<string> answers;
	//! The other tables in the same snapshots of the branch, directly or through other tables
	vector<TableIndex> tables_in_same_snapshots;
	//! What main leaves out for all these tables: the snapshots that changed them and the files the branch added
	idx_t left_out_snapshots = 0;
	idx_t left_out_data_files = 0;
	idx_t left_out_delete_files = 0;
};

//! A branch that a commit merges into the branch it continues from, or rebases onto the head of that branch
struct DuckLakeBranchMerge {
	//! The branch, its parent fields name the target and the snapshot of it that the source continues from
	DuckLakeBranchInfo branch;
	//! The name of the target
	string target_name;
	//! The rows the merge replays, those of the branch and the commits a reset kept on a row without a name
	DuckLakeBranchChain source = DuckLakeBranchChain::Main();
	//! Whether the commit rebases the branch
	bool rebase = false;
	//! The branch that takes the rows of the branch
	idx_t moved_to = 0;
	//! The newest snapshot of the source, the snapshot the branch continues from when the source holds none
	idx_t head = 0;
	//! The highest schema version the snapshots of the source recorded, zero when it holds none
	idx_t schema_version = 0;
	//! How far the target has moved since the fork, its snapshots and schema versions the branch lands above
	idx_t snapshot_offset = 0;
	idx_t schema_version_offset = 0;
	//! The schema version of the snapshot the branch continues from, the versions the branch raised lie above it
	idx_t fork_schema_version = 0;
	//! The snapshots the merge replays, oldest first
	vector<DuckLakeMergedSnapshot> snapshots;
	//! The delete files of the branch, read where the snapshots of the branch move
	vector<DuckLakeMergedDeleteFile> delete_files;
	//! The data files of the branch that hold snapshot ids
	vector<DuckLakeMergedDataFile> data_files;
	//! The inlined data tables the branch registered
	vector<DuckLakeMergedInlinedTable> inlined_tables;
	//! The answers of the call by table: the plan leaves out the tables that take main and matches the conflicts
	map<TableIndex, DuckLakeMergeAnswer> answers;
	//! Whether a commit attempt plans the merge with the answers its call applied
	bool commit_attempt = false;
	//! Whether the plan keeps every conflict of the merge, not only the first of each snapshot
	bool collect_conflicts = false;
	//! The conflicts the plan kept, in the order they are listed
	vector<DuckLakeMergeConflict> conflicts;
	//! The tables with the answer both that the target altered since the fork, each with the columns whose bounds in
	//! the files of the branch do not hold at their new type
	map<TableIndex, set<FieldIndex>> target_altered_tables;
	//! The tables the target dropped since the fork, each with the commit that dropped it, kept for the list and
	//! for a merge with answers
	map<TableIndex, idx_t> dropped_tables;

	//! The tables the call gives one answer
	set<TableIndex> TablesWithAnswer(DuckLakeMergeAnswer given) const {
		set<TableIndex> tables;
		for (const auto &answer : answers) {
			if (answer.second == given) {
				tables.insert(answer.first);
			}
		}
		return tables;
	}

	//! The tables the answers of the call leave out of the merge, those that take main
	set<TableIndex> LeftOutTables() const {
		return TablesWithAnswer(DuckLakeMergeAnswer::MAIN);
	}

	//! Whether the rows land on the branch that commits, a merge and a rebase commit on main
	bool LandsOnCommit() const {
		return !rebase && branch.parent_id.GetIndex() == 0;
	}
	//! How a merge or a rebase prints its target, main or branch "dev"
	string Target() const {
		return branch.parent_id.GetIndex() == 0 ? "main" : "branch \"" + target_name + "\"";
	}
	//! The verb that names the operation in the texts of its refusals
	static const char *Verb(bool rebase) {
		return rebase ? "rebase" : "merge";
	}
	const char *Verb() const {
		return Verb(rebase);
	}
};

struct DuckLakeSnapshotTagInfo {
	string name;
	idx_t snapshot_id;
	//! The branch of the tagged snapshot
	idx_t snapshot_branch_id = 0;
	//! NULL when the tagged snapshot is gone or outside the view of the attached branch
	Value snapshot_time;
	//! The snapshot that created the tag, unset until its transaction commits, and the branch of that snapshot
	optional_idx created_snapshot_id;
	idx_t created_branch_id = 0;
	//! NULL when the tag does not expire
	Value expires_at = Value(LogicalType::TIMESTAMP_TZ);
};

//! What the expiries of a transaction delete in a commit attempt
struct DuckLakeExpiry {
	vector<DuckLakeSnapshotInfo> snapshots;
	//! The tags of the attached branch whose expiry time has passed
	vector<DuckLakeSnapshotTagInfo> tags;
};

struct DuckLakeViewColumnTag {
	Identifier column_name;
	string key;
	Value value;
};

struct DuckLakeViewInfo {
	TableIndex id;
	SchemaIndex schema_id;
	string uuid;
	Identifier name;
	string dialect;
	vector<Identifier> column_aliases;
	string sql;
	vector<DuckLakeTag> tags;
	vector<DuckLakeViewColumnTag> column_tags;
};

struct DuckLakeViewColumnTagInfo {
	TableIndex view_id;
	Identifier column_name;
	string key;
	Value value;
};

struct DuckLakeTagInfo {
	idx_t id;
	string key;
	Value value;
};

struct DuckLakeColumnTagInfo {
	TableIndex table_id;
	FieldIndex field_index;
	string key;
	Value value;
};

struct DuckLakeDroppedColumn {
	TableIndex table_id;
	FieldIndex field_id;
};

struct DuckLakeNewColumn {
	TableIndex table_id;
	DuckLakeColumnInfo column_info;
	optional_idx parent_idx;
};

struct DuckLakeCatalogInfo {
	vector<DuckLakeSchemaInfo> schemas;
	vector<DuckLakeTableInfo> tables;
	vector<DuckLakeViewInfo> views;
	vector<DuckLakeMacroInfo> macros;
	vector<DuckLakePartitionInfo> partitions;
	vector<DuckLakeSortInfo> sorts;
};

struct DuckLakeFileData {
	string path;
	string encryption_key;
	idx_t file_size_bytes = 0;
	optional_idx footer_size;
	DeleteFileFormat format = DeleteFileFormat::PARQUET;
	//! The number of rows (for delete files: the deleted rows) and of row groups, if the metadata has them
	optional_idx row_count;
	optional_idx row_group_count;
};

enum class DuckLakeDataType {
	DATA_FILE,
	INLINED_DATA,
	TRANSACTION_LOCAL_INLINED_DATA,
};

struct DuckLakeFileColumnStats {
	string min;
	string max;
	bool has_min = false;
	bool has_max = false;
	bool contains_nan = false;
	bool has_contains_nan = false;
};

struct DuckLakeFileListEntry {
	optional_idx data_file_id;
	DuckLakeFileData file;
	DuckLakeFileData delete_file;
	optional_idx row_id_start;
	optional_idx snapshot_id;
	//! The branch of the add event the lineage reads the file through
	idx_t snapshot_branch_id = 0;
	//! Upper bound filter, we only include rows where _ducklake_internal_snapshot_id <= snapshot_filter
	optional_idx snapshot_filter_max;
	//! Lower bound filter, we only include rows where _ducklake_internal_snapshot_id >= snapshot_filter_min
	optional_idx snapshot_filter_min;
	//! We skip the rows whose _ducklake_internal_snapshot_id is one of these rewrite snapshots
	vector<idx_t> snapshot_filter_excluded;
	//! Upper bound for the dated deletes of an inherited delete file on a branch
	optional_idx delete_snapshot_filter_max;
	//! The delete file a branch chose for the data file, the snapshot of its add event and the branch that wrote it
	DataFileIndex delete_file_id;
	optional_idx delete_file_begin_snapshot;
	idx_t delete_file_branch_id = 0;
	MappingIndex mapping_id;
	DuckLakeDataType data_type = DuckLakeDataType::DATA_FILE;
	//! The partitioning the file was written with and the values of its partition keys, only set by
	//! DuckLakeMetadataManager::ReadFilePartitions
	optional_idx partition_id;
	vector<DuckLakeFilePartition> partition_values;
	//! The data file id
	DataFileIndex file_id;
	//! Inlined file deletions (row positions that have been deleted and stored in the metadata database)
	set<idx_t> inlined_file_deletions;
	//! The snapshots of the inlined file deletions that other branches of the chain wrote, by row position
	unordered_map<idx_t, idx_t> inherited_inlined_deletions;
	//! The snapshots of the inlined file deletions that the attached branch wrote, by row position
	unordered_map<idx_t, idx_t> own_inlined_deletions;
	//! Column min/max values for runtime filter pushdown
	unordered_map<idx_t, DuckLakeFileColumnStats> column_min_max;
	//! The rows of committed inlined data, when they are read before the file list
	shared_ptr<DuckLakeCommittedInlinedRows> inlined_rows;
};

//! An earlier delete file of the view, dating the rows the chosen file copied from it
struct DuckLakeEarlierDeleteFile {
	DuckLakeFileData file;
	//! The begin of the file, the date of its rows when it carries none
	idx_t begin_snapshot;
	//! The bound of its dates, the cap of its writer's segment below the begin of the chosen file
	idx_t snapshot_max;
};

struct DuckLakeDeleteScanEntry {
	DuckLakeFileData file;
	DuckLakeFileData delete_file;
	DuckLakeFileData previous_delete_file;
	//! Whether the files before the delete file date the rows it copied, also where it holds dates of its own
	bool dated_by_earlier_files = false;
	//! The earlier files dating the rows the chosen file copied, read on a branch when it begins in the range
	vector<DuckLakeEarlierDeleteFile> earlier_delete_files;
	idx_t row_count;
	optional_idx row_id_start;
	MappingIndex mapping_id;
	optional_idx snapshot_id;
	//! The snapshot that inserted every row of the data file, unset when its rows carry their own
	optional_idx insert_snapshot;
	//! Whether the data file itself was deleted at snapshot_id
	bool file_deleted = false;
	//! The start of the snapshot range for filtering
	optional_idx start_snapshot;
	//! The end of the snapshot range for filtering
	optional_idx end_snapshot;
	//! The last date of the previous delete file that counts, unset on main and for a file of the attached branch
	optional_idx previous_delete_snapshot_max;
	//! The bound of the rows of an inherited partial data file, its rows past it were never visible
	optional_idx row_snapshot_max;
	//! Data file ID for matching inlined deletions
	DataFileIndex file_id;
	//! Inlined file deletions {row_id -> snapshot_id}
	unordered_map<idx_t, idx_t> inlined_file_deletions;
};

struct DuckLakeFileListExtendedEntry {
	DataFileIndex file_id;
	DataFileIndex delete_file_id;
	DuckLakeFileData file;
	DuckLakeFileData delete_file;
	optional_idx row_id_start;
	optional_idx snapshot_id;
	optional_idx delete_file_begin_snapshot;
	idx_t row_count;
	idx_t delete_count = 0;
	MappingIndex mapping_id;
	DuckLakeDataType data_type = DuckLakeDataType::DATA_FILE;
	//! The branch that registered the inlined data table of the entry, 0 for main and for every other entry
	idx_t registrar_branch_id = 0;
};

struct DuckLakeCompactionBaseFileData {
	DataFileIndex id;
	DuckLakeFileData data;
	idx_t row_count = 0;
	idx_t begin_snapshot = 0;
	optional_idx end_snapshot;
};

//! An inlined deletion of a row of a data file, with the delete file the data file had when it was last visible
struct DuckLakeInlinedFileDeletionEntry {
	DataFileIndex file_id;
	string data_file_path;
	idx_t row_id = 0;
	idx_t begin_snapshot = 0;
	//! Invalid if the data file has no delete file
	DataFileIndex delete_file_id;
	DuckLakeFileData delete_file;
	idx_t delete_file_begin_snapshot = 0;
};

//! End snapshots of deleted inlined row versions, keyed by row id and begin snapshot
using DuckLakeDeletedRowVersions = map<pair<int64_t, int64_t>, int64_t>;

//! An end another branch wrote on a version born on the flushing branch
struct DuckLakeRehomedRowEnd {
	idx_t branch_id;
	idx_t snapshot_id;
};
//! The ends other branches wrote on the versions of a flushed table, keyed by (row_id, begin_snapshot)
using DuckLakeRehomedRowEnds = map<pair<int64_t, int64_t>, vector<DuckLakeRehomedRowEnd>>;

//! The ends on the inlined rows of a flush
struct DuckLakeInlinedRowEnds {
	DuckLakeDeletedRowVersions deleted_rows;
	DuckLakeRehomedRowEnds rehomed_rows;
};

struct DuckLakeFileForCleanup {
	DataFileIndex id;
	string path;
	timestamp_tz_t time;
	//! The size of the file, unknown before 2.0
	optional_idx file_size_bytes;
	//! A linked folder leads to the file, so only its row is removed
	bool behind_link = false;
};

//! A file that the metadata refers to
struct DuckLakeKnownFile {
	string path;
	//! An added file can be a symbolic link, DuckLake itself writes none
	bool can_be_link;
	//! The recorded size, not set for a scheduled file and a file of an open transaction
	optional_idx file_size_bytes;
};

//! The files that a cleanup keeps
struct DuckLakeKnownFiles {
	//! The canonical paths of the files
	unordered_set<string> paths;
	//! The cache of directories that the paths were made with
	optional_ptr<unordered_map<string, string>> directories;
	//! The local files that can be symbolic links, until their targets are collected
	unordered_set<string> possible_links;
	//! The canonical paths of the files that are read through a symbolic link
	unordered_set<string> link_targets;
	//! The recorded sizes of the local files that can be symbolic links, without the files that were found in place
	set<pair<idx_t, string>> recorded_sizes;
	//! Whether a warning has named a file that is missing
	bool logged_missing_file = false;
};

struct DuckLakeCompactionFileData : public DuckLakeCompactionBaseFileData {
	optional_idx row_id_start;
	MappingIndex mapping_id;
	optional_idx partition_id;
	vector<Value> partition_values;
};

struct DuckLakeCompactionDeleteFileData : public DuckLakeCompactionBaseFileData {
	DataFileIndex delete_file_id;
	optional_idx max_snapshot;
};

struct DuckLakeCompactionFileEntry {
	DuckLakeCompactionFileData file;
	// optional_idx
	vector<DuckLakeCompactionDeleteFileData> delete_files;
	optional_idx max_partial_file_snapshot;
	idx_t schema_version;
	//! Schema version used to resolve the file's partition spec.
	optional_idx partition_schema_version;
	//! Inlined file deletions stored in the metadata database rather than delete files.
	set<idx_t> inlined_file_deletions;
	//! Whether this file has any inlined deletions (cheap flag; set for all compaction types).
	bool has_inlined_deletions = false;
	double delete_ratio = 0;
};

struct DuckLakeCompactionEntry {
	vector<DuckLakeCompactionFileEntry> source_files;
	vector<DuckLakeDataFile> written_files;
	optional_idx row_id_start;
	CompactionType type;
};

struct DuckLakeCompactedFileInfo {
	string path;
	DataFileIndex source_id;
	DataFileIndex new_id;
	optional_idx rewrite_snapshot;
	//! Info on delete files, in case the compaction is a delete-rewrite
	string delete_file_path;
	DataFileIndex delete_file_id;
	optional_idx start_snapshot;
	TableIndex table_index;
	optional_idx delete_file_start_snapshot;
	optional_idx delete_file_end_snapshot;
};

struct DuckLakeMergeAdjacentOptions {
	optional_idx min_file_size;
	optional_idx max_file_size;
	//! If set, only files written at or after this timestamp are considered for compaction
	Value newer_than;
	//! If set, only files written before this timestamp are considered for compaction
	Value older_than;
};

struct DuckLakeFileSizeOptions : public DuckLakeMergeAdjacentOptions {
	DuckLakeFileSizeOptions(const DuckLakeMergeAdjacentOptions &options, idx_t target_file_size)
	    : DuckLakeMergeAdjacentOptions(options), target_file_size(target_file_size) {
	}

	idx_t target_file_size;
};

struct DuckLakeTableSizeInfo {
	SchemaIndex schema_id;
	TableIndex table_id;
	string table_name;
	string table_uuid;
	idx_t file_size_bytes = 0;
	idx_t delete_file_size_bytes = 0;
	idx_t file_count = 0;
	idx_t delete_file_count = 0;
};

struct DuckLakePath {
	string path;
	bool path_is_relative;
};

//! A data file or delete file with its path as its row stores it
struct DuckLakeBranchFile {
	DataFileIndex id;
	TableIndex table_id;
	DuckLakePath path;
};

//! The files a branch drop removes, those no branch but the dropped ones names
struct DuckLakeBranchFiles {
	vector<DuckLakeBranchFile> data_files;
	vector<DuckLakeBranchFile> delete_files;
};

struct DuckLakeSnapshotCommit {
	//! Author of the commit
	Value author;
	//! The commit message for the snapshot
	Value commit_message;
	//! Additional extra info about the commit
	Value commit_extra_info;
	//! If the user set the commit info for the snapshot
	bool is_commit_info_set = false;
};

//! A commit as a cherry pick reads it in the lineage of a named branch or a revert in the lineage of its attach
struct DuckLakePickedCommit {
	//! Whether the commit is undone on the lineage that holds it, a cherry pick writes it to another one
	bool revert = false;
	//! The stored name of the branch and the chain it reads
	string branch_name;
	DuckLakeBranchChain chain = DuckLakeBranchChain::Main();
	//! The snapshot of the commit under the branch that owns it
	DuckLakeSnapshot snapshot;
	//! Whether an expiry removed the snapshot row, the changes row outlives it
	bool snapshot_expired = false;
	//! The branch that owns the snapshot before it in the chain, unset for the first snapshot of a lineage
	optional_idx previous_branch_id;
	//! Whether the call found the snapshot rows of the commit, of its range and of the snapshot before it
	bool snapshots_found = false;
	//! The change list, author, message and extra info of the commit
	string changes_made;
	DuckLakeSnapshotCommit commit_info;
	//! The commits behind it that its call takes with it as one range, oldest first, none for a call of one commit
	vector<DuckLakePickedCommit> range;
	//! The snapshots a revert undoes, the reverts that stand at its call and the snapshots they undid
	set<idx_t> standing_reverts;
	//! The tables that DuckDB 1.4 or older compacted behind a reverted commit, each with the first snapshot of these
	map<TableIndex, idx_t> compacted_tables;

	//! The last commit of the call
	const DuckLakePickedCommit &Last() const {
		return range.empty() ? *this : range.back();
	}
	//! The commit of the call that holds the snapshot, the first one for a row that a merged file dates before it
	const DuckLakePickedCommit &At(idx_t snapshot_id) const {
		return snapshot_id <= snapshot.snapshot_id ? *this : range[snapshot_id - snapshot.snapshot_id - 1];
	}
	const char *FunctionName() const {
		return revert ? "ducklake_revert" : "ducklake_cherry_pick";
	}
	const char *Operation() const {
		return revert ? "revert" : "cherry pick";
	}
};

//! A column or a nested field of a table as its column row holds it
struct DuckLakeColumnRow {
	Identifier name;
	LogicalType type;
	//! The field that holds it, unset for a column
	optional_idx parent_column;
	//! The value a scan fills in for the rows of a file that does not hold it
	Value initial_default;
};

struct DuckLakeConfigOption {
	DuckLakeTag option;
	//! schema_id, if scoped to a schema
	SchemaIndex schema_id;
	//! table_id, if scoped to a table
	TableIndex table_id;
};

//! What a config option held before a transaction set it, so a rollback can put it back
struct DuckLakeConfigOptionUndo {
	//! the option as written, whose value the undo compares against
	DuckLakeConfigOption option;
	string previous_value;
	bool was_set = false;
	bool reset = false;
	//! the rows the option is expected to have in the metadata after this change
	idx_t metadata_rows = 0;
};

struct DuckLakeNameMapColumnInfo {
	idx_t column_id;
	string source_name;
	FieldIndex target_field_id;
	bool hive_partition = false;
	optional_idx parent_column;
};

struct DuckLakeColumnMappingInfo {
	TableIndex table_id;
	MappingIndex mapping_id;
	string map_type;
	vector<DuckLakeNameMapColumnInfo> map_columns;
};

} // namespace duckdb
