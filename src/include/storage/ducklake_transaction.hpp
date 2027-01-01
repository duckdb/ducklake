//===----------------------------------------------------------------------===//
//                         DuckDB
//
// storage/ducklake_transaction.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "ducklake_macro_entry.hpp"
#include "duckdb/catalog/catalog.hpp"
#include "duckdb/main/database.hpp"
#include "common/ducklake_commit_outcome.hpp"
#include "common/ducklake_data_file.hpp"
#include "common/ducklake_snapshot.hpp"
#include "duckdb/common/case_insensitive_map.hpp"
#include "duckdb/common/types/value_map.hpp"
#include "duckdb/main/client_context_state.hpp"
#include "duckdb/main/context.hpp"
#include "duckdb/main/connection.hpp"
#include "duckdb/transaction/transaction.hpp"
#include "storage/ducklake_catalog_set.hpp"
#include "storage/ducklake_inlined_data.hpp"
#include "storage/ducklake_metadata_manager.hpp"

#include <chrono>

namespace duckdb {
struct NewMacroInfo;
class DuckLakeCatalog;
class DuckLakeCatalogSet;
class DuckLakeInitializer;
class DuckLakeMetadataManager;
class DuckLakeSchemaEntry;
class DuckLakeTableEntry;
class DuckLakeViewEntry;
struct DuckLakeNewGlobalStats;
struct DuckLakeTableStats;
struct SnapshotChangeInfo;
struct SnapshotChangeInformation;
struct TransactionChangeInformation;
struct NewDataInfo;
struct NewTableInfo;
struct NewNameMapInfo;
struct CompactionInformation;
struct DuckLakePath;
struct DuckLakeCommitState;
struct DuckLakeSchemaCacheEntry;
class DuckLakeSchemaPinState;
class DuckLakeFieldId;
class DuckLakeTransactionState;

//! Marks connections DuckLake opens internally
class DuckLakeInternalConnectionState : public ClientContextState {
public:
	static constexpr const char *KEY = "ducklake_internal_connection";
};

//! Marks the connection that runs the steps of a CHECKPOINT with the catalog it was called on
class DuckLakeCheckpointState : public ClientContextState {
public:
	static constexpr const char *KEY = "ducklake_checkpoint";
	explicit DuckLakeCheckpointState(const DuckLakeCatalog &catalog) : catalog(catalog) {
	}
	const DuckLakeCatalog &catalog;
};

//! Marks the connection that switches the branch of a DuckLake with the catalog that is attached
class DuckLakeSwitchBranchState : public ClientContextState {
public:
	static constexpr const char *KEY = "ducklake_switch_branch";
	explicit DuckLakeSwitchBranchState(const DuckLakeCatalog &catalog) : catalog(catalog) {
	}
	const DuckLakeCatalog &catalog;
};

struct FlushedInlinedTableInfo {
	DuckLakeInlinedTableInfo inlined_table;
	idx_t flush_snapshot_id;
	//! A flush that writes no file leaves no rows to delete
	bool wrote_files = true;
	//! The ends of other branches on the moved versions, rehomed as deletion rows of the written files
	vector<DuckLakeRehomedEnd> rehomed_ends;
};

//! The inlined file deletions of a table that a flush moved to delete files
struct FlushedInlinedFileDeletions {
	idx_t flush_snapshot_id;
	//! The data files a flush on a branch wrote a delete file for, a flush of main names none
	set<DataFileIndex> data_files;
};

struct DroppedDataFileStats {
	idx_t row_count = 0;
	idx_t file_size_bytes = 0;
};

//! The result of dropping a transaction-local data file of a table
enum class LocalFileDropResult {
	DROPPED,
	//! The file holds rows flushed from earlier snapshots, which keep their history
	KEEPS_HISTORY,
	//! The table has no such transaction-local file
	NOT_FOUND
};

struct LocalTableDataChanges {
	vector<DuckLakeDataFile> new_data_files;
	unique_ptr<DuckLakeInlinedData> new_inlined_data;
	unordered_map<string, vector<DuckLakeDeleteFile>> new_delete_files;
	identifier_map_t<unique_ptr<DuckLakeInlinedDataDeletes>> new_inlined_data_deletes;
	unique_ptr<DuckLakeInlinedFileDeletes> new_inlined_file_deletes;
	vector<DuckLakeCompactionEntry> compactions;
	//! The source files of the compactions
	set<DataFileIndex> compacted_files;
	bool IsEmpty() const;
	//! Whether the changes add data files or inlined rows to the table
	bool HasNewData() const;
	void AddWrittenFiles(vector<string> &data_files, vector<string> &other_files, bool include_added_files) const;
};

class LocalTableChangeIterationHelper {
public:
	LocalTableChangeIterationHelper(mutex &changes_lock, const map<TableIndex, LocalTableDataChanges> &changes_p)
	    : lock(changes_lock), changes(changes_p) {
	}

	map<TableIndex, LocalTableDataChanges>::const_iterator begin() const { // NOLINT
		return changes.begin();
	}
	map<TableIndex, LocalTableDataChanges>::const_iterator end() const { // NOLINT
		return changes.end();
	}

private:
	unique_lock<mutex> lock;
	const map<TableIndex, LocalTableDataChanges> &changes;
};

struct DuckLakeNewGlobalStats {
	DuckLakeTableStats stats;
	bool initialized = false;
	//! Whether the table has a stats row, which a commit of a 2.0 catalog reads before it writes one
	bool stats_row_exists = true;
	//! The row counter the commit read, set when it numbers rows
	optional_idx row_id_base;
};

struct LocalTableChanges {
public:
	void Clear();
	bool HasChanges() const;
	LocalTableChangeIterationHelper Changes() const;
	void CleanupFiles(DatabaseInstance &db);
	void CleanupFiles(ClientContext &context, TableIndex table_id);
	//! Forgets the changes of a table, the files stay
	void Forget(TableIndex table_id);
	//! Lists a file ahead of its creation, an orphan cleanup of the DuckDB instance keeps it from then on
	void AddPendingFile(const string &path);
	//! Lists a file that the transaction stores a new path for, an orphan cleanup keeps it like an added file
	void AddMovedFile(const string &path);
	void GetWrittenFiles(vector<string> &result, bool include_added_files) const;
	bool HasTransactionLocalInserts(TableIndex table_id) const;
	bool HasTransactionInlinedData(TableIndex table_id) const;
	vector<DuckLakeDataFile> GetTransactionLocalFiles(TableIndex table_id) const;
	shared_ptr<DuckLakeInlinedData> GetTransactionLocalInlinedData(ClientContext &context, TableIndex table_id) const;
	LocalFileDropResult TryDropTransactionLocalFile(ClientContext &context, TableIndex table_id, const string &path);
	void AppendFiles(TableIndex table_id, vector<DuckLakeDataFile> files);
	void AppendDeleteFiles(TableIndex table_id, const string &data_file_path, vector<DuckLakeDeleteFile> files);
	void AppendInlinedData(ClientContext &context, TableIndex table_id, unique_ptr<DuckLakeInlinedData> new_data);
	void AddNewInlinedDeletes(TableIndex table_id, const Identifier &table_name, set<idx_t> new_deletes);
	void DeleteFromLocalInlinedData(ClientContext &context, DuckLakeTableEntry &table, set<idx_t> new_deletes);
	void SetOutdatedStatsTable(TableIndex table_id, DuckLakeTableEntry &table);
	//! Recompute the inlined column stats that deletes left outdated
	void RecomputeOutdatedStats(ClientContext &context);
	void AddColumnToLocalInlinedData(ClientContext &context, TableIndex table_id, const LogicalType &new_column_type,
	                                 FieldIndex new_field_index, const Value &default_value);
	void RemoveColumnFromLocalInlinedData(ClientContext &context, TableIndex table_id,
	                                      LogicalIndex removed_column_index, const DuckLakeFieldId &field_id);
	//! Records what the files written before the fields were added read for them
	void AddFieldsToLocalFiles(TableIndex table_id, const DuckLakeTableEntry &table, const set<FieldIndex> &fields);
	optional_ptr<DuckLakeInlinedDataDeletes> GetInlinedDeletes(TableIndex table_id, const Identifier &table_name) const;
	void AddNewInlinedFileDeletes(TableIndex table_id, idx_t file_id, set<idx_t> new_deletes);
	//! Returns false without adding it when one of its source files is already compacted
	bool AddCompaction(TableIndex table_id, DuckLakeCompactionEntry entry);
	set<DataFileIndex> GetCompactedFiles(TableIndex table_id) const;
	set<TableIndex> GetCompactedTables() const;
	bool HasLocalDeletes(TableIndex table_id) const;
	bool HasLocalDeleteForFile(TableIndex table_id, const string &path) const;
	bool HasAnyLocalChanges(TableIndex table_id) const;

	//! The latest delete file the transaction wrote for a committed data file
	bool GetLocalDeleteFile(TableIndex table_id, const string &path, DuckLakeDeleteFile &result) const;
	bool GetLocalDeleteForFile(TableIndex table_id, const string &path, DuckLakeFileData &result,
	                           optional_idx &begin_snapshot) const;
	bool HasLocalInlinedFileDeletes(TableIndex table_id) const;

	void GetLocalInlinedFileDeletesForFile(TableIndex table_id, idx_t file_id, set<idx_t> &result) const;

	void TransactionLocalDelete(ClientContext &context, TableIndex table_id, const string &data_file_path,
	                            DuckLakeDeleteFile delete_file);
	void AddDeletes(ClientContext &context, TableIndex table_id, vector<DuckLakeDeleteFile> files);
	//! Whether the transaction wrote a delete file for the data file
	bool HasDeleteFileFor(const string &data_file_path) const;
	bool HasDatedNewDeletes() const;
	//! Whether a delete file of the changes was written by a delete
	bool HasRegularDeleteFiles() const;
	void SetDeleteCommitSnapshot(ClientContext &context, DuckLakeTransaction &transaction, idx_t commit_snapshot);
	static void AddDeletesToMap(ClientContext &context, vector<DuckLakeDeleteFile> new_deletes,
	                            unordered_map<string, vector<DuckLakeDeleteFile>> &delete_file_map);

private:
	//! Whether the predicate holds for a delete file of the changes
	bool HasDeleteFile(const std::function<bool(const DuckLakeDeleteFile &)> &predicate) const;

	optional_ptr<LocalTableDataChanges> Find(TableIndex table_id);
	optional_ptr<const LocalTableDataChanges> Find(TableIndex table_id) const;

private:
	mutable mutex lock;
	map<TableIndex, LocalTableDataChanges> changes;
	//! The files that were created before a change could name them
	vector<string> pending_files;
	//! The files whose rows get a new path
	vector<string> moved_files;
};

struct SnapshotAndStats {
	vector<DuckLakeGlobalStatsInfo> stats;
	DuckLakeSnapshot snapshot;
};

struct DuckLakeRetryConfig {
	idx_t max_retry_count = 10;
	idx_t retry_wait_ms = 100;
	double retry_backoff = 1.5;

	static DuckLakeRetryConfig FromContext(ClientContext &context);
	//! The wait of an attempt, never longer than the milliseconds left
	idx_t WaitMs(idx_t attempt, idx_t remaining_ms, double multiplier = 1.0) const;
};

class DuckLakeTransaction : public Transaction, public enable_shared_from_this<DuckLakeTransaction> {
	friend class DuckLakeTransactionState;
	friend class DuckLakeInitializer;

public:
	DuckLakeTransaction(DuckLakeCatalog &ducklake_catalog, TransactionManager &manager, Context &context,
	                    MetaTransaction &meta_transaction);
	~DuckLakeTransaction() override;

public:
	virtual void Start();
	virtual void Commit(ClientContext &context);
	virtual void Rollback();

	//! Returns true if `message` indicates a retryable conflict (PK/unique/conflict/concurrent).
	static bool RetryOnError(const string &message);

	DuckLakeCatalog &GetCatalog() {
		return ducklake_catalog;
	}
	DuckLakeMetadataManager &GetMetadataManager() {
		return *metadata_manager;
	}

	//! The author, the message and the extra info that the commit of the transaction would take now
	DuckLakeSnapshotCommit GetCommitInfo();
	//! Execute SQL on the metadata connection without placeholder substitution or metadata-manager wrapping.
	unique_ptr<QueryResult> ExecuteRaw(string query);
	//! Runs a read outside the metadata transaction, on a connection that sees every commit made so far
	unique_ptr<QueryResult> ExecuteRawAtHead(string query);
	//! Execute a statement on the metadata connection, logged with its query text like ExecuteRaw.
	unique_ptr<QueryResult> ExecuteStatement(unique_ptr<SQLStatement> statement);
	Connection &GetConnection();
	//! Opens another metadata connection without starting a metadata transaction or reporting through DuckLakeMetadata
	unique_ptr<Connection> NewMetadataConnection();
	//! Releases the metadata transaction until the next metadata access
	void ReleaseMetadataTransaction();

	//! Pins the entry until the transaction ends and returns the entry the running query reads for the schema version
	shared_ptr<DuckLakeSchemaCacheEntry> PinSchemaCacheEntry(idx_t schema_version,
	                                                         shared_ptr<DuckLakeSchemaCacheEntry> entry);
	//! The entry that the running query reads for the schema version, if it has pinned one
	shared_ptr<DuckLakeSchemaCacheEntry> GetQuerySchemaCacheEntry(idx_t schema_version);

	DuckLakeSnapshot GetSnapshot();
	//! Pins the snapshot that the transaction operates on
	void SetSnapshot(DuckLakeSnapshot new_snapshot);
	//! The snapshot written by the commit of this transaction, invalid if it did not write one
	DuckLakeSnapshot GetCommittedSnapshot() const;
	//! The ids that the commit gave the tables and views the transaction created, by their transaction-local id
	const ducklake_entry_oids_t &GetCommittedEntryOids() const;
	//! The options that the commit gave the tables the transaction created or altered
	const vector<DuckLakeConfigOption> &GetCommittedTableOptions() const;
	DuckLakeSnapshot GetSnapshot(optional_ptr<BoundAtClause> at_clause,
	                             SnapshotBound bound = SnapshotBound::TIME_TRAVEL,
	                             optional_ptr<ClientContext> context = nullptr);
	//! The newest snapshot that the transaction sees, also when the catalog is opened at a fixed snapshot
	idx_t GetNewestVisibleSnapshotId();
	//! What is known of the metadata that the transaction sees, for a reader of tables that load in blocks
	DuckLakeTableBlocks::MetadataView GetMetadataView();
	//! The same with all that a comparison with a transaction beside this one needs
	DuckLakeTableBlocks::MetadataView ReadMetadataView();
	//! How many loads of tables in blocks the active query has made at the schema version
	idx_t GetBlockLoads(idx_t schema_version);
	void CountBlockLoad(idx_t schema_version);
	//! Whether the transaction has read its latest snapshot
	bool HasLatestSnapshot();
	//! Fails behind a read once the row of the attached branch is gone, allow_missing passes a dropped branch
	void VerifyAttachedBranchRow(bool allow_missing = false);
	//! The same check on branch rows the caller has listed, without them it lists the branches itself
	void VerifyAttachedBranchRowIn(optional_ptr<const vector<DuckLakeBranchInfo>> listed, bool allow_missing = false);

	static DuckLakeTransaction &Get(ClientContext &context, Catalog &catalog);

	void CreateEntry(unique_ptr<CatalogEntry> entry);
	void DropEntry(ClientContext &context, CatalogEntry &entry);
	bool IsDeleted(CatalogEntry &entry);
	bool IsRenamed(CatalogEntry &entry);
	//! Whether the transaction dropped or renamed the committed table of the id
	bool HidesTable(TableIndex table_id) const;
	optional_ptr<CatalogEntry> GetLocalEntryById(SchemaIndex schema_id);
	optional_ptr<CatalogEntry> GetLocalEntryById(TableIndex table_id);
	//! The table of the id as the transaction holds it, its own version or else the committed entry of the id
	optional_ptr<CatalogEntry> GetLatestEntryById(TableIndex table_id);

	void AlterEntry(CatalogEntry &old_entry, unique_ptr<CatalogEntry> new_entry);

	DuckLakeCatalogSet &GetOrCreateTransactionLocalEntries(CatalogEntry &entry);
	optional_ptr<DuckLakeCatalogSet> GetTransactionLocalSchemas();
	optional_ptr<CatalogEntry> GetTransactionLocalSchema(optional_ptr<const DuckLakeSchemaEntry> parent,
	                                                     const Identifier &name);
	vector<reference<DuckLakeSchemaEntry>> GetTransactionLocalChildSchemas(const DuckLakeSchemaEntry &parent);
	optional_ptr<DuckLakeCatalogSet> GetTransactionLocalEntries(CatalogType type, SchemaIndex schema_id);
	optional_ptr<CatalogEntry> GetTransactionLocalEntry(CatalogType catalog_type, SchemaIndex schema_id,
	                                                    const Identifier &entry_name);
	void AddPendingFile(const string &path);
	void AddMovedFile(const string &path);
	void GetWrittenFiles(vector<string> &result) const;
	vector<DuckLakeDataFile> GetTransactionLocalFiles(TableIndex table_id) const;
	shared_ptr<DuckLakeInlinedData> GetTransactionLocalInlinedData(ClientContext &context, TableIndex table_id) const;
	LocalFileDropResult TryDropTransactionLocalFile(ClientContext &context, TableIndex table_id, const string &path);
	bool HasTransactionLocalInserts(TableIndex table_id) const;
	bool HasTransactionInlinedData(TableIndex table_id) const;
	void AppendFiles(TableIndex table_id, vector<DuckLakeDataFile> files);
	void AddDeletes(ClientContext &context, TableIndex table_id, vector<DuckLakeDeleteFile> files);
	bool AddCompaction(TableIndex table_id, DuckLakeCompactionEntry entry);
	//! Source files of the compactions recorded earlier in this transaction
	set<DataFileIndex> GetCompactedFiles(TableIndex table_id) const;

	MappingIndex AddNameMap(unique_ptr<DuckLakeNameMap> name_map);
	shared_ptr<const DuckLakeNameMap> GetMappingById(MappingIndex mapping_id);
	//! Queue a name map cache invalidation that should only be applied after this transaction commits.
	void DeferNameMapCacheInvalidation(MappingIndex mapping_id);

	void AppendInlinedData(ClientContext &context, TableIndex table_id, unique_ptr<DuckLakeInlinedData> collection);
	void SetRequiresNewInlinedTable(bool requires_new);
	bool GetRequiresNewInlinedTable() const;
	void AddNewInlinedDeletes(TableIndex table_id, const Identifier &table_name, set<idx_t> new_deletes);
	void DeleteFromLocalInlinedData(ClientContext &context, DuckLakeTableEntry &table, set<idx_t> new_deletes);
	void AddColumnToLocalInlinedData(ClientContext &context, TableIndex table_id, const LogicalType &new_column_type,
	                                 FieldIndex new_field_index, const Value &default_value = Value());
	void RemoveColumnFromLocalInlinedData(ClientContext &context, TableIndex table_id,
	                                      LogicalIndex removed_column_index, const DuckLakeFieldId &field_id);
	optional_ptr<DuckLakeInlinedDataDeletes> GetInlinedDeletes(TableIndex table_id, const Identifier &table_name) const;

	//! Add inlined file deletions (deletions from parquet files stored in metadata)
	void AddNewInlinedFileDeletes(TableIndex table_id, idx_t file_id, set<idx_t> new_deletes);
	//! Get all inlined file deletions for commit

	void DropSchema(DuckLakeSchemaEntry &schema);
	void DropTable(ClientContext &context, DuckLakeTableEntry &table);
	void DropView(DuckLakeViewEntry &view);
	void DropScalarMacro(DuckLakeScalarMacroEntry &macro);
	void DropTableMacro(DuckLakeTableMacroEntry &macro);
	void DropFile(TableIndex table_id, DataFileIndex data_file_id, string path, idx_t row_count, idx_t file_size_bytes);
	//! Record that a delete predicate was evaluated against a table, even if no rows matched
	void MarkDeleteAttempted(TableIndex table_id);

	//! The snapshots the criterion selects that no tag protects, as the transaction sees them
	vector<DuckLakeSnapshotInfo> ExpirableSnapshots(const DuckLakeSnapshotFilter &filter);
	//! Expires the snapshots the criterion selects and returns them
	vector<DuckLakeSnapshotInfo> ExpireSnapshots(const DuckLakeSnapshotFilter &filter);
	//! Whether the commit writes a snapshot for the expiry of the transaction
	bool ExpiresSnapshotsOnCommit() const;
	void RemoveFilesScheduledForCleanup(const vector<DuckLakeFileForCleanup> &files);
	//! Whether the metadata transaction expired snapshots, which a rollback restores
	bool ExpiredSnapshotsInMetadataTransaction();
	//! Whether statements of this transaction wrote to its metadata transaction
	bool WroteMetadata();
	void MarkMetadataWritten();
	//! Whether this transaction created the DuckLake, which no other transaction writes before it commits
	bool CreatedCatalog() const;
	void MarkCatalogCreated();
	//! Whether this transaction migrated the DuckLake and has not committed every step
	bool MigratedCatalog() const;
	void MarkCatalogMigrated();
	//! Marks the inlined data flushed up to the snapshot, the commit deletes its rows and the rehomed ends
	void MarkInlinedDataForDeletion(DuckLakeInlinedTableInfo inlined_table, idx_t flush_snapshot_id, bool wrote_files,
	                                vector<DuckLakeRehomedEnd> rehomed_ends);
	bool InlinedTableFlushed(const Identifier &table_name);
	//! Marks the inlined file deletions of the table flushed up to the snapshot, on a branch those of the data files
	void MarkInlinedFileDeletionsFlushed(TableIndex table_id, idx_t flush_snapshot_id,
	                                     set<DataFileIndex> data_files = {});
	bool InlinedFileDeletionsFlushed(TableIndex table_id);
	//! Marks that the transaction plans a flush through an attach at a branch, a flush that is not alone is refused
	void MarkBranchFlush(ClientContext &context);
	bool HoldsBranchFlush();
	//! Marks that the running query lists a table of the attached branch, a listing behind a flush is refused
	void MarkBranchListing();
	//! Refuses what a transaction that flushes on a branch holds beside its flush
	[[noreturn]] void ThrowBranchFlushNotAlone() const;
	//! Marks the inlined deletions of data files that left the catalog, they are deleted after the commit
	void MarkUnlistedFileDeletions(TableIndex table_id);

	bool ChangesMade() const;
	//! Whether the transaction holds writes, also the options, expiries, cleanups and flushes that write no snapshot
	bool HasPendingWrites();
	//! The name of the database when the transaction started
	const Identifier &GetNameAtStart() const {
		return name_at_start;
	}
	//! Whether the DuckLake supports branches, a REST catalog can hold a stale version, so its server answers
	bool SupportsBranches() const;
	//! Whether an attach at a branch can write, a catalog that shows concurrent commits must commit each statement
	bool SupportsBranchWrites() const;
	//! Refuses the writes of an attach at a branch that cannot write
	[[noreturn]] void ThrowUnsupportedBranchWrites() const;
	//! The files of the transaction were written by a client of a REST server, which cleans them up itself
	void SetFilesOwnedByClient();
	bool FilesOwnedByClient() const;
	//! What is known about the publication of the commit, also after it failed
	DuckLakeCommitOutcome GetCommitOutcome() const;
	//! Whether the commit wrote its changes to the metadata, also if it failed after that
	bool IsPublished() const {
		return GetCommitOutcome() == DuckLakeCommitOutcome::PUBLISHED;
	}
	//! Moves the outcome of the commit to what an attempt reports, never back: PUBLISHED is final
	void ReportCommitOutcome(DuckLakeCommitOutcome reported);
	bool SchemaChangesMade() const;
	idx_t GetLocalCatalogId();
	//! The next column id of a table that existed before the transaction, read once and kept until it ends
	idx_t ReadNextColumnId(TableIndex table_id);
	//! The next column id the transaction read for the table, set once the table numbered a column from it
	optional_idx NumberedFrom(const DuckLakeTableEntry &table);
	static bool IsTransactionLocal(idx_t id) {
		return id >= DuckLakeConstants::TRANSACTION_LOCAL_ID_START;
	}
	void SetConfigOption(const DuckLakeConfigOption &option);
	void ResetConfigOption(const DuckLakeConfigOption &option);

	void SetCommitMessage(const DuckLakeSnapshotCommit &option);
	//! The initial default of the column that the next ADD COLUMN or ADD FIELD adds, set by the REST server
	void SetInitialDefault(Value value) {
		initial_default = std::move(value);
	}
	Value TakeInitialDefault() {
		Value result = std::move(initial_default);
		initial_default = Value();
		return result;
	}

	void CreateSnapshotTag(const string &name, idx_t snapshot_id, const Value &expires_at);
	void DropSnapshotTag(const string &name);
	//! Moves a live tag to the snapshot, when it names the expected snapshot if one is given
	void ReplaceSnapshotTag(const string &name, idx_t snapshot_id, optional_idx expected_snapshot_id);
	//! Gives a live tag another expiry time, NULL when it does not expire
	void SetSnapshotTagExpiry(const string &name, const Value &expires_at);
	//! The live snapshot tags, with the changes of this transaction
	vector<DuckLakeSnapshotTagInfo> GetSnapshotTags();
	//! Creates a branch that continues from the snapshot of the attached branch
	void CreateBranch(const string &name, idx_t parent_branch_snapshot);
	//! Creates a branch that continues from the snapshot an AT clause names in the chain of a branch, or from its head
	void CreateBranch(const string &name, const string &from_branch, optional_ptr<const BoundAtClause> at_clause);
	//! Drops the branch of the name unless it is main, a named branch continues from it or this transaction reset it
	void DropBranch(const string &name, optional_idx expected_branch_id = optional_idx());
	//! Moves the name of a branch to a new branch at the snapshot of the AT clause in its lineage, at the expected head
	void ResetBranch(const string &name, const BoundAtClause &at_clause, optional_idx expected_snapshot_id);
	//! The snapshots a merge of the branch gives into_branch, empty for main, the commit merges unless it is a dry run
	vector<DuckLakeMergedSnapshot> MergeBranch(const string &name, const string &into_branch, bool dry_run,
	                                           bool changes_made, const map<TableIndex, DuckLakeMergeAnswer> &answers);
	//! The snapshots a rebase of the branch moves above the head of main, the commit rebases unless it is a dry run
	vector<DuckLakeMergedSnapshot> RebaseBranch(const string &name, bool dry_run, bool changes_made);
	//! The plan of a merge of the branch with every conflict it meets on main, nothing is merged
	DuckLakeBranchMerge MergeConflicts(const string &name, const string &into_branch);
	//! Whether the transaction changed or is to change anything besides the branches it merges or rebases
	bool ChangesMadeBesidesMerges() const;
	//! Gives the name of the branch this transaction merges to a new branch where the merge lands
	void KeepMergedBranch();
	//! The committed branches this transaction has not dropped or reset, ordered by id, then the branches it creates
	vector<DuckLakeBranchInfo> GetBranches();
	//! Binds a cherry pick or a revert, resolves the chain its commit is read over and returns the commit unread
	shared_ptr<DuckLakePickedCommit> BindPickedCommit(const string &branch_name, idx_t snapshot_id, bool revert);
	//! Reads the bound commit, with an end its range as well, over its chain, fails unless it is picked or reverted
	void ReadPickedCommit(DuckLakePickedCommit &commit, optional_idx end_snapshot_id);
	//! Refuses a revert whose snapshots this transaction expired, fails when the branch or a found snapshot row is gone
	void CheckPickedSource(const DuckLakePickedCommit &commit);
	//! Notes that the client plans a call of the function, fails in a shared transaction or while a noted query runs
	void PlanPickAlone(ClientContext &context, const string &function_name);
	//! Whether a query that planned a cherry pick or a revert still runs in this transaction
	bool QueryPlannedPick();
	//! Notes that the client bound a function or a scan, its query fails while another client runs a pick or a revert
	void BindWithoutPick(ClientContext &context, const string &function_name);
	//! Whether the error refuses a function or a scan because a cherry pick or a revert runs beside it
	static bool IsRefusedBesidePick(const std::exception &ex);
	//! Notes that the steps of a call of the function begin to run, the transaction commits only once it is recorded
	void BeginPick(const string &function_name);
	//! Records a pick or a revert, refuses a revert whose snapshots this transaction expired, keeps the info of a pick
	void AddPickedCommit(const DuckLakePickedCommit &commit);
	//! Whether this transaction picked or reverted a commit, whose snapshots every attempt of its commit reads
	bool HasPickedCommits() const;
	//! Fails with the reason a commit is not picked or reverted
	[[noreturn]] static void ThrowCannotCherryPick(const DuckLakePickedCommit &commit, const string &reason);
	//! The branches this transaction creates in the order of their creation
	const vector<DuckLakeBranchInfo> &GetNewBranches() const;
	//! The committed branches this transaction drops or resets
	vector<DuckLakeBranchInfo> GetDroppedBranches();
	//! Whether this transaction resets the branch of the name
	bool ResetsBranch(const string &name);

	//! The catalog of the attached metadata database
	Catalog &GetMetadataCatalog();
	Identifier GetDefaultSchemaName();

	bool HasLocalDeletes(TableIndex table_id) const;
	bool HasLocalDeleteForFile(TableIndex table_id, const string &path) const;
	bool GetLocalDeleteFile(TableIndex table_id, const string &path, DuckLakeDeleteFile &result) const;
	bool GetLocalDeleteForFile(TableIndex table_id, const string &path, DuckLakeFileData &delete_file,
	                           optional_idx &begin_snapshot) const;
	void TransactionLocalDelete(ClientContext &context, TableIndex table_id, const string &data_path,
	                            DuckLakeDeleteFile delete_file);

	bool HasLocalInlinedFileDeletes(TableIndex table_id) const;
	void GetLocalInlinedFileDeletesForFile(TableIndex table_id, idx_t file_id, set<idx_t> &result) const;

	bool HasDroppedFiles() const;
	const map<DataFileIndex, string> &GetDroppedFiles() const;
	const set<TableIndex> &GetTablesDeletedFrom() const;
	const set<TableIndex> &GetTablesDeleteAttempted() const;
	const vector<FlushedInlinedTableInfo> &GetFlushedInlinedTables() const;
	const map<TableIndex, FlushedInlinedFileDeletions> &GetFlushedInlinedFileDeletions() const;
	const DuckLakeNameMapSet &GetNewNameMaps() const {
		return new_name_maps;
	}
	bool FileIsDropped(DataFileIndex file_id) const;
	//! Check if there are any uncommitted changes for this table (inserts, deletes, or dropped files)
	bool HasAnyLocalChanges(TableIndex table_id) const;
	//! Whether the files of the table may have changed since the running query was planned
	bool FilesMayHaveChanged(TableIndex table_id) const;

	string GenerateUUID() const;
	static string GenerateUUIDv7();

	const LocalTableChanges &GetLocalChanges() const;
	//! Returns the current version of the catalog:
	//! If there are no uncommitted changes, this is the catalog version of the loaded schema set of the snapshot.
	//! Otherwise, it is an id that is incremented whenever the schema changes (not stored between restarts)
	idx_t GetCatalogVersion();
	//! The committed view, or a copy of it with its own binding once this transaction changed the schema
	DuckLakeViewEntry &GetTransactionView(DuckLakeViewEntry &view);

	void RunCommitLoop(ClientContext &context, DuckLakeSnapshot transaction_snapshot,
	                   const TransactionChangeInformation &transaction_changes,
	                   const DuckLakeRetryConfig &retry_config);
	//! Applies a commit that the server made, the next file id of the committed snapshot is the key of its stats
	void ApplyServerSideCommit(idx_t schema_version, optional_idx committed_next_file_id = optional_idx());
	//! Removes the files that this transaction wrote
	void CleanupFiles();
	//! Post-commit cleanup of empty inlined-data tables superseded by later schema versions.
	void DropEmptySupersededInlinedTablesClientSide();
	//! Uses a fresh transaction to observe committed flushes
	void DeleteUnreachableInlinedRowsAfterCommit();
	void ReportPostCommitError(const string &message);

	static DuckLakeGlobalStatsInfo ConvertNewGlobalStats(TableIndex table_id,
	                                                     const DuckLakeNewGlobalStats &new_global_stats);

	static DuckLakeFileInfo BuildDataFileInfo(const DuckLakeDataFile &file, DuckLakeCommitState &commit_state,
	                                          TableIndex table_id, optional_idx row_id_start);

	static void AddTableChanges(TableIndex table_id, const LocalTableDataChanges &table_changes,
	                            TransactionChangeInformation &changes);

private:
	void FlushChanges(ClientContext &context);
	//! Fails where the metadata catalog of an attach at a branch does not support its writes, which sets check_failed
	void VerifyBranchWrites(optional_ptr<bool> check_failed = nullptr) const;
	//! Lists the branch rows and fails when they no longer give the attached branch its chain, which sets check_failed
	void VerifyAttachedChain(optional_ptr<bool> check_failed = nullptr);
	//! Begins the metadata transaction of a new or a released connection
	void BeginMetadataTransaction();
	//! Begins another metadata transaction once the last one ended
	void RestartMetadataTransaction();
	void ReportMetadataQuery(const string &query, std::chrono::steady_clock::duration elapsed);
	void FlushNameMapCacheInvalidations();
	//! Puts back the config options this transaction replaced in the catalog
	void UndoConfigOptions();
	//! The SQL that the commit runs for the options this transaction changed
	string ConfigOptionLockSql() const;
	//! The last change of the option before the change at the index
	optional_idx EarlierConfigOptionChange(const DuckLakeConfigOption &option, idx_t change_index) const;
	//! The rows an option is expected to have after a set, which an earlier change of the option decides
	idx_t ConfigOptionRows(idx_t change_index, idx_t written_rows) const;
	//! Whether other commits wrote rows of the options this transaction changed, which READ COMMITTED shows
	bool ConfigOptionsWrittenByOthers();
	//! Writes the options of the transaction again, after a failed commit attempt rolled them back
	void RewriteConfigOptions();
	//! Runs a cleanup in a fresh transaction after the commit, a failure is logged and the commit stays
	void RunPostCommitCleanup(const std::function<void()> &cleanup);
	void ClearMaintenanceChanges();
	static DuckLakePartitionInfo GetNewPartitionKey(DuckLakeCommitState &commit_state, DuckLakeTableEntry &table);
	static DuckLakeSortInfo GetNewSortKey(DuckLakeCommitState &commit_state, DuckLakeTableEntry &table);
	static DuckLakeTableInfo GetNewTable(DuckLakeCommitState &commit_state, DuckLakeTableEntry &table);
	static DuckLakeViewInfo GetNewView(DuckLakeCommitState &commit_state, DuckLakeViewEntry &view);
	static DuckLakeDeleteFileInfo GetNewDeleteFile(TableIndex table_id, DuckLakeCommitState &commit_state,
	                                               const DuckLakeDeleteFile &file);
	//! Return the set of changes made by this transaction
	TransactionChangeInformation GetTransactionChanges() const;
	//! The stored name of the live snapshot tag that matches the name, empty when there is none
	string FindSnapshotTag(const string &name);
	//! The committed tag that matches the name and this transaction did not drop
	optional_ptr<const DuckLakeSnapshotTagInfo> FindCommittedSnapshotTag(const string &name,
	                                                                     vector<DuckLakeSnapshotTagInfo> &tags);
	vector<DuckLakeSnapshotTagInfo> GetSnapshotTagsInternal(bool with_snapshot_time = true);
	//! The snapshot of a name under which this transaction changed a tag or a branch, unset when it changed neither
	optional_idx ResolveChangedSnapshotName(const string &name);
	//! The plan a merge and a rebase share at the snapshot its caller read before the tag lock, queued for a call
	DuckLakeBranchMerge ReplayBranch(const string &name, bool collect_conflicts, bool queue, bool changes_made,
	                                 const DuckLakeSnapshot &target_head,
	                                 const map<TableIndex, DuckLakeMergeAnswer> &answers, bool rebase,
	                                 const string &into_branch);
	//! The branch rows, refuses a new branch name that is main or taken
	vector<DuckLakeBranchInfo> LoadBranchesForNewBranch(const string &name);
	//! The version as the catalog looks it up, where a string can be the name of a tag or a branch
	Value GetLookupVersion(const Value &version) const;
	//! Forgets the snapshots of the versions that the catalog looks up as the name
	void ForgetSnapshotName(const string &name);
	//! Whether the expiry of this transaction removes the snapshot
	bool ExpiredInTransaction(idx_t snapshot_id);
	//! Fails when the expiry of this transaction removes the snapshot, the action names what was to be done with it
	void CheckNotExpiredInTransaction(idx_t snapshot_id, const char *action);
	//! Fails when the expiry of this transaction removes the snapshot, one of those a reverted commit rests on
	void CheckRevertedSnapshotNotExpired(const DuckLakePickedCommit &commit, const pair<idx_t, idx_t> &snapshot);
	//! Fails for a revert that undoes a commit a second time, notes the reverts it rests on and the compacted tables
	void CheckNotReverted(DuckLakePickedCommit &commit);
	//! Queues a branch that continues from the snapshot of its parent and notes whether that parent holds a name
	void QueueNewBranch(const string &name, idx_t parent_id, idx_t parent_branch_snapshot,
	                    const vector<DuckLakeBranchInfo> &branches);
	//! Reads the head of the chain of a branch and returns the snapshot an AT clause names in it, else that head
	unique_ptr<DuckLakeSnapshot> FindBranchSnapshot(const DuckLakeBranchChain &chain, const string &branch_name,
	                                                optional_ptr<const BoundAtClause> at_clause, const char *action,
	                                                unique_ptr<DuckLakeSnapshot> &head);
	//! Loads the branches and returns the committed one of the name, fails for a name none has
	const DuckLakeBranchInfo &LoadNamedBranch(const string &name, vector<DuckLakeBranchInfo> &branches);
	//! Loads the branches and returns the committed one a drop or a reset names, fails for main, an unknown name or id
	const DuckLakeBranchInfo &LoadCommittedBranch(const string &name, const char *change,
	                                              vector<DuckLakeBranchInfo> &branches,
	                                              optional_idx expected_branch_id = optional_idx());
	//! Reads the head and the target of a listed branch over its chain and queues its reset, or refuses it
	void ResetCommittedBranch(const vector<DuckLakeBranchInfo> &branches, const DuckLakeBranchInfo &committed,
	                          const BoundAtClause &at_clause, optional_idx expected_snapshot_id);
	//! Reads the commits from the bound one to the end of its range and the snapshot before them in one statement
	void ReadPickedRange(DuckLakePickedCommit &commit, idx_t end_snapshot_id);
	//! Plans the replay of a listed branch at the head of its target and queues it for a call, or refuses it
	DuckLakeBranchMerge ReplayCommittedBranch(const vector<DuckLakeBranchInfo> &branches,
	                                          const DuckLakeBranchInfo &committed, bool collect_conflicts, bool queue,
	                                          bool changes_made, const DuckLakeSnapshot &target_head,
	                                          const map<TableIndex, DuckLakeMergeAnswer> &answers, bool rebase,
	                                          const string &into_branch);
	//! Expires what a tag change releases, when an expiry of this transaction ran in its statements
	void ExpireReleasedSnapshots();
	//! The live tag of the name with the changes of this transaction, which fails when there is none
	DuckLakeSnapshotTagInfo LiveSnapshotTag(const string &name);
	//! Makes the changed tag the one the transaction commits for the live tag
	void ChangeSnapshotTag(const DuckLakeSnapshotTagInfo &tag, DuckLakeSnapshotTagInfo changed);
	set<idx_t> TaggedSnapshotsInternal();
	vector<DuckLakeSnapshotInfo> ExpirableSnapshotsInternal(const DuckLakeSnapshotFilter &filter);
	vector<DuckLakeSnapshotInfo> ExpireSnapshotsNow(const DuckLakeSnapshotFilter &filter);
	//! Whether the expiry time of the tag has passed at the start of the transaction
	bool SnapshotTagExpired(const DuckLakeSnapshotTagInfo &tag) const;
	//! Fails when the expiry time has passed at the start of the transaction
	void CheckSnapshotTagExpiry(const string &name, const Value &expires_at) const;
	//! Fails when a tag written on a branch names an inherited snapshot that an expiry can remove
	void CheckSnapshotTagBranch(const DuckLakeSnapshotTagInfo &tag);
	//! The tags of the attached branch whose expiry time has passed, which an expiry drops
	vector<DuckLakeSnapshotTagInfo> ExpiredSnapshotTagsInternal();
	//! What the commit attempt expires, what the statements expired for the first attempt
	DuckLakeExpiry ExpiredSnapshotsForCommit(idx_t attempt, idx_t latest_snapshot_id);
	bool ChangesMadeBesidesExpiry() const;
	//! Whether the commit holds a change besides the branches it merges or rebases and the snapshots it expires
	bool CommitChangesMade() const;
	//! Whether this transaction added a name map
	bool HasNewNameMaps() const;

	void AlterEntryInternal(DuckLakeTableEntry &old_entry, unique_ptr<CatalogEntry> new_entry);
	void AlterEntryInternal(DuckLakeViewEntry &old_entry, unique_ptr<CatalogEntry> new_entry);
	map<SchemaIndex, unique_ptr<DuckLakeCatalogSet>> &GetNewMacroMap(CatalogType type) const;
	optional_ptr<map<SchemaIndex, unique_ptr<DuckLakeCatalogSet>>> GetLocalEntryMap(CatalogType type) const;

	// Invoked at transaction completion, invalidates all schema cache entries referenced by this transaction.
	void ClearSchemaCachePins();

private:
	DuckLakeCatalog &ducklake_catalog;
	DatabaseInstance &db;
	const Identifier name_at_start;
	//! Settings of the creating connection that are copied to the metadata connection
	vector<pair<idx_t, Value>> extension_settings;
	//! The connection that started the transaction, its metadata queries are logged against it
	weak_ptr<ClientContext> starting_context;
	//! The base client of the starting connection, if it has one
	weak_ptr<ClientContext> base_context;
	//! The query the starting connection is running, else the one of its base client, if any
	transaction_t GetActiveQuery() const;
	unique_ptr<DuckLakeMetadataManager> metadata_manager;
	mutex connection_lock;
	bool metadata_transaction_released = false;
	//! Whether the metadata transaction was ever released, as later reads can show newer commits
	bool metadata_transaction_ever_released = false;
	unique_ptr<Connection> connection;
	//! Reads at the head of the catalog, it holds no transaction between two statements
	unique_ptr<Connection> head_connection;
	//! Flushes of several tables finalize in parallel while scans check the flushed tables
	mutex flushed_inlined_lock;
	//! The delete and insert actions of a MERGE finalize in parallel
	mutex delete_attempted_lock;
	//! The tag functions of one statement execute in parallel
	mutable mutex snapshot_tag_lock;
	//! A statement sets the commit info while its scans read it for the queries they send
	mutex commit_info_lock;
	//! The ducklake_add_data_files calls of one statement read the next column id of a table in parallel
	mutex next_column_id_lock;
	//! The expiry criteria of this transaction, applied by its commit
	vector<DuckLakeSnapshotFilter> expiry_filters;
	//! The snapshots the statements of this transaction expired, and the latest snapshot the first expiry saw
	vector<DuckLakeSnapshotInfo> expired_in_transaction;
	optional_idx expiry_snapshot_id;
	//! Whether statements wrote to the metadata transaction, which a retried commit rolls back
	bool metadata_written = false;
	//! Whether statements removed files scheduled for deletion, also on a catalog that commits each statement
	bool removed_scheduled_files = false;
	bool catalog_created = false;
	bool catalog_migrated = false;
	bool snapshots_expired = false;
	//! Whether statements removed files after expiring snapshots, which a rollback restores without their files
	bool removed_files_after_expiry = false;
	//! The start of the transaction, which judges the expiry times of tags as now() does
	timestamp_tz_t start_time;
	//! Called before a new metadata transaction begins, which can show other snapshots
	void ResetMetadataView();
	DuckLakeSnapshot GetLatestSnapshot();
	//! The latest snapshot in DuckLake when the transaction first looked, the snapshot of the transaction unless the
	//! catalog is opened at a fixed snapshot
	mutex snapshot_lock;
	unique_ptr<DuckLakeSnapshot> snapshot;
	//! What the metadata transaction shows, the snapshot of the transaction can be older than the newest one there
	DuckLakeTableBlocks::MetadataView metadata_view;
	//! The last query that loaded tables in blocks, and how many loads it made at each schema version
	transaction_t block_load_query = MAXIMUM_QUERY_ID;
	unordered_map<idx_t, idx_t> block_loads;
	//! The snapshot written by the commit of this transaction
	DuckLakeSnapshot committed_snapshot;
	idx_t local_catalog_id;
	//! Set when this transaction inlines into a table that does not yet have an inlined-data table
	atomic<bool> requires_new_inlined_table {false};
	//! Schema cache entries referenced by this transaction's catalog entries. These pins keep transaction-local
	//! parent references valid even if another transaction invalidates the global object-cache entry.
	unique_ptr<DuckLakeSchemaPinState> schema_pins;
	//! The query that checked the attached branch last, a later one checks it again
	transaction_t branch_checked_query = MAXIMUM_QUERY_ID;
	//! Per-transaction mutable change state (new/dropped/renamed entries, local file changes, flushed
	//! inlined tables) and the Commit loop. Owns the data formerly held directly on the transaction.
	unique_ptr<DuckLakeTransactionState> state;
	//! Snapshot cache for the AT (...) conditions that are referenced in the transaction
	value_map_t<DuckLakeSnapshot> snapshot_cache;
	//! What the committed tags and the committed branches answered for the names this transaction changed
	case_insensitive_map_t<optional_idx> committed_tag_names;
	case_insensitive_map_t<optional_idx> committed_branch_names;
	//! The snapshots the transaction expired, which its commit records in the snapshot changes
	set<idx_t> expired_snapshot_ids;
	//! The ducklake_add_data_files calls of one statement add their name maps in parallel while scans look them up
	mutable mutex name_map_lock;
	//! New set of transaction-local name maps
	DuckLakeNameMapSet new_name_maps;
	//! Name maps deleted by direct metadata operations, applied to the catalog cache on commit
	vector<MappingIndex> pending_name_map_cache_invalidations;
	//! Previous values of config options set by this transaction, for rollback
	vector<DuckLakeConfigOptionUndo> config_option_undo;
	//! Whether a retried commit attempt wrote the options again
	bool rewrote_config_options = false;
	//! Expiries and cleanups of the transaction can run in parallel statements
	mutex maintenance_lock;
	//! Whether the metadata transaction expired snapshots
	bool expired_in_metadata_transaction = false;
	//! The files the metadata transaction removed from the deletion schedule
	vector<DuckLakeFileForCleanup> cleaned_up_files;
	Value initial_default;

	atomic<idx_t> catalog_version;
	mutex transaction_views_lock;
	//! The catalog version that the copies in transaction_views were made at
	idx_t transaction_views_version = 0;
	unordered_map<const DuckLakeViewEntry *, unique_ptr<DuckLakeViewEntry>> transaction_views;
	//! Copies of an earlier catalog version, kept alive for the references to them
	vector<unique_ptr<DuckLakeViewEntry>> outdated_transaction_views;
};

} // namespace duckdb
