//===----------------------------------------------------------------------===//
//                         DuckDB
//
// storage/ducklake_transaction_state.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "common/ducklake_branch_chain.hpp"
#include "common/ducklake_version.hpp"
#include "storage/ducklake_stats.hpp"
#include "storage/ducklake_transaction.hpp"

namespace duckdb {
struct DuckLakeAddedFields;
class MacroCatalogEntry;

//! Says why a drop of the named macros is refused for a table of the branch or of main, empty if it calls none of them
using describe_macro_call_t = std::function<string(TableIndex, const identifier_set_t &, bool of_branch)>;

struct DuckLakeColumnSchemaEntry {
	FieldIndex field_index;
	Identifier column_name;
	LogicalType column_type;
	//! False for nested struct, list, map and array leaves, only roots are merged from inlined data
	//! It has no default initializer so the struct stays a C++11 aggregate, and every producer sets it
	bool is_root;
};

struct DuckLakeCommitContext {
	//! Runs a metadata-DB query during conflict resolution.
	std::function<unique_ptr<QueryResult>(string)> conflict_query_executor;
	//! The query of the latest snapshot, its table stats and the changes since the transaction snapshot
	string snapshot_and_stats_query;
	//! Whether the inlined file deletion table of a table exists, it is created lazily
	std::function<bool(TableIndex)> inlined_file_deletion_table_exists;
	//! The inlined tables of the catalog, cleared for deleted branches, and the tables the given branches registered
	std::function<DuckLakeInlinedTables(const vector<idx_t> &)> list_inlined_tables;
	//! Whether a registered inlined data table exists
	std::function<bool(const Identifier &)> registered_inlined_table_exists;
	//! The inlined data table of main that takes the inlined rows a merge moves for a table
	std::function<Identifier(DuckLakeSnapshot &, TableIndex, idx_t, string &)> merged_inlined_target;
	//! The statements that move the inlined data tables of a rebased branch
	std::function<string(const DuckLakeBranchMerge &)> move_inlined_tables;
	//! The files that only the given branches name by an event, a branch drop removes them
	std::function<DuckLakeBranchFiles(const vector<idx_t> &, const map<idx_t, idx_t> &)> list_branch_files;
	//! Deletes the child rows, options and name maps under the ids that only the given branches name
	std::function<string(const vector<idx_t> &, const map<idx_t, idx_t> &)> drop_branch_child_rows;
	//! Returns the latest snapshot for the first commit attempt.
	std::function<DuckLakeSnapshot()> get_snapshot;
	//! What the expiries of the transaction delete in the commit attempt, read after the latest snapshot
	std::function<DuckLakeExpiry(idx_t, idx_t)> get_expired_snapshots = [](idx_t, idx_t) {
		return DuckLakeExpiry();
	};
	//! Deletes the metadata that only the expired snapshots referenced, after the batch that deleted them
	std::function<void(const vector<DuckLakeSnapshotInfo> &)> cleanup_expired_snapshots =
	    [](const vector<DuckLakeSnapshotInfo> &) {
	    };
	//! Whether expiring snapshots is the only change of the transaction
	bool only_expires_snapshots = false;
	//! Writes a delete file of a merged or rebased branch again with its snapshots above the fork moved by the offset
	std::function<DuckLakeDeleteFile(const DuckLakeMergedDeleteFile &, idx_t, idx_t)> rewrite_merged_delete_file;
	//! Writes a data file of a merged or rebased branch again with its row snapshots above the fork moved by the offset
	std::function<DuckLakeDataFile(const DuckLakeMergedDataFile &, idx_t, idx_t)> rewrite_merged_data_file;
	//! Rewrites the delete files whose new deletes are not dated to the commit snapshot.
	std::function<void(idx_t)> set_delete_commit_snapshot = [](idx_t) {
	};
	//! Wraps the drops of the inlined data tables of a branch, on Postgres they do not wait for a reader
	std::function<string(const string &)> bounded_lock_wait_sql;
	//! Executes the batched snapshot/changes SQL against the metadata DB.
	std::function<unique_ptr<QueryResult>(DuckLakeSnapshot, string &)> execute_commit_batch;
	//! Classifies metadata-catalog errors that are safe to retry.
	std::function<bool(const string &)> is_retryable_metadata_error = [](const string &) {
		return false;
	};
	//! Whether the attempt failed as a lock was not free in time, which is safe to retry too.
	std::function<bool(const ErrorData &)> is_lock_timeout = [](const ErrorData &) {
		return false;
	};
	//! Whether the catalog rejected the commit with the error: it rolled back, so nothing was published.
	std::function<bool(const string &)> is_catalog_rejection = [](const string &) {
		return false;
	};
	//! Advice for a commit error that is not retried.
	std::function<string(const string &)> commit_error_hint = [](const string &) {
		return string();
	};
	//! Optional hooks below default to a no-op/constant; callers override only the ones they need.
	//! Clears the metadata manager cache if a clear was pending.
	std::function<void()> flush_cache_if_pending = []() {
	};
	//! Commits the underlying metadata connection.
	// LCOV_EXCL_START
	std::function<void()> commit_connection = []() {
	};
	//! Asks the catalog whether a commit of the snapshot that was sent and failed is in it.
	std::function<DuckLakeCommitOutcome(const DuckLakeSnapshot &)> read_commit_outcome = [](const DuckLakeSnapshot &) {
		return DuckLakeCommitOutcome::PUBLICATION_UNKNOWN;
	};
	//! Rolls back the metadata connection if a transaction is active.
	std::function<void()> try_rollback = []() {
	};
	//! Resets per-attempt state before a retry.
	std::function<void()> prepare_retry = []() {
	};
	//! Throws when a failed attempt of the transaction cannot be retried.
	std::function<void()> verify_retry = []() {
	};
	//! Joins the attempts of other connections before the batch, false while an expiry retries or waits to.
	std::function<bool(idx_t attempt)> try_join_attempts = [](idx_t) {
		return true;
	};
	//! Waits until a retry can begin, that of an expiry until it runs alone and any other until no expiry retries.
	std::function<void()> wait_before_retry = []() {
	};
	//! Locks out the commits of other processes before a retry reads anything, false when it does without the lock.
	std::function<bool()> lock_snapshots = []() {
		return false;
	};
	//! Writes again what the transaction wrote to the metadata before its commit, in a retried attempt.
	std::function<void()> rewrite_before_retry = []() {
	};
	//! Whether the failed attempt ends the commit, also when another attempt could succeed.
	std::function<bool()> skip_retry = []() {
		return false;
	};
	// LCOV_EXCL_STOP
	//! Runs a metadata-DB query during post-commit cleanup.
	std::function<unique_ptr<QueryResult>(string)> query_metadata;
	//! The data path of a table the transaction snapshot sees, empty if the caller does not know it
	std::function<string(TableIndex)> get_table_path = [](TableIndex) {
		return string();
	};
	//! Runs cleanup statements that drop metadata tables atomically.
	std::function<unique_ptr<QueryResult>(string)> execute_in_transaction;
	//! Runs a snapshot-templated metadata-DB query (handles {SNAPSHOT_ID} substitution).
	std::function<unique_ptr<QueryResult>(DuckLakeSnapshot, string)> query_metadata_with_snapshot;
	//! Optional Appender fast-path.
	std::function<bool(DuckLakeSnapshot &, const vector<DuckLakeFileInfo> &, const vector<DuckLakeTableInfo> &)>
	    try_append_data_files =
	        [](DuckLakeSnapshot &, const vector<DuckLakeFileInfo> &, const vector<DuckLakeTableInfo> &) {
		        return false;
	        };
	//! Emits the SQL that registers new inlined data tables (CREATE TABLE + ducklake_inlined_data_tables INSERT).
	// LCOV_EXCL_START
	std::function<string(DuckLakeSnapshot, const vector<DuckLakeTableInfo> &, const set<TableIndex> &)>
	    write_inlined_tables = [](DuckLakeSnapshot, const vector<DuckLakeTableInfo> &, const set<TableIndex> &) {
		    return string();
	    };
	//! Emits the SQL that appends inlined data for the given table changes (handles new inlined-table creation,
	//! per-tx cache, and the per-row INSERT VALUES).
	std::function<string(DuckLakeSnapshot &, const vector<DuckLakeInlinedDataInfo> &, const vector<DuckLakeTableInfo> &,
	                     const vector<DuckLakeTableInfo> &)>
	    write_inlined_data;
	//! Emits the SQL that creates+populates per-table inlined file-deletion tables (ducklake_inlined_delete_<id>)
	//! and marks the metadata-manager cache for clearing when a new such table is created.
	std::function<string(const vector<DuckLakeInlinedFileDeletionInfo> &)> write_inlined_file_deletes =
	    [](const vector<DuckLakeInlinedFileDeletionInfo> &) {
		    return string();
	    };
	//! Whether an earlier commit found values of a column at the snapshot
	std::function<bool(TableIndex, FieldIndex, idx_t)> column_holds_values = [](TableIndex, FieldIndex, idx_t) {
		return false;
	};
	std::function<void(TableIndex, FieldIndex, idx_t)> set_column_holds_values = [](TableIndex, FieldIndex, idx_t) {
	};
	//! Returns the current global table stats for a single table id (first-attempt path).
	std::function<shared_ptr<DuckLakeTableStats>(TableIndex)> get_table_stats;
	//! Top-level columns of a table at the commit snapshot — needed by stats-refresh to iterate
	//! columns and look up types when merging per-file stats.
	std::function<vector<DuckLakeColumnSchemaEntry>(TableIndex)> get_table_column_schema = [](TableIndex) {
		return vector<DuckLakeColumnSchemaEntry> {};
	};
	// LCOV_EXCL_STOP
	//! Reads an inlined data column as its type, for catalogs that store some types differently.
	std::function<string(const string &, const LogicalType &)> cast_inlined_column = [](const string &column,
	                                                                                    const LogicalType &) {
		return column;
	};
	//! Names of the inlined-data tables associated with a table id at the commit snapshot.
	// LCOV_EXCL_START
	std::function<vector<Identifier>(TableIndex)> get_inlined_table_names = [](TableIndex) {
		return vector<Identifier> {};
	};
	//! Net (delete-adjusted) row count of a table's regular data files.
	std::function<idx_t(TableIndex)> get_net_data_file_row_count = [](TableIndex) {
		return 0;
	};
	//! Builds a DuckLakeStats map from a vector of per-snapshot global stats (retry path).
	std::function<unique_ptr<DuckLakeStats>(vector<DuckLakeGlobalStatsInfo> &)> build_stats_map;
	//! Invalidates the cached schema in the catalog for a given schema version.
	std::function<void(idx_t)> invalidate_schema_cache = [](idx_t) {
	};
	// LCOV_EXCL_STOP
	//! Publishes the new schema version onto the transaction.
	std::function<void(idx_t)> set_catalog_version;
	//! Records the committed snapshot id on the catalog.
	std::function<void(idx_t snapshot_id, idx_t next_catalog_id, idx_t next_file_id)> set_committed_snapshot_id;
	//! Keeps the oids of the entries created by the commit on the catalog.
	std::function<void(const ducklake_entry_oids_t &)> set_entry_oids = [](const ducklake_entry_oids_t &) {
	};
	//! Publishes the options of newly created tables onto the catalog.
	std::function<void(const vector<DuckLakeConfigOption> &)> set_table_options =
	    [](const vector<DuckLakeConfigOption> &) {
	    };
	//! Invalidates the cached stats entry for a table after a stats-affecting file drop.
	std::function<void(idx_t, TableIndex)> invalidate_table_stats_cache = [](idx_t, TableIndex) {
	};
	//! Reports a failure after the metadata commit is already durable.
	// LCOV_EXCL_START
	std::function<void(const string &)> report_post_commit_error = [](const string &) {
	};
	// LCOV_EXCL_STOP
	//! Whether the commit writes a snapshot, a commit that only changes options writes none.
	bool write_snapshot = true;
	//! Whether the commit batch locks the options of the transaction, also when it writes no snapshot.
	bool locks_config_options = false;
	//! Whether the commit batch publishes the changes itself, as the catalog commits each statement.
	bool publishes_with_batch = false;
	//! When true, Commit() skips the post-commit DropEmptySupersededInlinedTables cleanup.
	bool skip_drop_empty_inlined = false;
	//! The version of the metadata schema, which decides its layout
	DuckLakeVersion catalog_version = DuckLakeVersion::UNSET;
	bool SupportsV1_1Metadata() const {
		return duckdb::SupportsV1_1Metadata(catalog_version);
	}
	bool SupportsBranching() const {
		return duckdb::SupportsBranching(catalog_version);
	}
	bool SupportsFileVisibilityEvents() const {
		return duckdb::SupportsFileVisibilityEvents(catalog_version);
	}
	bool SupportsRowVisibility() const {
		return duckdb::SupportsRowVisibility(catalog_version);
	}
	//! The lineage the commit continues, main for a server side commit
	DuckLakeBranchChain commit_chain = DuckLakeBranchChain::Main();
	//! Fails where the metadata transaction of the attempt does not support the writes of a branch
	std::function<void()> verify_branch_writes = []() {
	};
	//! Fails when the branch of the commit changed since it was attached
	std::function<void()> verify_commit_chain = []() {
	};
	//! Fails for an inlined data table name the commit must not write to, a server checks what its client staged
	std::function<void(const Identifier &)> verify_inlined_table_name = [](const Identifier &) {
	};
	//! Column names of the inlined data tables under this catalog version.
	DuckLakeInlinedColNames InlinedColNames() const {
		return DuckLakeInlinedColNames(SupportsV1_1Metadata(), SupportsRowVisibility());
	}
	//! Whether the commit stores the count, the size and the column stats of a table, a branch stores none of them
	bool KeepsTableStats() const {
		return !commit_chain.OnBranch();
	}
};

//! The checks of a commit that need more than the two change lists, each runs at its place among the rules
struct DuckLakeConflictChecks {
	std::function<void()> schemas;
	std::function<void()> files;
	std::function<void()> renames;
	//! The tables whose inlined rows the commit deleted
	set<TableIndex> tables_deleted_inlined_rows;
	//! Whether a flush by another commit meets every inlined delete, as for a commit, or the tables above alone
	bool flush_meets_every_inlined_delete = true;
	//! Whether a flush of a table meets the inlined deletes and the flushes of another commit on that table
	bool flush_meets_inlined_writers = true;
	//! Whether a branch created meanwhile can read the files a compaction merged
	bool branches_read_merged_files = true;
};

//! A query with the client that runs it, a transaction can hold the queries of several clients
struct DuckLakeClientQuery {
	DuckLakeClientQuery() = default;
	explicit DuckLakeClientQuery(ClientContext &context)
	    : client(context.shared_from_this()), query(context.transaction.GetActiveQuery()) {
	}

	weak_ptr<ClientContext> client;
	idx_t query = MAXIMUM_QUERY_ID;
};

//! Holds the per-transaction mutable change state (new/dropped/renamed catalog entries, local file
//! changes, flushed inlined tables) and owns the Commit() loop that flushes them into the metadata
//! database. Owned by DuckLakeTransaction via a back-reference.
class DuckLakeTransactionState {
public:
	DuckLakeTransactionState(DatabaseInstance &db, bool require_commit_message, DuckLakeNameMapSet &new_name_maps,
	                         string data_path, string separator);
	~DuckLakeTransactionState();

	void Commit(const TransactionChangeInformation &transaction_changes, const DuckLakeRetryConfig &retry_config,
	            const DuckLakeCommitContext &context);
	//! Whether the error is of a metadata commit that is durable: DuckDB reports the checkpoint that fails after it
	static bool IsDurableCommitError(const ErrorData &error);
	//! Whether a commit that failed with the error may have been published anyway, as after a lost answer
	static bool CommitMayHaveBeenPublished(const ErrorData &error);
	//! Whether the error starts with one of the texts a rejecting answer of ducklake_commit starts with
	static bool IsCommitRejection(const ErrorData &error);
	//! Moves the outcome of the commit to what an attempt reports, never back: PUBLISHED is final
	void ReportCommitOutcome(DuckLakeCommitOutcome reported) {
		commit_outcome = MaxValue(commit_outcome, reported);
	}

	SnapshotAndStats CheckForConflicts(const TransactionChangeInformation &changes,
	                                   const DuckLakeCommitContext &context);
	//! Replaces the error with a conflict with other commits or with what the chain check of the branch finds
	bool FindConflictWithOtherCommits(const TransactionChangeInformation &changes, const DuckLakeCommitContext &context,
	                                  ErrorData &error);
	//! The next column id the transaction read for the table, set once the table numbered a column from it
	optional_idx NumberedFrom(const DuckLakeTableEntry &table) const;
	//! The tables that existed before the transaction and whose columns it numbered, with the move of their counter
	map<TableIndex, DuckLakeColumnCounterMove> GetNumberedTables() const;
	//! Fails with the conflict of an alter when the counter of a numbered table no longer holds what was read
	void CheckColumnCounters(const DuckLakeCommitContext &context) const;
	//! Throws the conflict of an action on the entry with the index that another transaction changed
	[[noreturn]] static void ThrowIndexConflict(idx_t index, const char *action, const char *conflict_action);
	void CheckForConflicts(const TransactionChangeInformation &changes, const SnapshotChangeInformation &other_changes,
	                       const DuckLakeCommitContext &context) const;
	[[noreturn]] static void ThrowNameConflict(const string &name, const char *action, const char *conflict_action);
	//! The rules of a commit over what it changed and what others changed since its snapshot
	static void CheckChangeConflicts(const TransactionChangeInformation &changes,
	                                 const SnapshotChangeInformation &other_changes,
	                                 const DuckLakeConflictChecks &checks);
	//! The rules of a commit for the schemas and entries it created and dropped
	static void CheckSchemaConflicts(const TransactionChangeInformation &changes,
	                                 const SnapshotChangeInformation &other_changes);
	//! The rules for the renamed and dropped tables or views, the changes of others name a rename by its new name
	static void CheckRenameConflicts(const string &kind, const set<TableIndex> &renamed, const set<TableIndex> &dropped,
	                                 const set<TableIndex> &dropped_by_others, const set<TableIndex> &altered_by_others,
	                                 const set<TableIndex> &renamed_by_others);
	//! Fails when a snapshot tagged by this transaction is gone, by an expiry, a drop, a reset or a merge of its branch
	void CheckTaggedSnapshotsExist(const DuckLakeCommitContext &context) const;
	//! The snapshot of a picked commit, then the snapshot before it in its lineage if it has one, each with its branch
	static vector<pair<idx_t, idx_t>> PickedSnapshots(const DuckLakePickedCommit &commit);
	//! Adds the snapshot rows a picked call rests on, the pairs of one commit or the stretch of a range over its chain
	static void AddPickedSnapshots(const DuckLakePickedCommit &commit, vector<pair<idx_t, idx_t>> &targets,
	                               vector<string> &stretches);
	//! Fails with a conflict unless the rows hold the snapshot of each commit of a picked call and the one before it
	static void CheckPickedSnapshotRows(const DuckLakePickedCommit &commit, const set<pair<idx_t, idx_t>> &existing);
	//! Fails when a commit this transaction picked or reverted or the snapshot before it lost its snapshot row since
	void CheckPickedSnapshotsExist(const DuckLakeCommitContext &context) const;
	//! Fails with a conflict when the branch row a cherry pick listed is gone or holds another name
	static void CheckPickedBranchRow(const vector<DuckLakeBranchInfo> &branches, const DuckLakePickedCommit &commit);
	//! The pairs of branch and snapshot that still exist among the given ones and inside the given stretches
	static set<pair<idx_t, idx_t>> ExistingSnapshots(const std::function<unique_ptr<QueryResult>(string)> &executor,
	                                                 const vector<pair<idx_t, idx_t>> &targets,
	                                                 const vector<string> &stretches = {});
	//! Validates the branch changes against the committed branches, takes new ids, old keys, retired and deleted rows
	void PrepareBranchChanges(const DuckLakeCommitContext &context, const DuckLakeSnapshot &latest_snapshot);
	//! Whether this transaction resets the branch of the id
	bool ResetsBranch(idx_t branch_id) const;
	//! Whether this transaction resets the branch of the name
	bool ResetsBranch(const string &name) const;
	//! The first named branch that continues from each branch behind this commit, also through rows without a name
	map<idx_t, optional_ptr<const DuckLakeBranchInfo>>
	ContinuingBranches(const vector<DuckLakeBranchInfo> &branches) const;
	//! The first named branch that continues from the branch behind this commit, if any
	optional_ptr<const DuckLakeBranchInfo> FindContinuingBranch(const vector<DuckLakeBranchInfo> &branches,
	                                                            idx_t branch_id) const;
	//! Fails when the row of a branch that a reset names is gone or holds another name
	static void CheckResetBranchRow(const vector<DuckLakeBranchInfo> &branches, const DuckLakeBranchInfo &branch);
	//! Fails when the row of a merged or rebased branch, or of the branch a merge lands on, is gone or lost its name
	static void CheckMergedBranchRow(const vector<DuckLakeBranchInfo> &branches, const DuckLakeBranchInfo &branch,
	                                 bool rebase, bool parent_named = true);
	//! Whether an error has a class a merge refuses with, the branches are listed once more behind such an error
	static bool IsMergeRefusal(const ErrorData &error);
	//! Whether an error is internal, an interrupt, an allocation failure or one that invalidates the database
	static bool IsSevereError(const ErrorData &error);
	//! Lists the branches as they stand now, false where the listing fails, a severe error of it is thrown
	static bool TryListBranches(const std::function<unique_ptr<QueryResult>(string)> &executor,
	                            vector<DuckLakeBranchInfo> &branches);
	//! Fails when a drop, reset, merge, rebase or creation of this commit conflicts with a committed or a new branch
	void CheckBranchConflicts(const vector<DuckLakeBranchInfo> &branches,
	                          const map<idx_t, optional_ptr<const DuckLakeBranchInfo>> &continuing) const;
	//! Checks the branch changes again by the branch rows as they stand now, for a refusal that rests on later reads
	void RecheckBranchConflicts(const DuckLakeCommitContext &context) const;
	//! Fails when a new branch continues from a snapshot that was expired, or dropped with its branch, meanwhile
	void CheckBranchForksExist(const DuckLakeCommitContext &context) const;
	//! The newest snapshot row of each parent other than main, read for a new branch and for a merged branch
	map<idx_t, unique_ptr<DuckLakeSnapshot>> ParentHeads(const DuckLakeCommitContext &context) const;
	//! The next snapshot of each named parent a new branch continues from, with the counters of its newest snapshot row
	map<idx_t, DuckLakeSnapshot> ParentRecords(const vector<DuckLakeBranchInfo> &branches,
	                                           const map<idx_t, unique_ptr<DuckLakeSnapshot>> &heads) const;
	//! The snapshot rows of the batch for those snapshots
	string WriteParentRecordSnapshots(const DuckLakeSnapshot &commit_snapshot) const;
	//! Their changes rows, each names the new branches under its parent in the order of the calls
	string WriteParentRecordChanges() const;
	//! The id of the first branch this commit creates
	idx_t AllocateBranchIds(const DuckLakeCommitContext &context, const vector<DuckLakeBranchInfo> &branches) const;
	//! The statements that remove the files and child rows only the deleted branches name, when one can hold a snapshot
	string WriteDroppedBranchContents(const DuckLakeCommitContext &context) const;
	//! The statements that delete the rows of the listed files and schedule each under its path in the data path
	string DropBranchFilesSql(const DuckLakeBranchFiles &files, const DuckLakeCommitContext &context) const;
	//! The statements that take what a merged branch wrote for the tables that take main out of the catalog
	string LeftOutTablesSql(const DuckLakeBranchMerge &merge, const DuckLakeCommitContext &context) const;
	//! The next key of each dropped branch, whether a deleted one committed, fails behind a commit a reset did not read
	map<idx_t, idx_t> DroppedBranchKeys(const DuckLakeCommitContext &context,
	                                    const vector<DuckLakeBranchInfo> &branches, const set<idx_t> &deleted_ids,
	                                    bool &deleted_holds_snapshot) const;
	//! The branches this commit merges or rebases with what the replay of each does on its target at the head it read
	vector<DuckLakeBranchMerge> ReadBranchMerges(const DuckLakeCommitContext &context,
	                                             const vector<DuckLakeBranchInfo> &branches,
	                                             const DuckLakeSnapshot &main_head,
	                                             const map<idx_t, unique_ptr<DuckLakeSnapshot>> &parent_heads) const;
	//! Reads the snapshots a merge or a rebase replays, how far they move and the conflict each meets on its target
	static void PlanBranchMerge(DuckLakeBranchMerge &merge, const DuckLakeSnapshot &target_head,
	                            const std::function<DuckLakeInlinedTables()> &list_inlined_tables,
	                            const std::function<unique_ptr<QueryResult>(string)> &executor,
	                            const describe_macro_call_t &describe_macro_call = nullptr);
	//! Reads the inlined data tables a replayed branch registered and refuses the rows its merge or rebase leaves
	static void ReadMergedInlinedTables(DuckLakeBranchMerge &merge, const DuckLakeInlinedTables &inlined_tables,
	                                    const std::function<bool(const Identifier &)> &table_exists,
	                                    const std::function<unique_ptr<QueryResult>(string)> &executor);
	//! Refuses a merge where a table its branch registered was bound at other columns than main reads
	static void
	CheckMergedInlinedColumns(DuckLakeBranchMerge &merge, const DuckLakeBranchChain &chain,
	                          const DuckLakeSnapshot &target_snapshot, bool row_visibility,
	                          const std::function<unique_ptr<QueryResult>(DuckLakeSnapshot, string)> &executor);
	//! Fails on the first snapshot of a merge or a rebase that meets a conflict on its target
	static void ThrowMergeConflict(const DuckLakeBranchMerge &merge);
	//! Fails for a merged or rebased branch that continues from a snapshot its target does not hold
	[[noreturn]] static void ThrowMergeForkMissing(const DuckLakeBranchMerge &merge);
	//! Whether the rows without a name under a branch hold commits a reset kept for it alone, down to a named branch
	bool MergesKeptCommits(const vector<DuckLakeBranchInfo> &branches, const DuckLakeBranchInfo &branch) const;
	//! The snapshots this commit takes over from the branches it merges
	idx_t MergedSnapshotCount() const;
	//! The delete files a merged or rebased branch added, each with what the target holds on its data file
	static vector<DuckLakeMergedDeleteFile>
	ReadMergedDeleteFiles(const DuckLakeBranchMerge &merge,
	                      const std::function<bool(TableIndex)> &deletion_table_exists,
	                      const std::function<unique_ptr<QueryResult>(string)> &executor);
	//! Refuses a delete file of a merged branch whose row names another table than the row of its data file
	static void CheckMergedDeleteFileTables(const DuckLakeBranchMerge &merge,
	                                        const vector<DuckLakeMergedDeleteFile> &files);
	//! The statements that move the rows of a merged or rebased branch, the statements of a drop then end the branch
	string WriteBranchMerge(const DuckLakeBranchMerge &merge, optional_ptr<vector<DuckLakeGlobalStatsInfo>> stats,
	                        const DuckLakeCommitContext &context, const DuckLakeInlinedTables &inlined_tables,
	                        DuckLakeCommitState &commit_state);
	//! Writes the files of the merged and rebased branches that hold snapshot ids again with the ids behind the move
	void RewriteMergedFiles(const DuckLakeCommitContext &context, const DuckLakeSnapshot &commit_snapshot);
	//! Lists a file the attempt is about to write for a merged or rebased branch
	void AddMergedFile(const string &path);
	//! Removes the files the last attempt wrote for the merged and rebased branches
	void RemoveMergedFiles();
	//! Forgets the files the attempt wrote for the merged and rebased branches
	void KeepMergedFiles();
	//! The files this transaction wrote that no committed snapshot names yet, and on request those it only adds
	void GetWrittenFiles(vector<string> &result, bool include_added_files) const;
	//! The rows of the data files that were written again name the new files, the old files are scheduled for deletion
	string MergedDataFilesSql(const DuckLakeBranchMerge &merge, const DuckLakeCommitContext &context,
	                          DuckLakeCommitState &commit_state) const;
	//! A rewritten delete file replaces its predecessor, a merged one also the file of the target it stands in for
	string MergedDeleteFilesSql(const DuckLakeBranchMerge &merge, const DuckLakeCommitContext &context,
	                            DuckLakeCommitState &commit_state);
	//! The inlined rows of the merged branch become rows of the inlined data tables of main
	string MergedInlinedRowsSql(const DuckLakeBranchMerge &merge, const DuckLakeCommitContext &context,
	                            DuckLakeCommitState &commit_state);
	//! The table stats of main take in the data files the merged branch added and ended
	string MergedStatsSql(const DuckLakeBranchMerge &merge, optional_ptr<vector<DuckLakeGlobalStatsInfo>> stats,
	                      const DuckLakeCommitContext &context, const DuckLakeInlinedTables &inlined_tables,
	                      DuckLakeCommitState &commit_state);
	//! The column stats rows a left out table without a row of main lacks, whose stats row a branch wrote
	string LeftOutStatsSql(TableIndex table_id, optional_ptr<DuckLakeStats> dl_stats,
	                       const set<TableIndex> &inlined_table_ids, const DuckLakeCommitContext &context);
	//! Publishes the options of the tables that the merged branch created, a file is written again under them
	void PublishMergedTableOptions(const DuckLakeBranchMerge &merge, const DuckLakeCommitContext &context) const;
	//! The ids of the snapshots the tags point at, as a SQL list
	static string TaggedSnapshotIdList(const case_insensitive_map_t<DuckLakeSnapshotTagInfo> &tags);
	void CheckFileConflicts(const TransactionChangeInformation &changes, const SnapshotChangeInformation &other_changes,
	                        const DuckLakeCommitContext &context) const;

	static SnapshotDeletedFromFiles GetFilesDeletedOrDroppedAfterSnapshot(const DuckLakeCommitContext &context);

	string WriteSnapshotChanges(DuckLakeCommitState &commit_state, TransactionChangeInformation &changes,
	                            const DuckLakeCommitContext &context) const;

	string CommitChanges(DuckLakeCommitState &commit_state, TransactionChangeInformation &transaction_changes,
	                     optional_ptr<vector<DuckLakeGlobalStatsInfo>> stats, const DuckLakeCommitContext &context,
	                     map<TableIndex, DroppedDataFileStats> &attempt_dropped_file_stats);

	vector<DuckLakeSchemaInfo> GetNewSchemas(DuckLakeCommitState &commit_state);
	NewTableInfo GetNewTables(DuckLakeCommitState &commit_state, TransactionChangeInformation &transaction_changes);
	void GetNewTableInfo(DuckLakeCommitState &commit_state, reference<CatalogEntry> table_entry, NewTableInfo &result,
	                     TransactionChangeInformation &transaction_changes);
	void GetNewViewInfo(DuckLakeCommitState &commit_state, reference<CatalogEntry> view_entry, NewTableInfo &result,
	                    TransactionChangeInformation &transaction_changes);
	NewMacroInfo GetNewMacros(DuckLakeCommitState &commit_state);
	NewDataInfo GetNewDataFiles(string &batch_query, DuckLakeCommitState &commit_state,
	                            optional_ptr<DuckLakeStats> dl_stats, const DuckLakeCommitContext &context,
	                            map<TableIndex, DroppedDataFileStats> &attempt_dropped_file_stats);
	//! Removes the columns that the live data of the table may hold values of
	void RemoveColumnsWithValues(TableIndex table_id, set<FieldIndex> &columns,
	                             const DuckLakeCommitContext &context) const;
	//! Lets new values set the unknown bounds of the columns whose live values are all NULL
	void ResolveNullOnlyBounds(TableIndex table_id, const LocalTableDataChanges &table_changes,
	                           DuckLakeTableStats &stats, idx_t snapshot_id,
	                           const DuckLakeCommitContext &context) const;
	//! Decrement table-level stats for files dropped this commit; returns true if live rows remain.
	bool ApplyDroppedFileStats(TableIndex table_id, DuckLakeNewGlobalStats &new_stats,
	                           map<TableIndex, DroppedDataFileStats> &attempt_dropped_file_stats);
	//! Sets `recomputed_stats` when the column stats of a table were recomputed instead of cleared
	string UpdateStatsForDroppedFiles(const DuckLakeCommitState &commit_state, optional_ptr<DuckLakeStats> dl_stats,
	                                  const DuckLakeCommitContext &context,
	                                  map<TableIndex, DroppedDataFileStats> &attempt_dropped_file_stats,
	                                  bool &recomputed_stats);
	//! The committed statistics of a table with those of the fields this commit adds
	void InitializeGlobalStats(TableIndex table_id, const DuckLakeTableStats &current_stats,
	                           DuckLakeNewGlobalStats &new_globals) const;
	//! Writes the statistics of the older rows for the fields this commit adds
	string WriteAddedFieldStats(const vector<DuckLakeAddedFields> &added_fields, optional_ptr<DuckLakeStats> dl_stats,
	                            const DuckLakeCommitContext &context);
	CompactionInformation GetCompactionChanges(DuckLakeCommitState &commit_state, CompactionType type);
	//! After a REWRITE_DELETES compaction, recompute EXACT global stats for `table_id` from the post-rewrite file set
	//! (+ committed inlined data) and append the UpdateGlobalTableStats SQL to `batch_query`. No-op (leaving the
	//! existing stale stats, and the scan fallback) if the table is not fully delete-free post-rewrite or the
	//! inlined data cannot be accounted for exactly. Returns whether it wrote the stats.
	bool RecomputeGlobalStatsAfterRewrite(string &batch_query, TableIndex table_id, DuckLakeSnapshot snapshot,
	                                      const CompactionInformation &rewrite_changes,
	                                      const set<DataFileIndex> &removed_source_ids,
	                                      const DuckLakeCommitContext &context, bool &deleted_rows_remain);
	//! The recompute of RecomputeGlobalStatsAfterRewrite into `new_stats`, without writing it. `dropped_row_count`
	//! live rows of files dropped by this commit are still part of the net row count of the table.
	bool TryRecomputeGlobalStats(TableIndex table_id, DuckLakeSnapshot snapshot,
	                             const CompactionInformation &rewrite_changes,
	                             const set<DataFileIndex> &removed_source_ids, const DuckLakeCommitContext &context,
	                             bool &deleted_rows_remain, idx_t dropped_row_count, DuckLakeTableStats &new_stats);
	//! After dropping whole data files, recompute the EXACT global stats of `table_id` from the files that remain
	//! instead of discarding its column stats. Returns false, leaving the stats to the caller, when the remaining
	//! files are not delete-free.
	bool TryRecomputeGlobalStatsAfterDrop(TableIndex table_id, idx_t dropped_row_count,
	                                      const DuckLakeCommitContext &context, DuckLakeTableStats &result);
	//! Merge committed inlined data's per-column min/max into `target` via typed SQL aggregates. Returns false if the
	//! inlined data cannot be accounted for exactly (e.g. a non-scalar column), in which case the caller must not
	//! claim the recomputed stats are exact.
	bool TryMergeInlinedStats(TableIndex table_id, const vector<DuckLakeColumnSchemaEntry> &columns,
	                          const vector<Identifier> &inlined_table_names, DuckLakeSnapshot snapshot,
	                          DuckLakeTableStats &target, const DuckLakeCommitContext &context);
	vector<DuckLakeDeleteFileInfo>
	GetNewDeleteFiles(DuckLakeCommitState &commit_state,
	                  vector<DuckLakeOverwrittenDeleteFile> &overwritten_delete_files) const;
	vector<DuckLakeDeletedInlinedDataInfo> GetNewInlinedDeletes(DuckLakeCommitState &commit_state) const;
	vector<DuckLakeInlinedFileDeletionInfo> GetNewInlinedFileDeletes(DuckLakeCommitState &commit_state);
	NewNameMapInfo GetNewNameMaps(DuckLakeCommitState &commit_state);
	static DuckLakeFileInfo GetNewDataFile(const DuckLakeDataFile &file, DuckLakeCommitState &commit_state,
	                                       TableIndex table_id, optional_idx row_id_start);

	static void DropEmptySupersededInlinedTables(const DuckLakeCommitContext &context);
	//! The definition of a macro, without its ids
	static DuckLakeMacroInfo GetMacroInfo(const MacroCatalogEntry &macro_entry);

	void CleanupFiles();

	//! Fails when commit information is required and was not set
	static void EnsureCommitInfoProvided(bool required, const DuckLakeSnapshotCommit &commit_info);
	//! Adds the data changes of the tables that have their id, which the commit state gives the created ones
	void AddDataChanges(TransactionChangeInformation &changes,
	                    optional_ptr<const DuckLakeCommitState> commit_state = nullptr) const;

	bool SchemaChangesMade() const;
	bool InlinedTableFlushed(const Identifier &table_name) const;

public:
	DatabaseInstance &db;
	bool require_commit_message;
	DuckLakeNameMapSet &new_name_maps;
	string data_path;
	string separator;
	DuckLakeSnapshotCommit commit_info;
	//! The files of the transaction belong to a client, which removes them itself if the commit fails
	//! Its commit starts from the snapshot of the client, so even the first attempt checks for conflicts
	bool files_owned_by_client = false;
	//! What is known about the publication of the commit, also after it failed
	DuckLakeCommitOutcome commit_outcome = DuckLakeCommitOutcome::NOT_PUBLISHED;

	map<SchemaIndex, unique_ptr<DuckLakeCatalogSet>> new_tables;
	set<TableIndex> dropped_tables;

	map<SchemaIndex, unique_ptr<DuckLakeCatalogSet>> new_scalar_macros;
	map<SchemaIndex, unique_ptr<DuckLakeCatalogSet>> new_table_macros;
	set<MacroIndex> dropped_scalar_macros;
	set<MacroIndex> dropped_table_macros;

	set<TableIndex> renamed_tables;
	set<TableIndex> renamed_views;
	set<TableIndex> dropped_views;
	//! The data files dropped by this transaction and their paths, a path can belong to several tables
	map<DataFileIndex, string> dropped_files;
	map<TableIndex, DroppedDataFileStats> dropped_file_stats;
	set<TableIndex> tables_deleted_from;
	set<TableIndex> tables_delete_attempted;
	unique_ptr<DuckLakeCatalogSet> new_schemas;
	map<SchemaIndex, reference<DuckLakeSchemaEntry>> dropped_schemas;
	LocalTableChanges local_changes;
	vector<FlushedInlinedTableInfo> flushed_inlined_tables;
	//! The tables whose inlined file deletions were flushed, with the snapshot of the flush and its data files
	map<TableIndex, FlushedInlinedFileDeletions> flushed_inlined_file_deletions;
	//! Whether the transaction planned a flush through an attach at a branch
	bool holds_branch_flush = false;
	//! Whether the transaction listed a table of the attached branch
	bool holds_branch_listing = false;
	//! The query that made the last such listing, a flush beside it is refused
	transaction_t branch_listing_query = MAXIMUM_QUERY_ID;
	//! The tables where a flush found inlined deletions of data files that left the catalog
	set<TableIndex> unlisted_file_deletions;
	//! The options of the tables this commit creates or merges
	vector<DuckLakeConfigOption> committed_table_options;
	//! The statistics written for the fields that this commit adds to existing tables
	map<TableIndex, map<FieldIndex, DuckLakeColumnStats>> added_field_stats;
	//! The tables whose stored size this commit reads back from their live data files
	set<TableIndex> refreshed_table_sizes;
	//! The tables whose record count this commit reads back from their live data files and inlined rows
	set<TableIndex> refreshed_record_counts;
	//! The tables other transactions changed after the snapshot of a retried commit
	set<TableIndex> tables_changed_by_others;
	//! The next column id the statements of the transaction read for a table that existed before it
	map<TableIndex, idx_t> next_column_ids;
	//! The tables whose column id counter the commit moves, set when the commit starts
	map<TableIndex, DuckLakeColumnCounterMove> numbered_tables;
	//! The snapshot tags this transaction creates, by name
	case_insensitive_map_t<DuckLakeSnapshotTagInfo> new_snapshot_tags;
	//! The committed snapshot tags this transaction drops, by their stored name
	case_insensitive_map_t<DuckLakeSnapshotTagInfo> dropped_snapshot_tags;
	//! The committed snapshot tags past their expiry time that an expiry in the statements of this transaction drops
	case_insensitive_map_t<DuckLakeSnapshotTagInfo> expired_snapshot_tags;
	//! The branches this transaction creates in the order of their creation, each without an id until the commit
	vector<DuckLakeBranchInfo> new_branches;
	//! The committed branches this transaction drops or resets
	vector<DuckLakeBranchInfo> dropped_branches;
	//! The head a reset read for the branch it resets, by the id of the branch
	map<idx_t, idx_t> reset_branch_heads;
	//! The committed branches this transaction merges, the parent fields of each name the branch it lands on
	vector<DuckLakeBranchInfo> merged_branches;
	//! What the call of a merge with answers kept, by the id of its branch
	map<idx_t, DuckLakeMergeCall> merge_calls;
	//! The committed branches this transaction rebases onto the head of main
	vector<DuckLakeBranchInfo> rebased_branches;
	//! What the commit attempt read of the branches it merges or rebases
	vector<DuckLakeBranchMerge> branch_merges;
	//! The lineage of every branch the commit attempt merges or rebases, by the id of the branch
	map<idx_t, DuckLakeBranchChain> merged_chains;
	//! The newest snapshot the merges of the commit attempt take from each row without a name, by the id of the row
	map<idx_t, idx_t> merged_kept_commits;
	//! The tables whose stats the merges of the commit attempt changed
	set<TableIndex> merged_stats_tables;
	//! The inlined data tables of main that took the rows the merges of the attempt moved, by their data table
	map<TableIndex, vector<Identifier>> merged_inlined_targets;
	//! The tables a merge of the commit attempt left out and wrote column stats rows for
	set<TableIndex> left_out_stats_tables;
	//! The files the commit attempt wrote for the merged and rebased branches, which a retry or CleanupFiles removes
	vector<string> merged_files;
	//! Guards the list against the listing of written files by another transaction
	mutable mutex merged_files_lock;
	//! The schema version of main that a merge of the commit attempt left behind, unset when it kept the version
	optional_idx merged_schema_version;
	//! Whether the commit attempt ended with a refusal of a merge or a rebase, a text that no rule for a retry reads
	bool merge_refused = false;
	//! Whether the name of the merged branch goes to a new branch where the merge lands
	bool keeps_merged_branch = false;
	//! The commits this transaction picked from branches or reverted
	vector<DuckLakePickedCommit> picked_commits;
	//! The cherry picks and reverts whose steps began to run and that this transaction has not recorded, by function
	map<string, idx_t> picks_in_flight;
	//! The query that planned a cherry pick or a revert
	DuckLakeClientQuery pick_query;
	//! The function that query planned, as the refusals of its statement name it
	string pick_function;
	//! The queries that bound a function or scan a pick or a revert shares no statement with, one a client, by its name
	map<string, vector<DuckLakeClientQuery>> queries_without_pick;
	//! The id that the commit attempt gives the first branch it creates
	idx_t next_branch_id = DConstants::INVALID_INDEX;
	//! The snapshot key that the commit attempt takes for every branch it drops or retires, by the id of the branch
	map<idx_t, idx_t> dropped_branch_keys;
	//! The reset branches that the commit attempt retires, each keeps its rows and loses its name
	set<idx_t> retired_branches;
	//! The branches whose rows the commit attempt deletes, dropped ones, reset ones it does not retire and swept ones
	set<idx_t> deleted_branches;
	//! Whether the commit attempt read a snapshot of its own for a dropped or reset branch whose rows it deletes
	bool deleted_branch_holds_snapshot = false;
	//! The snapshot the commit attempt writes on a named parent of a new branch, by the id of the parent
	map<idx_t, DuckLakeSnapshot> parent_records;
	//! The branches the commit attempt creates, also those that take the name of a merged or rebased branch
	vector<DuckLakeBranchInfo> created_branches;
	//! The ids that the commit gave the tables and views the transaction created, by their transaction-local id
	map<TableIndex, TableIndex> committed_tables;
	//! The oids of the entries the commit created, by their committed id
	ducklake_entry_oids_t committed_entry_oids;
};

//! The error of a failed commit: an IO error once it is or can be published, so that its client keeps the files
ErrorData ErrorOfCommitOutcome(DuckLakeCommitOutcome outcome, const ErrorData &error);

} // namespace duckdb
