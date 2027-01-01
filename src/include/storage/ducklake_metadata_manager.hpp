//===----------------------------------------------------------------------===//
//                         DuckDB
//
// storage/ducklake_metadata_manager.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/common.hpp"
#include "duckdb/common/file_system.hpp"
#include "duckdb/common/set.hpp"
#include "duckdb/common/unordered_set.hpp"
#include "duckdb/common/case_insensitive_map.hpp"
#include "duckdb/common/optional_idx.hpp"
#include "duckdb/common/reference_map.hpp"
#include "duckdb/common/types/value.hpp"
#include "common/ducklake_branch_chain.hpp"
#include "common/ducklake_commit_outcome.hpp"
#include "common/ducklake_row_helpers.hpp"
#include "common/ducklake_snapshot.hpp"
#include "storage/ducklake_partition_data.hpp"
#include "storage/ducklake_stats.hpp"
#include "duckdb/common/types/timestamp.hpp"
#include "storage/ducklake_metadata_info.hpp"
#include "common/ducklake_encryption.hpp"
#include "common/ducklake_options.hpp"
#include "common/index.hpp"
#include "duckdb/planner/filter/expression_filter.hpp"
#include "duckdb/planner/table_filter.hpp"

#include <functional>

namespace duckdb {
class ColumnList;
class DuckLakeCatalogSet;
class DuckLakeSchemaEntry;
class DuckLakeTableEntry;
class DuckLakeTransaction;
struct DuckLakeRetryConfig;
struct DuckLakeMetadataProfile;
struct TransactionChangeInformation;
struct SnapshotChangeInformation;
class BoundAtClause;
class SQLStatement;
class FileSystem;
struct CreateTableInfo;
struct AlterInfo;
class DuckLakeViewEntry;
class MacroCatalogEntry;

struct SnapshotAndStats;
struct FlushedInlinedTableInfo;
struct FlushedInlinedFileDeletions;

//! How an AT clause picks a snapshot: the bounds of a change feed take the nearest snapshot after or before a
//! timestamp, time travel takes the newest snapshot at or before it and refuses times before expired snapshots
enum class SnapshotBound { LOWER_BOUND, UPPER_BOUND, TIME_TRAVEL };

//! A check whether the live rows of an inlined data table hold a value of a column
struct DuckLakeInlinedValueCheck {
	Identifier table_name;
	//! The rows up to this snapshot are flushed by the commit
	idx_t flushed_up_to;
	FieldIndex column_id;
	//! The name of the column in the inlined data table, empty when any live row counts as a value
	Identifier column_name;
};

//! Metadata column names inside ducklake_inlined_data_<table_id>_<schema_version> tables.
struct DuckLakeInlinedColNames {
	//! Column name prefix reserved for DuckLake internal use
	static constexpr const char *PREFIX = "_ducklake_";
	//! Number of metadata columns an inlined data table adds
	static constexpr idx_t COLUMN_COUNT = 3;

	explicit DuckLakeInlinedColNames(bool prefixed_inlined_columns, bool row_visibility = false)
	    : prefixed(prefixed_inlined_columns), has_branch_id(row_visibility) {
		if (prefixed) {
			row_id = Identifier(PREFIX + row_id);
			begin_snapshot = Identifier(PREFIX + begin_snapshot);
			end_snapshot = Identifier(PREFIX + end_snapshot);
			branch_id = Identifier(PREFIX + branch_id);
		}
	}

	//! Whether a user column name collides with the metadata columns written for inlining
	bool ConflictsWith(const Identifier &name) const;

	//! Whether the names carry the reserved prefix, from 1.1 on
	bool prefixed;
	//! Whether the inlined data tables have the branch column, from 2.0 on
	bool has_branch_id;
	Identifier row_id = "row_id";
	Identifier begin_snapshot = "begin_snapshot";
	//! The end column before 2.0, the name a row source gives the end of its branch from 2.0 on
	Identifier end_snapshot = "end_snapshot";
	//! The birth branch of a version from 2.0 on
	Identifier branch_id = "branch_id";
};

//! The long IN lists on a column, its CTE finds the largest value of each list up to the maximum of a file
struct StatsListLookups {
	LogicalType type;
	//! The values of each list as SQL
	vector<string> lists;
};

struct CTERequirement {
	idx_t column_field_index;
	unordered_set<string> referenced_stats;
	StatsListLookups lookups;

	CTERequirement(idx_t col_idx, unordered_set<string> stats)
	    : column_field_index(col_idx), referenced_stats(std::move(stats)) {
	}
};

struct FilterSQLResult {
	string where_conditions;
	//! Ordered by column field index so the generated SQL does not depend on hash iteration order
	map<idx_t, CTERequirement> required_ctes;
	//! The columns with a filter the conditions do not express completely
	set<idx_t> unexpressed_columns;

	FilterSQLResult() = default;
};

struct ColumnFilterInfo {
	idx_t column_field_index;
	LogicalType column_type;
	unique_ptr<ExpressionFilter> table_filter;

	ColumnFilterInfo(idx_t col_idx, LogicalType type, unique_ptr<ExpressionFilter> filter)
	    : column_field_index(col_idx), column_type(std::move(type)), table_filter(std::move(filter)) {
	}

	ColumnFilterInfo(const ColumnFilterInfo &other)
	    : column_field_index(other.column_field_index), column_type(other.column_type),
	      table_filter(other.table_filter ? other.table_filter->Copy() : nullptr) {
	}

	ColumnFilterInfo(ColumnFilterInfo &&other) = default;
	ColumnFilterInfo &operator=(ColumnFilterInfo &&other) = default;
};

enum class DuckLakeFilterNodeType : uint8_t { COLUMN_FILTER, CONJUNCTION_AND, CONJUNCTION_OR, MATCH_NONE };

//! A node in a filter tree - leaves filter a single column, inner nodes combine them across columns
struct DuckLakeFilterNode {
	DuckLakeFilterNodeType type;
	//! Set for COLUMN_FILTER nodes
	unique_ptr<ColumnFilterInfo> column_filter;
	//! Set for conjunction nodes
	vector<unique_ptr<DuckLakeFilterNode>> children;

	explicit DuckLakeFilterNode(DuckLakeFilterNodeType type_p) : type(type_p) {
	}
	explicit DuckLakeFilterNode(ColumnFilterInfo filter)
	    : type(DuckLakeFilterNodeType::COLUMN_FILTER), column_filter(make_uniq<ColumnFilterInfo>(std::move(filter))) {
	}

	unique_ptr<DuckLakeFilterNode> Copy() const {
		if (type == DuckLakeFilterNodeType::COLUMN_FILTER) {
			return make_uniq<DuckLakeFilterNode>(*column_filter);
		}
		auto result = make_uniq<DuckLakeFilterNode>(type);
		for (const auto &child : children) {
			result->children.push_back(child->Copy());
		}
		return result;
	}
};

//! A filter tree together with the expression it was derived from
struct DuckLakeFilterTree {
	unique_ptr<DuckLakeFilterNode> root;
	//! Used to recognize the same filter being pushed down again
	unique_ptr<Expression> source;

	DuckLakeFilterTree Copy() const {
		DuckLakeFilterTree result;
		result.root = root->Copy();
		result.source = source->Copy();
		return result;
	}
};

//! An order of the files: by the minimum or by the maximum of a column in the files
struct DuckLakeFileListOrder {
	idx_t column_field_index;
	//! Order by the maximum of the column in the file instead of the minimum
	bool use_max;
	bool descending;
	LogicalType column_type;
};

struct FilterPushdownInfo {
	unordered_map<idx_t, ColumnFilterInfo> column_filters;
	//! Filter trees, which must hold alongside the single-column filters above. Usually cross-column -
	//! a single-column tree is only kept when it expresses something the per-column filters cannot.
	vector<DuckLakeFilterTree> filter_trees;
	//! Columns whose file min/max statistics are returned with the files, for filters evaluated at runtime
	vector<idx_t> runtime_filter_columns;
	//! The order of the files, e.g. to make the dynamic filters of a top-N prune early
	vector<DuckLakeFileListOrder> file_order;

	FilterPushdownInfo() = default;

	bool Empty() const {
		return column_filters.empty() && filter_trees.empty();
	}

	unique_ptr<FilterPushdownInfo> Copy() const {
		auto result = make_uniq<FilterPushdownInfo>();
		for (const auto &entry : column_filters) {
			result->column_filters.emplace(entry.first, entry.second);
		}
		for (const auto &tree : filter_trees) {
			result->filter_trees.push_back(tree.Copy());
		}
		result->runtime_filter_columns = runtime_filter_columns;
		result->file_order = file_order;
		return result;
	}
};

//! The filter on an identity partition column in terms of its partition values
struct PartitionKeyFilter {
	idx_t partition_key_index;
	//! The partition values that match
	vector<string> partition_values;
	//! The condition of a partition value that holds the text of a path, which only the column statistics can compare
	string path_text;
};

//! The files that the filters on the identity partition columns leave to the file list
struct PartitionFiles {
	//! The common table expression that the lists of ids below read, if any
	string cte;
	//! The ids of the files as a list or a subquery, empty when the filters leave every file
	string file_ids;
	//! The same for the files among them that need column statistics to decide the filters, empty without such files
	string unsettled_file_ids;
	//! The columns whose filter is decided for all other files
	set<idx_t> settled_columns;
};

//! The DuckLake metadata manger is the communication layer between the system and the metadata catalog
class DuckLakeMetadataManager {
public:
	explicit DuckLakeMetadataManager(DuckLakeTransaction &transaction);
	virtual ~DuckLakeMetadataManager();

	typedef unique_ptr<DuckLakeMetadataManager> (*create_t)(DuckLakeTransaction &transaction);
	static void Register(const string &name, create_t);
	//! The name of the metadata manager the given name spells in any case, empty if none
	static string BuiltInManagerName(const string &name);
	//! Whether a metadata manager of the given name is built in, so that no profile can be registered for it
	static bool HasBuiltInManager(const string &name);

	static unique_ptr<DuckLakeMetadataManager> Create(DuckLakeTransaction &transaction);
	//! The profile of the metadata database, which the defaults of the metadata manager follow
	const DuckLakeMetadataProfile &GetMetadataProfile() const;

	virtual bool TypeIsNativelySupported(const LogicalType &type);
	//! Check if a type supports data inlining on this metadata backend
	virtual bool SupportsInlining(const LogicalType &type);
	//! Check if the inlined data tables of this metadata backend can store the values of the chunk
	virtual bool CanInlineValues(DataChunk &chunk);
	//! Check if this metadata manager supports the DuckDB Appender API for fast inserts
	//! Returns true for DuckDB and SQLite metadata, false for Postgres and Quack
	virtual bool SupportsAppender() const {
		return true;
	}

	//! Whether the metadata catalog commits each statement on its own, so a rollback cannot undo them
	virtual bool CommitsEachStatement() const {
		return false;
	}
	//! Whether the metadata is served remotely (e.g. over REST) rather than stored in an attached database
	virtual bool IsRemote() const {
		return false;
	}
	//! Whether the file lists read the row counts and the row group counts of the files, which REST responses hold
	void SetReadFileCounts(bool read_file_counts_p) {
		read_file_counts = read_file_counts_p;
	}
	//! Whether the backend has changes of the transaction that are only written when the transaction commits
	virtual bool HasPendingChanges() const {
		return false;
	}
	//! Invoked when the transaction creates a schema or table, for backends that replay catalog changes on commit
	virtual void OnCreateSchema(DuckLakeSchemaEntry &schema) {
	}
	virtual void OnCreateTable(DuckLakeSchemaEntry &schema, const CreateTableInfo &info,
	                           const DuckLakeTableEntry &table) {
	}
	virtual void OnCreateView(DuckLakeViewEntry &view) {
	}
	virtual void OnCreateMacro(MacroCatalogEntry &macro) {
	}
	virtual void OnAlterEntry(ClientContext &context, CatalogEntry &entry, const AlterInfo &info) {
	}
	virtual void OnDropEntry(CatalogEntry &entry) {
	}
	//! Invoked with the new version of an entry that the transaction created or altered
	virtual void OnEntryChanged(CatalogEntry &entry) {
	}
	virtual void OnDropFile(TableIndex table_id, DataFileIndex data_file_id, const string &path, idx_t row_count,
	                        idx_t file_size_bytes) {
	}
	//! Whether metadata reads inside a transaction can show commits of other transactions
	virtual bool ShowsConcurrentCommits() const;
	//! Whether the metadata catalog was attached at READ COMMITTED
	bool MetadataCatalogIsReadCommitted() const;
	//! Whether each metadata read can see later commits, also in a metadata catalog that another attach opened
	bool ReadsSeeLaterCommits() const;
	//! The type of a metadata column that a migration adds for a timestamp with time zone
	string TimestampTzColumnType() const;
	//! Whether transactions that started before a metadata table was dropped still read it
	virtual bool DroppedTablesStayReadable() const;
	//! Whether a commit inserts inlined rows after its batch instead of sending them as VALUES text in it
	virtual bool InsertsInlinedRowsAfterBatch(idx_t row_count) const {
		return !CommitsEachStatement();
	}
	//! Probe the metadata server for optional capabilities, for now we only check for server-side retries
	virtual void ProbeServerCapabilities() {
	}
	//! Whether or not the commit retry loop should be executed on the metadata server rather than the client.
	bool ExecuteRetrialsServerSide() const;
	//! Whether the client can skip the snapshot fetch and let the server read it.
	virtual bool CanSkipSnapshotFetch(const TransactionChangeInformation &changes) const;
	virtual bool IsRetryableCommitError(const string &message) const;
	//! Locks out the commits of other processes until the transaction ends, null for a catalog without such a lock
	virtual unique_ptr<QueryResult> LockSnapshots(bool short_wait) {
		return nullptr;
	}
	//! Whether an attempt failed as a lock was not free in time
	virtual bool IsLockTimeout(const ErrorData &error) const {
		return false;
	}
	//! Whether the catalog rejected the commit with the error: it rolled back, so the commit is not in it
	bool IsCatalogRejection(const string &message) const;
	//! Whether a commit that was sent and failed is in the catalog, the unique names of its created files identify it
	virtual DuckLakeCommitOutcome ReadCommitOutcome(const DuckLakeSnapshot &commit_snapshot,
	                                                const vector<string> &created_files) {
		return DuckLakeCommitOutcome::PUBLICATION_UNKNOWN;
	}
	//! Advice added to the error of a commit that failed for good
	virtual string CommitErrorHint(const string &message) const;
	//! SQL that the commit of a transaction that changed options runs, so two commits cannot both insert an option
	virtual string ConfigOptionLockSql() const {
		return string();
	}
	//! Wraps statements of a commit that wait for the readers of their tables, on Postgres they fail instead
	virtual string BoundedLockWaitSql(const string &statements) const {
		return statements;
	}

	//! Run the commit retry loop with the metadata server handling retries.
	virtual void FlushChangesServerSide(ClientContext &context, DuckLakeTransaction &transaction,
	                                    DuckLakeSnapshot transaction_snapshot,
	                                    const TransactionChangeInformation &transaction_changes,
	                                    const DuckLakeRetryConfig &retry_config);

	virtual void ClearCache() {
	}
	//! Whether a table that a commit creates is only found once the cache is cleared
	virtual bool NewTablesRequireCacheClear() const {
		return true;
	}

	void MarkPendingCacheClear() {
		if (NewTablesRequireCacheClear()) {
			pending_cache_clear = true;
		}
	}
	bool TakePendingCacheClear() {
		bool pending = pending_cache_clear;
		pending_cache_clear = false;
		return pending;
	}
	//! Maximum identifier length in bytes supported by this backend
	virtual idx_t MaxIdentifierLength() const {
		return NumericLimits<idx_t>::Maximum();
	}
	//! Maximum number of columns of a table supported by this backend
	virtual idx_t MaxColumnCount() const;
	//! Names of the system columns that the tables of this backend have
	virtual vector<string> SystemColumnNames() const;

	//! Why the rows of a table with the given columns cannot be inlined, empty when they can
	string GetInliningObstacle(const ColumnList &columns);
	//! Whether the inlined data table of a table with this many columns fits the backend
	bool InlinedTableFits(idx_t column_count) const;
	bool CanInlineColumns(const vector<DuckLakeColumnInfo> &columns);

	virtual string GetColumnTypeInternal(const LogicalType &column_type);
	string CastColumnToTarget(const string &column, const LogicalType &type);
	//! The inlined rows of the branch to flush with typed columns, without those this transaction deleted
	string InlinedFlushSource(const Identifier &inlined_table_name, const DuckLakeTableEntry &table,
	                          idx_t branch_id = 0);
	//! The order of the rows in a flushed file
	string InlinedFlushOrder(const string &sort_order_sql) const;

	virtual unique_ptr<QueryResult> AttachMetadata(const string &attach_query);

	virtual bool MetadataExists();

	virtual string MetadataExistsQuery() const;

	//! Initialize a new DuckLake
	virtual void InitializeDuckLake(bool has_explicit_schema, DuckLakeEncryption encryption);
	//! Get the statements that create and seed all metadata tables
	virtual string GetCreateTableStatements();
	virtual string GetSnapshotTableStatement();
	virtual string GetSnapshotChangesTableStatement();
	virtual string GetFilesScheduledForDeletionTableStatement();
	//! The columns of the snapshot tables keyed by branch and snapshot, from 2.0 on
	static string BranchedSnapshotTableColumns();
	static string BranchedSnapshotChangesTableColumns();
	virtual string GetColumnMappingTableStatement();
	//! The columns of the column mapping table keyed by mapping_id, from 2.0 on
	static string KeyedColumnMappingTableColumns();
	virtual string GetSchemaTableStatement();
	virtual string GetTableTableStatement();
	virtual string GetViewTableStatement();
	virtual string GetColumnTableStatement();
	virtual string GetPartitionInfoTableStatement();
	virtual string GetSortInfoTableStatement();
	virtual string GetMacroTableStatement();
	virtual string GetTagTableStatement();
	virtual string GetColumnTagTableStatement();
	virtual string GetViewColumnTagTableStatement();
	virtual string GetSchemaVersionsTableStatement();
	string GetInlinedDataTablesTableStatement();
	//! A catalog table whose version rows end in a companion table, with the key columns naming an entity
	struct RowVisibilityKind {
		string kind;
		vector<string> key_columns;
		//! The row table when not named after the kind, a payload of inlined rows
		string row_table;
		//! The literal of a key column, empty when the row table holds the column
		vector<string> key_literals;
		//! The row table names of the key columns when they differ from the companion's
		vector<string> payload_key_columns;
		//! Whether the key columns lead the companion and its primary key, the branch follows the version
		bool key_leads = false;
		//! The birth columns of the row table
		string branch_column = "branch_id";
		string begin_column = "begin_snapshot";
		//! The end column of the range rows before the kind took its companion
		string end_column = "end_snapshot";
	};
	//! The versioned catalog kinds, the companion of a kind is ducklake_<kind>_visibility
	static const vector<RowVisibilityKind> &RowVisibilityKinds();
	static const RowVisibilityKind &RowKind(const string &kind);
	//! Refuses a name that does not carry its registration, for registrar 0, main, only another table or a branch part
	static void VerifyInlinedTableName(const Identifier &inlined_table_name, TableIndex table_id, idx_t registrar,
	                                   optional_idx schema_version = optional_idx());
	//! The table id of an inlined data table, named ducklake_inlined_data_<table id>_<schema version>[_<branch id>]
	static idx_t InlinedTableId(const Identifier &inlined_table_name);
	//! The kind of an inlined data table, whose shared companion names the versions by table id and row id
	static RowVisibilityKind InlinedRowKind(const Identifier &inlined_table_name,
	                                        const DuckLakeInlinedColNames &col_names);
	//! The row table of a kind, the partition and sort specs keep their info suffix
	static string RowTableName(const string &kind);
	static string RowTableName(const RowVisibilityKind &kind);
	//! The companion table of a kind, ducklake_<kind>_visibility
	static string RowVisibilityTableName(const string &kind);
	//! The type of a key column, the tag keys and names are text
	static string RowKeyType(const string &key);
	//! The companion table holding the ends of the version rows of a kind, one end per row per branch
	static string GetRowVisibilityTableStatement(const RowVisibilityKind &kind);
	//! The shared companion of the inlined rows of every table, under the given name
	static string GetInlinedVisibilityTableStatement(const string &table);
	//! Whether a version row of the alias is visible in the view of the chain at the read snapshot, latest when empty
	//! The end filter, a conjunct on the alias vis, narrows the scan of the ends and never decides what is visible
	static string RowVisibility(const DuckLakeBranchChain &chain, const string &alias, const RowVisibilityKind &kind,
	                            const string &read_snapshot, const string &end_filter = string());
	//! The same on the main branch alone
	static string RowVisibility(const string &alias, const RowVisibilityKind &kind, const string &read_snapshot);
	//! Ends the version rows of a kind the filter selects, live in the view of the chain at the commit snapshot
	static string EndRows(const DuckLakeBranchChain &chain, const RowVisibilityKind &kind, const string &filter);
	static string EndRows(const DuckLakeBranchChain &chain, const string &kind, const string &filter);
	//! The inlined rows to read, from 2.0 on those born on the branch with its end under the end column name
	static string InlinedRowSource(const Identifier &inlined_table_name, const DuckLakeInlinedColNames &col_names,
	                               bool row_visibility, idx_t branch_id = 0);
	string InlinedRowSource(const Identifier &inlined_table_name, idx_t branch_id = 0) const;
	//! The columns of the file tables, with the inline ranges before the events and the row group count from 1.1 on
	static string DataFileTableColumns(bool with_ranges, bool with_row_group_count);
	static string DeleteFileTableColumns(bool with_ranges, bool with_row_group_count);
	virtual string GetDataFileTableStatement();
	virtual string GetDeleteFileTableStatement();
	//! The visibility events of the data and delete files, one add and at most one delete event per file and branch
	static string GetFileVisibilityTableStatement(bool if_not_exists = false);
	static string GetDeleteFileVisibilityTableStatement(bool if_not_exists = false);
	//! A file table with begin_snapshot and end_snapshot, derived from the branch 0 events when the catalog keeps them
	static string DataFileSource(bool file_events, const string &prefix, optional_idx table_id = optional_idx(),
	                             const string &file_ids = string());
	static string DeleteFileSource(bool file_events, const string &prefix, optional_idx table_id = optional_idx());
	//! On a branch the ranges come from the events of the chain, with the segment of the writer as begin_segment
	static string DataFileSource(bool file_events, const DuckLakeBranchChain &chain, const string &prefix,
	                             optional_idx table_id = optional_idx(), const string &file_ids = string());
	static string DeleteFileSource(bool file_events, const DuckLakeBranchChain &chain, const string &prefix,
	                               optional_idx table_id = optional_idx());
	//! The per file ranges of a branch, begin_segment is the segment of the earliest add event
	static string VisibilityEventRanges(const string &visibility_table, const string &file_id_column,
	                                    const DuckLakeBranchChain &chain, const string &prefix,
	                                    const string &file_ids = string());
	//! The delete files the filter selects on a branch, one per data file (and begin) with the writer nearest the leaf
	static string ChosenDeleteFiles(const DuckLakeBranchChain &chain, const string &source, const string &filter,
	                                bool per_begin_snapshot = false);
	bool WritesFileVisibilityEvents() const;
	//! The file sources of the attached chain, with the table filter pushed into the events when given
	string DataFiles() const;
	string DataFiles(TableIndex table_id) const;
	string DeleteFiles() const;
	string DeleteFiles(TableIndex table_id) const;
	//! The file sources of a table over a given chain
	string DataFiles(TableIndex table_id, const DuckLakeBranchChain &chain) const;
	string DeleteFiles(TableIndex table_id, const DuckLakeBranchChain &chain) const;
	//! The chain a read names, the attached chain when it names none
	const DuckLakeBranchChain &ReadChain(optional_ptr<const DuckLakeBranchChain> chain) const;
	//! Adds the delete events the selected files lack in the view of the chain, on the branch of the commit
	static string FileEndEvents(const DuckLakeBranchChain &chain, const string &visibility_table,
	                            const string &file_id_column, const string &filter_column, const string &id_list,
	                            const string &snapshot);
	virtual string GetFileColumnStatsTableStatement();
	virtual string GetTableColumnStatsTableStatement();
	//! Get the version string written to ducklake_metadata
	virtual string GetVersionString();
	virtual DuckLakeMetadata LoadDuckLake();

	virtual unique_ptr<QueryResult> Execute(DuckLakeSnapshot snapshot, string &query);
	virtual unique_ptr<QueryResult> Execute(string &query);
	//! Runs statements, failing where Postgres would wait for a row that another transaction holds
	virtual unique_ptr<QueryResult> ExecuteWithoutWaiting(DuckLakeSnapshot snapshot, string &query);
	//! Runs the statements in a transaction of their own, rolled back when one of them fails
	virtual unique_ptr<QueryResult> ExecuteInTransaction(string &query);
	//! Runs statements that drop metadata tables atomically, failing where the drop would wait for their readers
	virtual unique_ptr<QueryResult> ExecuteDropInTransaction(string &query);

	virtual unique_ptr<QueryResult> Query(DuckLakeSnapshot snapshot, string &query);
	virtual unique_ptr<QueryResult> Query(string &query);

	//! Rvalue sugar so call sites can pass `R"(...)"` and `StringUtil::Format(...)` directly.
	//! Named-rvalue decays to an lvalue inside, so the virtual dispatch still picks up the
	//! string-ref overrides without derived classes needing to add anything.
	unique_ptr<QueryResult> Execute(string &&query);
	unique_ptr<QueryResult> Query(DuckLakeSnapshot snapshot, string &&query);
	unique_ptr<QueryResult> Query(string &&query);
	//! Reads at the head of the catalog rather than in the view of the transaction
	unique_ptr<QueryResult> QueryAtHead(string query);
	//! Reads at the head of the catalog, failing where the read would wait for a lock
	virtual unique_ptr<QueryResult> TryQueryAtHead(string query);

protected:
	void SubstituteCatalogPlaceholders(string &query) const;
	void SubstituteCatalogPlaceholders(string &query, const string &metadata_catalog) const;
	void SubstituteTransactionPlaceholders(DuckLakeSnapshot snapshot, string &query) const;
	//! The snapshot time of a commit, the current time when its batch runs
	virtual string SnapshotTimeSql() const;
	//! Whether an isolation level of a metadata catalog is READ COMMITTED
	static bool IsReadCommitted(const Value &isolation_level);

public:
	static void SubstituteSnapshotPlaceholders(const DuckLakeSnapshot &snapshot, string &query);
	//! Fills the ids of a snapshot into a statement of the commit batch and leaves its other placeholders
	static string FillSnapshotIds(const DuckLakeSnapshot &snapshot, const string &statement);
	//! Pure SQL templates (use `{METADATA_CATALOG}` placeholder) — caller substitutes + executes.
	//! Both used by the regular metadata-manager methods and by server-side commit, which runs the
	//! SQL on a fresh Connection without going through the metadata-manager wrapper.
	static string LatestSnapshotQuery();
	//! With table ids only those tables' stats are read
	static string GlobalTableStatsQuery(bool include_exactness, const vector<TableIndex> &table_ids = {});
	//! The filter that selects the head of the snapshots the predicate matches
	static string HeadSnapshotFilter(const string &head_predicate);
	//! The head of the snapshots the predicate selects with the catalog version and its branch
	static string HeadSnapshotQuery(const string &head_predicate);
	//! Pure parsers for the results of the above queries.
	static unique_ptr<DuckLakeSnapshot> ParseSnapshot(QueryResult &result,
	                                                  optional_ptr<string> catalog_version = nullptr);
	static vector<DuckLakeGlobalStatsInfo> ParseGlobalTableStats(QueryResult &result);
	//! Take the table sizes that stats rows lack from the live data files of the source
	static void FillMissingTableSizes(vector<DuckLakeGlobalStatsInfo> &stats,
	                                  const std::function<unique_ptr<QueryResult>(string)> &executor,
	                                  const string &data_files);
	//! Whether the result contains a column with the given name
	static bool ResultHasColumn(QueryResult &result, const string &name);

	//! Get the catalog information for a specific snapshot
	//! With more tables than max_tables it has their names in place of the tables and their partition and sort keys
	virtual DuckLakeCatalogInfo GetCatalogForSnapshot(DuckLakeSnapshot snapshot,
	                                                  optional_idx max_tables = optional_idx());
	//! How many snapshots up to the newest one are gone from the attached branch
	idx_t CountExpiredSnapshots(idx_t newest_snapshot_id);
	//! Whether the attached branch still sees a snapshot of the schema version
	bool HasSnapshotAtSchemaVersion(idx_t schema_version);
	//! The tables of the range at the snapshot with their partition and sort keys, for the schemas with a given path
	DuckLakeCatalogInfo GetTablesForSnapshot(DuckLakeSnapshot snapshot, const DuckLakeTableRange &table_range,
	                                         const map<SchemaIndex, string> &schema_paths,
	                                         const DuckLakeTableRowKinds &row_kinds);
	using SnapshotQueryExecutor = std::function<unique_ptr<QueryResult>(DuckLakeSnapshot, string)>;
	//! Transaction-free build of the catalog snapshot. Caller supplies a snapshot-aware query
	//! executor (responsible for `{METADATA_CATALOG}` / `{SNAPSHOT_ID}` substitution) plus the
	//! data path and separator used for resolving stored relative paths, the rows are those of the chain
	static DuckLakeCatalogInfo BuildCatalogForSnapshot(DuckLakeSnapshot snapshot,
	                                                   const SnapshotQueryExecutor &query_executor,
	                                                   const string &base_data_path, const string &separator,
	                                                   bool supports_v1_1_metadata, bool row_visibility,
	                                                   const DuckLakeBranchChain &chain,
	                                                   optional_idx max_tables = optional_idx());
	//! The partition and sort keys of the tables of the snapshot, without the rest of the catalog
	static DuckLakeCatalogInfo BuildTableKeysForSnapshot(DuckLakeSnapshot snapshot,
	                                                     const SnapshotQueryExecutor &query_executor,
	                                                     bool row_visibility, const DuckLakeBranchChain &chain);
	//! The global stats of every table of the snapshot, or of the given tables
	virtual vector<DuckLakeGlobalStatsInfo> GetGlobalTableStats(DuckLakeSnapshot snapshot,
	                                                            const vector<TableIndex> &table_ids = {});
	//! The global stats of tables that load in blocks, without the bounds once a commit follows the snapshot
	vector<DuckLakeGlobalStatsInfo> GetBlockTableStats(DuckLakeSnapshot snapshot, const vector<TableIndex> &table_ids);
	vector<DuckLakeGlobalStatsInfo> GetBlockTableStats(DuckLakeSnapshot snapshot,
	                                                   const DuckLakeTableRange &table_range);
	//! Get the record count of every table that has global stats
	virtual map<TableIndex, idx_t> GetTableRecordCounts(DuckLakeSnapshot snapshot);
	//! The projection lists the top-level columns that the scan reads, all of them if it is not set
	virtual vector<DuckLakeFileListEntry>
	GetFilesForTable(DuckLakeTableEntry &table, DuckLakeSnapshot snapshot,
	                 const FilterPushdownInfo *filter_info = nullptr, bool include_local_changes = true,
	                 optional_ptr<const vector<DuckLakeProjectedColumn>> projection = nullptr);
	//! The change readers read the chain they are given, the attached chain when they are given none
	virtual vector<DuckLakeFileListEntry>
	GetTableInsertions(DuckLakeTableEntry &table, DuckLakeSnapshot start_snapshot, DuckLakeSnapshot snapshot,
	                   optional_ptr<const vector<DuckLakeProjectedColumn>> projection = nullptr,
	                   optional_ptr<const DuckLakeBranchChain> read_chain = nullptr);
	virtual vector<DuckLakeDeleteScanEntry>
	GetTableDeletions(DuckLakeTableEntry &table, DuckLakeSnapshot start_snapshot, DuckLakeSnapshot snapshot,
	                  bool include_local_changes = true,
	                  optional_ptr<const vector<DuckLakeProjectedColumn>> projection = nullptr,
	                  optional_ptr<const DuckLakeBranchChain> read_chain = nullptr);
	//! A delete file of main that begins in the range follows the one before it, which lists the rows both hold
	static void SetPreviousDeleteFiles(vector<DuckLakeDeleteScanEntry> &files);
	//! The earlier delete files of the view dating the rows the chosen files of the entries copied
	void ReadEarlierDeleteFiles(DuckLakeTableEntry &table, DuckLakeSnapshot end_snapshot,
	                            vector<DuckLakeDeleteScanEntry> &files, const vector<idx_t> &copied_entries,
	                            const DuckLakeBranchChain &chain);
	//! The snapshots of the range that rewrote data files of the table and still exist, memoized for the attached chain
	set<idx_t> GetTableRewriteSnapshots(TableIndex table_id, DuckLakeSnapshot start_snapshot, DuckLakeSnapshot snapshot,
	                                    optional_ptr<const DuckLakeBranchChain> read_chain = nullptr);
	//! Forgets the memoized rewrite snapshots, as an expiry of the transaction removes some of them
	void ClearRewriteSnapshotsMemo();
	virtual vector<DuckLakeFileListExtendedEntry>
	GetExtendedFilesForTable(DuckLakeTableEntry &table, DuckLakeSnapshot snapshot,
	                         const FilterPushdownInfo *filter_info = nullptr,
	                         optional_ptr<const vector<DuckLakeProjectedColumn>> projection = nullptr);
	//! Sets the schema version of the partition spec of the files written with an older spec
	void SetPartitionSchemaVersions(DuckLakeTableEntry &table, vector<DuckLakeCompactionFileEntry> &files);
	virtual vector<DuckLakeCompactionFileEntry> GetFilesForCompaction(DuckLakeTableEntry &table, CompactionType type,
	                                                                  double deletion_threshold,
	                                                                  DuckLakeSnapshot snapshot,
	                                                                  DuckLakeFileSizeOptions options);
	virtual idx_t GetBeginSnapshotForTable(TableIndex table_id);
	//! The begin snapshot and schema version of the latest version row of the table at or below the schema version.
	//! The table is the same at both versions, and the snapshot has the version, so it can load the cached schema
	virtual DuckLakeSnapshot GetSchemaVersionRowSnapshot(TableIndex table_id, idx_t schema_version);
	//! The snapshot that created the table, with the schema version of that snapshot, or with the schema version that
	//! was asked for if the snapshot was expired
	DuckLakeSnapshot GetTableCreationSnapshot(TableIndex table_id, idx_t schema_version);
	//! The snapshot that loads a table at a schema version, on a branch its own, that of the fork or of a version row
	DuckLakeSnapshot GetSnapshotForSchemaVersion(TableIndex table_id, idx_t schema_version, idx_t registrar = 0);
	//! The statement that finds it for a branch, the given snapshot stands before the fork and the version rows
	static string VersionSnapshotSql(const DuckLakeBranchChain &chain, TableIndex table_id, idx_t schema_version,
	                                 optional_ptr<const DuckLakeSnapshot> snapshot);
	virtual DuckLakeTableSchemaVersions GetTableSchemaVersions(TableIndex table_id, DuckLakeSnapshot snapshot);
	//! The net row count of the data files that were committed before the snapshot's next file id
	virtual idx_t GetNetDataFileRowCount(TableIndex table_id, DuckLakeSnapshot snapshot);
	virtual optional_idx GetNetDataFileRowCountForStats(TableIndex table_id, DuckLakeSnapshot snapshot);
	virtual idx_t GetNetInlinedRowCount(const Identifier &inlined_table_name, DuckLakeSnapshot snapshot);
	//! The number of rows of a table, in data files and inlined, or invalid if it cannot be computed exactly
	virtual optional_idx GetNetRowCount(DuckLakeTableEntry &table, DuckLakeSnapshot snapshot);
	//! SQL builders for stats-refresh metadata lookups; caller substitutes placeholders + executes.
	//! With require_exact, the count is NULL if any visible file is only partially visible to the snapshot.
	//! With exclude_new_files, the files of the commit, which can already be in the catalog, are not counted.
	static string GetNetDataFileRowCountSql(TableIndex table_id, const Identifier &inlined_deletion_table,
	                                        bool file_events, const DuckLakeBranchChain &chain,
	                                        bool require_exact = false, bool exclude_new_files = false);
	//! The rows that are stored, deleted ones included, and the rows that are live
	static string GetInlinedRowCountsSql(const Identifier &inlined_table_name, const DuckLakeInlinedColNames &col_names,
	                                     bool row_visibility);
	//! With initial_defaults, each row also holds the initial default of its column as it is stored
	static string GetTableColumnSchemaSql(TableIndex table_id, bool row_visibility, const DuckLakeBranchChain &chain,
	                                      bool initial_defaults = false);
	static string GetInlinedTableNamesSql(TableIndex table_id, bool row_visibility, const DuckLakeBranchChain &chain);
	static string GetInlinedTablesBeforeSchemaChangeSql(TableIndex table_id, bool row_visibility,
	                                                    const DuckLakeBranchChain &chain);
	//! The columns of each inlined data table at its schema version, in the lineage where the catalog has one
	static string GetInlinedTableColumnsSql(optional_idx table_id, bool row_visibility,
	                                        const DuckLakeBranchChain &chain, bool lineage_columns);
	//! The inserts of the given rows, in batches
	static string InsertValuesSql(const string &table_name, const vector<string> &values);
	//! The inserts of the given rows into the given table, in batches
	static string InsertValuesIntoSql(const string &qualified_table_name, const vector<string> &values);
	virtual identifier_set_t GetInlinedTableNames(TableIndex table_id);
	//! The registered inlined data tables that can hold rows of the snapshot, at a branch all those of its chain
	vector<DuckLakeInlinedTableInfo> GetRegisteredInlinedTables(TableIndex table_id, DuckLakeSnapshot snapshot);
	//! The inlined data tables that a snapshot reads, without the tables that another attach dropped
	virtual vector<DuckLakeInlinedTableInfo> GetInlinedDataTables(const DuckLakeTableEntry &table,
	                                                              DuckLakeSnapshot snapshot);
	//! The files scheduled before an ISO 8601 timestamp (all of them if it is empty) that nothing else refers to
	virtual vector<DuckLakeFileForCleanup> GetOldFilesForCleanup(ClientContext &context, const string &older_than);
	//! The files in the data path that are not referenced by the metadata
	virtual vector<DuckLakeFileForCleanup> GetOrphanFilesForCleanup(const string &older_than);
	virtual vector<DuckLakeFileForCleanup> GetFilesForCleanup(ClientContext &context, const string &older_than,
	                                                          CleanupType type);
	//! The paths of the files the metadata refers to, without the scheduled files that a cleanup of old files removes
	virtual vector<string> GetKnownFilePaths(CleanupType type, const string &older_than);
	//! Throws when another transaction committed beside the migration of this one, whose view misses that commit
	void VerifyNoCommitBesideMigration();
	//! The names of the tables of the metadata catalog
	virtual vector<string> GetMetadataTableNames();
	//! The contents of a table of the metadata catalog
	virtual unique_ptr<QueryResult> ReadMetadataTable(const string &table_name);

	virtual void RemoveFilesScheduledForCleanup(const vector<DuckLakeFileForCleanup> &cleaned_up_files);
	static string DropSchemas(const set<SchemaIndex> &ids, bool row_visibility, const DuckLakeBranchChain &chain);
	static string DropTables(const set<TableIndex> &ids, bool renamed, bool file_events, bool row_visibility,
	                         const DuckLakeBranchChain &chain);
	static string DropViews(const set<TableIndex> &ids, bool renamed, bool drop_view_column_tags, bool row_visibility,
	                        const DuckLakeBranchChain &chain);
	static string DropMacros(const set<MacroIndex> &ids, bool row_visibility, const DuckLakeBranchChain &chain);

	//! Emits the INSERT for new schemas. Caller supplies resolved paths (one per schema, same order)
	//! since path resolution depends on the catalog's data_path / separator (instance state).
	static string WriteNewSchemas(const vector<DuckLakeSchemaInfo> &new_schemas,
	                              const vector<DuckLakePath> &resolved_paths, bool supports_v1_1_metadata,
	                              bool row_visibility, const DuckLakeBranchChain &chain);
	//! Emits the INSERT for new tables and their columns. Caller supplies resolved paths (one per
	//! table, same order). commit_snapshot is currently unused by the body — kept off the signature.
	static string WriteNewTables(const vector<DuckLakeTableInfo> &new_tables,
	                             const vector<DuckLakePath> &resolved_paths, bool row_visibility,
	                             const DuckLakeBranchChain &chain);
	static string WriteNewViews(const vector<DuckLakeViewInfo> &new_views, bool row_visibility,
	                            const DuckLakeBranchChain &chain);
	//! Emits the partition-key diff SQL. Caller supplies the existing partition state (fetched
	//! via BuildTableKeysForSnapshot) since the diff is computed against it.
	static string WriteNewPartitionKeys(const vector<DuckLakePartitionInfo> &existing_partitions,
	                                    const vector<DuckLakePartitionInfo> &new_partitions, bool row_visibility,
	                                    const DuckLakeBranchChain &chain);
	//! Maps the id of a last new spec that equals the committed spec, which is not written, to the committed id
	static unordered_map<idx_t, idx_t>
	GetUnchangedPartitionIds(const vector<DuckLakePartitionInfo> &existing_partitions,
	                         const vector<DuckLakePartitionInfo> &new_partitions);
	//! Emits the sort-key diff SQL. Caller supplies the existing sort state (fetched via
	//! BuildTableKeysForSnapshot) since the diff is computed against it.
	static string WriteNewSortKeys(const vector<DuckLakeSortInfo> &existing_sorts,
	                               const vector<DuckLakeSortInfo> &new_sorts, bool row_visibility,
	                               const DuckLakeBranchChain &chain);
	static string WriteDroppedColumns(const vector<DuckLakeDroppedColumn> &dropped_columns, bool row_visibility,
	                                  const DuckLakeBranchChain &chain);
	//! Formats a column set as a SQL list of (table_id, column_id) rows
	static string WriteColumnIdPairs(const map<TableIndex, set<FieldIndex>> &columns);
	//! Rewrite the bounds of committed files and tables written while a widened column was FLOAT
	static string WriteFloatWidenedStats(const map<TableIndex, set<FieldIndex>> &widened_columns,
	                                     const map<TableIndex, set<FieldIndex>> &cleared_columns, idx_t next_file_id,
	                                     const DuckLakeBranchChain &chain);
	//! Clear the bounds of added files of the columns retyped to a finer timestamp unit, and of their tables
	static string WriteRefinedTimestampStats(const map<TableIndex, set<FieldIndex>> &refined_columns,
	                                         idx_t next_file_id, const DuckLakeBranchChain &chain);
	static string WriteExpiredColumnTags(const vector<DuckLakeDroppedColumn> &dropped_columns, bool row_visibility,
	                                     const DuckLakeBranchChain &chain);
	static string WriteNewColumns(const vector<DuckLakeNewColumn> &new_columns, bool row_visibility,
	                              const DuckLakeBranchChain &chain);
	//! Columns added and dropped in the same commit, which begin and end in its snapshot
	static string WriteDroppedNewColumns(const vector<DuckLakeNewColumn> &columns, bool row_visibility,
	                                     const DuckLakeBranchChain &chain);
	static string WriteNewTags(const vector<DuckLakeTagInfo> &new_tags, bool row_visibility,
	                           const DuckLakeBranchChain &chain);
	static string WriteNewTableOptions(const vector<DuckLakeConfigOption> &new_options);
	static string WriteNewColumnTags(const vector<DuckLakeColumnTagInfo> &new_tags, bool row_visibility,
	                                 const DuckLakeBranchChain &chain);
	static string WriteNewViewColumnTags(const vector<DuckLakeViewColumnTagInfo> &new_tags, bool row_visibility,
	                                     const DuckLakeBranchChain &chain);
	//! SQL that writes new data files, shared with the server-side commit path. Returns SQL with
	//! {METADATA_CATALOG} / {SNAPSHOT_ID} placeholders. Caller supplies resolved paths (one per file,
	//! same order) since path policy differs across callers (schema-relative vs. always-absolute).
	static string WriteNewDataFilesSqlBatch(const vector<DuckLakeFileInfo> &new_files,
	                                        const vector<DuckLakePath> &resolved_paths, bool supports_v1_1_metadata,
	                                        bool file_events, const DuckLakeBranchChain &chain);
	//! Opt-in fast-path: if this backend supports the DuckDB Appender API, write the files directly
	bool TryAppendDataFiles(DuckLakeSnapshot &commit_snapshot, const vector<DuckLakeFileInfo> &new_files,
	                        const vector<DuckLakeTableInfo> &new_tables);
	virtual string WriteNewInlinedData(ClientContext &context, DuckLakeSnapshot &commit_snapshot,
	                                   const vector<DuckLakeInlinedDataInfo> &new_data,
	                                   const vector<DuckLakeTableInfo> &new_tables,
	                                   const vector<DuckLakeTableInfo> &new_inlined_data_tables_result,
	                                   vector<unique_ptr<SQLStatement>> &inlined_inserts);
	static string WriteNewInlinedDeletes(const vector<DuckLakeDeletedInlinedDataInfo> &new_deletes,
	                                     const DuckLakeInlinedColNames &col_names, bool row_visibility);
	//! Creates the INSERT INTO {METADATA_CATALOG}.<inlined_table_name> VALUES (...) batch.
	static string FormatInlinedDataInsert(const Identifier &inlined_table_name, idx_t row_id_start,
	                                      bool has_preserved_row_ids, const vector<int64_t> *row_ids,
	                                      const vector<string> &cells_per_row, bool row_visibility, idx_t branch_id);
	//! The prefix of the name of every inlined deletion table
	static constexpr const char *INLINED_DELETION_TABLE_PREFIX = "ducklake_inlined_delete_";
	//! Static deterministic name of the per-table inlined deletion table.
	static Identifier InlinedFileDeletionTableName(TableIndex table_id);
	//! Pure SQL builder for inlined file deletions (CREATE TABLE IF NOT EXISTS + INSERT). Sets
	//! created_new_table when a new ducklake_inlined_delete_<id> table was emitted.
	static string WriteNewInlinedFileDeletesSql(const vector<DuckLakeInlinedFileDeletionInfo> &new_deletes,
	                                            bool &created_new_table, bool row_visibility, idx_t branch_id = 0);
	//! SQL branch of WriteNewInlinedFileDeletes — returns the CREATE/INSERT statements and marks the
	//! metadata-manager cache for clearing when a new per-table deletion table is created.
	string WriteNewInlinedFileDeletesSqlBatch(const vector<DuckLakeInlinedFileDeletionInfo> &new_deletes);
	//! The inlined deletion rows of the alias that apply at the read snapshot, those of the chain from 2.0 on
	static string InlinedDeletionView(bool branch_aware, const DuckLakeBranchChain &chain, const string &alias,
	                                  const string &read_snapshot);
	//! The same for the attached chain
	string InlinedDeletionView(const string &alias, const string &read_snapshot) const;
	//! Get the name of the inlined deletion table for a given table ID
	virtual Identifier GetInlinedDeletionTableName(TableIndex table_id, DuckLakeSnapshot snapshot,
	                                               bool include_local_changes = true,
	                                               optional_ptr<const DuckLakeBranchChain> read_chain = nullptr);
	//! Whether the catalog keeps the verdicts of the deletion table probes across transactions, not for a given chain
	bool KeepsInlinedDeletionVerdicts(optional_ptr<const DuckLakeBranchChain> read_chain = nullptr) const;
	//! Whether the inlined deletion table exists, for the reads of the transaction's snapshot, now for a given chain
	bool InlinedDeletionTableExists(const Identifier &table_name,
	                                optional_ptr<const DuckLakeBranchChain> read_chain = nullptr);
	//! Whether the inlined deletion table exists now, for the checks of a commit
	bool CommittedInlinedDeletionTableExists(const Identifier &table_name);
	//! Whether a probe of one table costs a round trip, so that one listing per snapshot serves every probe
	virtual bool ListsInlinedDeletionTables() const {
		return false;
	}
	unordered_set<string> ListInlinedDeletionTables();
	//! The tables of the metadata schema whose names begin with the prefix, asked of the server where it lists them
	virtual unordered_set<string> ListMetadataTables(const string &prefix);
	static unordered_set<string> ReadTableNames(QueryResult &result);
	//! The inlined data tables main and the branches registered, each with the id of its table
	vector<pair<TableIndex, DuckLakeInlinedTableInfo>> ReadInlinedTableRegistrations(const vector<idx_t> &branch_ids);
	//! The inlined tables of the catalog and the inlined data tables each of the branches registered, sorted by name
	DuckLakeInlinedTables ListInlinedTables(const vector<idx_t> &branch_ids);
	//! The data files and delete files with an event of one of the branches and no event of another branch
	//! An event of a branch up to its kept snapshot counts as one of another branch
	DuckLakeBranchFiles ListBranchFiles(const vector<idx_t> &branch_ids, const map<idx_t, idx_t> &kept);
	//! The listing of the inlined deletion tables the transaction's snapshot shares
	shared_ptr<const unordered_set<string>> InlinedDeletionTables();
	//! Also drops the empty inlined data tables of the replaced tables
	virtual string WriteNewInlinedTables(ClientContext &context, DuckLakeSnapshot commit_snapshot,
	                                     const vector<DuckLakeTableInfo> &tables,
	                                     const set<TableIndex> &replaced_tables);
	//! Drop the current inlined data table of a table if it holds no rows
	string DropInlinedTableIfEmpty(TableIndex table_id, const DuckLakeTableEntry &table);
	//! A query that returns a row if the inlined data table holds any row
	static string InlinedTableHasRowsQuery(const Identifier &table_name);
	//! Drops an inlined data table of main with its registration
	static string DropInlinedTableSql(idx_t table_id, idx_t schema_version, const Identifier &table_name,
	                                  bool row_visibility);
	//! The inlined data table that takes new rows of a table, the current one or one the batch creates
	Identifier InlinedTableForNewRows(DuckLakeSnapshot &commit_snapshot, TableIndex table_id,
	                                  const DuckLakeTableSchemaVersions &schema_versions,
	                                  optional_ptr<const DuckLakeTableInfo> new_inlined_table,
	                                  const vector<DuckLakeTableInfo> &new_tables, bool schema_changes,
	                                  bool raises_schema_version, bool &new_schema_version, string &batch_query);
	virtual Identifier GetInlinedTableQueries(DuckLakeSnapshot commit_snapshot, const DuckLakeTableInfo &table,
	                                          vector<string> &inlined_tables, string &inlined_table_queries);
	//! The name of an inlined data table, a branch other than main ends it with its id
	static Identifier InlinedTableNameFor(idx_t table_id, idx_t schema_version, idx_t branch_id = 0);
	//! The table id of an inlined data table, a branch ends the name with its id, invalid for any other name
	static optional_idx ParseInlinedTableName(const string &name, idx_t &schema_version, optional_idx &branch_id);
	static string InlinedTableDdlSql(const Identifier &table_name, const string &column_defs,
	                                 const DuckLakeInlinedColNames &col_names, bool row_visibility);
	DuckLakeInlinedColNames InlinedColNames() const;
	static string InlinedTableRegistrationTuple(idx_t table_id, const Identifier &table_name, idx_t schema_version,
	                                            bool row_visibility, idx_t branch_id);
	//! The registration of the newest inlined data table the branch registered for the table, main is branch 0
	static string LatestInlinedTableQuery(idx_t table_id, bool row_visibility, idx_t branch_id = 0);
	static string DropDataFiles(const set<DataFileIndex> &dropped_files, bool file_events,
	                            const DuckLakeBranchChain &chain);
	//! The deletes recorded against the given data files of the table at the snapshot
	static string GetDeleteCountForDataFilesSql(TableIndex table_id, const set<DataFileIndex> &file_ids,
	                                            const Identifier &inlined_deletion_table, bool file_events,
	                                            const DuckLakeBranchChain &chain);
	//! Selects the given data files that are still in the metadata
	static string GetExistingDataFilesSql(const set<DataFileIndex> &files);
	//! Selects the given columns that a live data file of the table records values of, or holds the default of
	static string GetColumnsWithRecordedValuesSql(TableIndex table_id, const set<FieldIndex> &column_ids,
	                                              bool file_events);
	//! Selects the given columns that may hold values other than NULL in a live data file of the table
	static string GetColumnsWithFileValuesSql(TableIndex table_id, const set<FieldIndex> &column_ids,
	                                          const map<FieldIndex, idx_t> &null_default_columns, bool file_events);
	//! Selects the versions of the given columns with their begin snapshot, whether their initial default is NULL and
	//! whether they are top level columns
	static string GetColumnDefaultsSql(TableIndex table_id, const set<FieldIndex> &column_ids);
	//! Selects the number of live inlined values of each check, the checks of a table are consecutive
	static string GetInlinedValuesSql(const vector<DuckLakeInlinedValueCheck> &checks,
	                                  const DuckLakeInlinedColNames &col_names, bool row_visibility);
	//! Selects the given tables or views a commit of the branch renamed after the snapshot
	static string GetRenamedAfterSnapshotSql(const string &metadata_table_name, const string &id_name,
	                                         const set<TableIndex> &ids, bool row_visibility, idx_t branch_id);
	//! Caller supplies one resolved path per overwritten file, in the same order.
	static string DeleteOverwrittenDeleteFiles(const vector<DuckLakeOverwrittenDeleteFile> &overwritten_files,
	                                           const vector<DuckLakePath> &resolved_paths, bool file_events);
	//! Caller supplies one resolved path per new delete file, in the same order.
	static string WriteNewDeleteFiles(const vector<DuckLakeDeleteFileInfo> &new_delete_files,
	                                  const vector<DuckLakePath> &resolved_paths, bool write_row_group_count,
	                                  bool file_events, const DuckLakeBranchChain &chain);
	static string WriteNewMacros(const vector<DuckLakeMacroInfo> &new_macros, bool row_visibility);

	virtual vector<DuckLakeColumnMappingInfo> GetColumnMappings(optional_idx start_from);
	//! The column mappings with the ids
	vector<DuckLakeColumnMappingInfo> GetColumnMappings(const set<idx_t> &mapping_ids);
	static string WriteNewColumnMappings(const vector<DuckLakeColumnMappingInfo> &new_column_mappings);
	//! Caller supplies one resolved path per compaction, in the same order.
	static string WriteMergeAdjacent(const vector<DuckLakeCompactedFileInfo> &compactions,
	                                 const vector<DuckLakePath> &resolved_paths, bool file_events);
	static string WriteDeleteRewrites(const vector<DuckLakeCompactedFileInfo> &compactions, bool file_events,
	                                  const DuckLakeBranchChain &chain);
	//! For MERGE_ADJACENT_TABLES, resolved_paths is one path per compaction; for REWRITE_DELETES it
	//! is ignored.
	static string WriteCompactions(const vector<DuckLakeCompactedFileInfo> &compactions, CompactionType type,
	                               const vector<DuckLakePath> &resolved_paths, bool file_events,
	                               const DuckLakeBranchChain &chain);
	//! SQL templates with {METADATA_CATALOG} / {SNAPSHOT_ID} / {BRANCH_ID} placeholders, shared with the
	//! server-side commit path.
	static string InsertSnapshotSql(bool write_branch_id);
	static string WriteSnapshotChangesSql(const SnapshotChangeInfo &change_info,
	                                      const DuckLakeSnapshotCommit &commit_info, bool write_branch_id);
	//! With the guard a statement that numbered rows fails unless the stats row holds the row counter the commit read
	static string UpdateGlobalTableStatsSql(const DuckLakeGlobalStatsInfo &stats, bool write_stats_exactness,
	                                        bool guard_row_counter);
	static string ReadRowCountersSql(const vector<TableIndex> &table_ids);
	//! A value whose cast fails unless the stats row of the table holds the base
	static string GuardedRowCounterSql(TableIndex table_id, idx_t base, idx_t next_row_id);
	//! A value whose cast fails when the table has a stats row
	static string GuardedFirstRowCounterSql(TableIndex table_id, idx_t next_row_id);
	//! The guarded statement that moves the row counter of a table and writes none of its statistics
	static string MoveRowCounterSql(const DuckLakeGlobalStatsInfo &stats);
	static string InsertTableColumnStatsSql(const DuckLakeGlobalStatsInfo &stats, bool write_stats_exactness);
	//! Set the stored table sizes to the size of the live data files, and the known record counts of the given tables
	//! to the rows of the live data files
	static string RefreshTableSizesSql(const set<TableIndex> &table_ids, const set<TableIndex> &record_count_tables,
	                                   bool file_events);
	//! Add the rows stored in the inlined data tables to a known record count
	static string AddInlinedRowCountsSql(TableIndex table_id, const vector<Identifier> &inlined_table_names);
	static SnapshotChangeInfo
	GetSnapshotAndStatsAndChanges(SnapshotAndStats &current_snapshot,
	                              const std::function<unique_ptr<QueryResult>(string)> &executor, const string &query,
	                              bool file_events, const DuckLakeBranchChain &chain);
	//! The head predicate selects the snapshots of the commit lineage, the commit branch the changes that conflict
	static string SnapshotAndStatsAndChangesQuery(bool include_exactness, bool branch_aware,
	                                              const string &head_predicate, idx_t commit_branch_id);
	//! The query of the conflict check, which must read the latest snapshot and the table stats consistently
	virtual string GetSnapshotAndStatsAndChangesQuery(DuckLakeSnapshot snapshot, bool include_exactness) const;
	//! The head stays unset when the lineage of a branch holds no snapshot
	static SnapshotChangeInfo ParseSnapshotAndStatsAndChanges(QueryResult &result, SnapshotAndStats &current_snapshot,
	                                                          const DuckLakeBranchChain &chain);
	virtual unique_ptr<DuckLakeSnapshot> GetSnapshot();
	//! Whether the metadata statements run on DuckDB itself, rather than through the scanner of another database
	static bool IsDuckDBMetadataType(const string &metadata_type);
	//! Throws when the newest expired snapshot a time travel by timestamp could see is its resolved snapshot or newer
	void CheckSnapshotAfterExpiredGap(const DuckLakeSnapshot &snapshot, const Value &timestamp,
	                                  idx_t newest_snapshot_id, const set<idx_t> &expired_in_transaction);
	//! The same over the snapshots a given chain reads
	void CheckSnapshotAfterExpiredGap(const DuckLakeSnapshot &snapshot, const Value &timestamp,
	                                  idx_t newest_snapshot_id, const set<idx_t> &expired_in_transaction,
	                                  const DuckLakeBranchChain &chain);
	//! The tables whose values the snapshots after `after_snapshot` up to `last_snapshot` may have removed
	//! Returns false if their changes cannot all be read
	bool GetTablesWithRemovedValues(idx_t after_snapshot, idx_t last_snapshot, set<TableIndex> &result);
	//! A REST catalog reads a timestamp without a time zone with the context of the statement of the AT clause
	virtual unique_ptr<DuckLakeSnapshot> GetSnapshot(BoundAtClause &at_clause, SnapshotBound bound,
	                                                 idx_t newest_snapshot_id,
	                                                 optional_ptr<ClientContext> context = nullptr);
	//! The snapshot of the AT clause among the snapshots a chain reads up to the newest one, unset when it reads none
	unique_ptr<DuckLakeSnapshot> FindSnapshot(const BoundAtClause &at_clause, SnapshotBound bound,
	                                          idx_t newest_snapshot_id, const DuckLakeBranchChain &chain);
	//! Fails for an AT clause that names no snapshot
	[[noreturn]] static void ThrowSnapshotNotFound(const BoundAtClause &at_clause);
	//! The newest snapshot a chain reads, unset when it reads none
	unique_ptr<DuckLakeSnapshot> GetHeadSnapshot(const DuckLakeBranchChain &chain);
	//! Reads the commit a pick or a revert names by its branch and snapshot id, false when the branch holds none
	bool ReadPickedCommit(DuckLakePickedCommit &commit);
	//! Reads the commits the chain of a picked commit holds between two snapshot ids, by their snapshot id
	map<idx_t, DuckLakePickedCommit> ReadPickedCommits(const DuckLakePickedCommit &commit, idx_t first_snapshot_id,
	                                                   idx_t last_snapshot_id);
	//! The reverts and old compactions of a chain, fails where an old lake lost a change list behind the commit
	map<idx_t, SnapshotChangeInformation> ReadRevertsAndCompactions(const DuckLakePickedCommit &commit,
	                                                                idx_t last_snapshot_id);
	//! Whether DuckDB 1.4 or older can have flushed inlined rows of a table that a commit changed, listed or not
	bool CanPrecedeOldFlush(const DuckLakePickedCommit &commit, TableIndex table_id, bool listed);
	//! The columns and nested fields a table has at a snapshot of a chain, by their column id
	map<idx_t, DuckLakeColumnRow> GetTableColumnRows(TableIndex table_id, DuckLakeSnapshot snapshot,
	                                                 const DuckLakeBranchChain &chain);

	virtual idx_t GetNextColumnId(TableIndex table_id);
	//! The next free column id of every table, from the column id counter on 2.0 and from its column ids below 2.0
	unordered_map<idx_t, idx_t> GetNextColumnIds();
	virtual unique_ptr<QueryResult> ReadInlinedData(DuckLakeSnapshot snapshot, const Identifier &inlined_table_name,
	                                                const vector<string> &columns_to_read);
	virtual unique_ptr<QueryResult> ReadInlinedDataInsertions(DuckLakeSnapshot start_snapshot,
	                                                          DuckLakeSnapshot end_snapshot,
	                                                          const Identifier &inlined_table_name,
	                                                          const vector<string> &columns_to_read);
	virtual unique_ptr<QueryResult> ReadInlinedDataDeletions(DuckLakeSnapshot start_snapshot,
	                                                         DuckLakeSnapshot end_snapshot,
	                                                         const Identifier &inlined_table_name,
	                                                         const vector<string> &columns_to_read);
	virtual unique_ptr<QueryResult> ReadAllInlinedDataForFlush(DuckLakeSnapshot snapshot,
	                                                           const Identifier &inlined_table_name,
	                                                           const DuckLakeTableEntry &table,
	                                                           const string &sort_order_sql,
	                                                           const vector<string> &columns_to_read);
	//! The deleted versions of the inlined rows that a flush writes, the ends of other branches on them rehomed
	virtual DuckLakeDeletedRowVersions GetDeletedInlinedRowVersions(DuckLakeTableEntry &table,
	                                                                const Identifier &inlined_table_name,
	                                                                DuckLakeSnapshot snapshot,
	                                                                DuckLakeRehomedRowEnds &rehomed_rows);
	//! The inlined deletions of rows of data files, which a flush writes to delete files
	//! Sets has_unlisted_files when the table holds inlined deletions of data files that left the catalog
	virtual vector<DuckLakeInlinedFileDeletionEntry>
	GetInlinedFileDeletionsForFlush(DuckLakeTableEntry &table, DuckLakeSnapshot snapshot, bool &has_unlisted_files);
	//! SQL builders for the stats-refresh queries used by DuckLakeTransactionState::RecomputeGlobalStatsAfterRewrite.
	//! Caller substitutes `{METADATA_CATALOG}` / `{SNAPSHOT_ID}` and executes via the commit context's executor.
	static string ReadInlinedDataAggregatesSql(const Identifier &inlined_table_name, const string &select_list,
	                                           const DuckLakeInlinedColNames &col_names, bool row_visibility);
	//! The column stats of the data files committed before the snapshot's next file id
	static string ReadFileColumnStatsForTableSql(TableIndex table_id, bool include_exactness, bool file_events);
	//! Throws on a failed inlined data read, hinting at the migration for legacy named catalogs
	virtual void CheckInlinedDataReadError(QueryResult &result, const Identifier &inlined_table_name);
	shared_ptr<DuckLakeInlinedData> TransformInlinedData(QueryResult &result, const vector<LogicalType> &expected_types,
	                                                     const Identifier &inlined_table_name);

	//! Deletes the inlined rows and inlined file deletions the transaction flushed, not the versions it deleted
	static string
	GenerateDeleteFlushedInlinedData(const vector<FlushedInlinedTableInfo> &flushed_tables,
	                                 const map<TableIndex, FlushedInlinedFileDeletions> &flushed_file_deletions,
	                                 const identifier_set_t &deleted_payloads, const DuckLakeInlinedColNames &col_names,
	                                 bool row_visibility, bool on_branch);
	//! The schema version rows of the changed tables, born on the branch of the snapshot from 2.0 on
	static string InsertNewSchema(const DuckLakeSnapshot &snapshot, const set<TableIndex> &table_ids,
	                              bool write_branch_id);

	virtual vector<DuckLakeSnapshotInfo> GetAllSnapshots(const DuckLakeSnapshotFilter &filter = {});
	//! When a snapshot of the branch was committed, zero for one that does not exist
	timestamp_tz_t GetSnapshotTime(idx_t branch_id, idx_t snapshot_id);
	//! The snapshots in the column order of ducklake_snapshots, then next_file_id
	unique_ptr<QueryResult> ReadSnapshots(const string &filter);
	//! The chain predicate of the attached branch over the columns of the prefix, preceded by AND, empty before 2.0
	string BranchLineageFilter(const string &prefix = "") const;
	//! The same for the predicate of a given chain
	string BranchLineageFilter(const DuckLakeBranchChain &chain, const string &prefix = "") const;
	//! The filter of the schema version rows in the lineage, preceded by AND, empty before 2.0
	string SchemaVersionsLineageFilter(const string &prefix) const;
	//! The live snapshot tags, with the times of their snapshots if requested
	virtual vector<DuckLakeSnapshotTagInfo> GetSnapshotTags(bool with_snapshot_time = true);
	//! The live snapshot tag with the name, if any
	unique_ptr<DuckLakeSnapshotTagInfo> GetTaggedSnapshot(const string &name);
	//! The snapshot id of a VERSION value, a snapshot id or the name of a live snapshot tag or a branch
	idx_t ResolveSnapshotVersion(const Value &version, idx_t newest_snapshot_id);
	//! The snapshot a live snapshot tag of the name reads, unset when no live tag has the name
	optional_idx ResolveSnapshotTagName(const string &name);
	//! The snapshot a branch or the attach of the name reads, a live tag found when ask_tags_again is set answers first
	optional_idx ResolveBranchName(const string &name, idx_t newest_snapshot_id, bool ask_tags_again);
	//! Whether the name is that of the attach, case ignored, while the rows hold the row of the attached branch
	bool NamesAttachedBranch(const string &name, const vector<DuckLakeBranchInfo> &branches) const;
	//! Fails for the name of a branch that reads a snapshot outside the attached chain
	[[noreturn]] static void ThrowBranchNotAttached(const string &name);
	//! Fails for a name that neither a live snapshot tag nor a branch has
	[[noreturn]] void ThrowUnknownSnapshotName(const string &name);
	static string WriteSnapshotTagChanges(const case_insensitive_map_t<DuckLakeSnapshotTagInfo> &created,
	                                      const case_insensitive_map_t<DuckLakeSnapshotTagInfo> &dropped,
	                                      const DuckLakeBranchChain &chain);
	//! Ends the row of a committed tag at the snapshot of the commit
	static string EndSnapshotTagSql(const DuckLakeSnapshotTagInfo &tag, const DuckLakeBranchChain &chain);
	//! The branch id is a placeholder in a commit batch and a literal where no snapshot substitutes it
	static string DeleteSnapshotsSql(const vector<DuckLakeSnapshotInfo> &snapshots, bool branch_aware,
	                                 const string &branch_id = "{BRANCH_ID}");
	//! Deletes the snapshots once the caller checked the catalog version
	virtual void DeleteSnapshots(const vector<DuckLakeSnapshotInfo> &snapshots, bool keep_inlined_rows = false);
	//! Deletes the metadata that only the deleted snapshots referenced, once the caller checked the catalog version
	//! An open transaction tells by the deleted snapshots that it is gone, which shared table blocks rely on
	virtual void CleanupExpiredSnapshots(const vector<DuckLakeSnapshotInfo> &snapshots, bool keep_inlined_rows = false);
	//! Deletes the versions of inlined rows that no snapshot reads any more, and their ends
	void DeleteUnreachableInlinedRows();
	//! Deletes the inlined deletions of unlisted files in the tables an expiry took files from, on a branch its own
	void DeleteExpiredFileDeletions();
	//! Whether DeleteExpiredFileDeletions has tables to visit
	bool HasExpiredFileTables() const {
		return !expired_file_tables.empty();
	}
	//! Deletes the inlined deletions of unlisted files in the tables
	void DeleteUnlistedFileDeletions(const set<TableIndex> &table_ids);
	//! Deletes the ends of a kind whose version row is gone
	void DeleteOrphanRowEnds(const RowVisibilityKind &kind);
	//! The statement that deletes those ends, a branch drop runs it in its commit batch
	static string DeleteOrphanRowEndsSql(const RowVisibilityKind &kind);
	//! Deletes the ends of a branch on its inlined versions of the tables that none of their payloads holds any more
	void DeleteOrphanInlinedRowEnds(const set<idx_t> &table_ids, const map<idx_t, vector<Identifier>> &payloads,
	                                idx_t listed_snapshot, idx_t branch_id);
	virtual vector<DuckLakeTableSizeInfo> GetTableSizes(DuckLakeSnapshot snapshot);
	//! The tables with more than one live data file within the size bounds of the merge
	unordered_set<idx_t> GetTablesWithMergeCandidates(const DuckLakeMergeAdjacentOptions &options);
	//! The tables in scope with live delete files or inlined deletions
	unordered_set<idx_t> GetTablesWithRewriteCandidates(const vector<TableIndex> &table_ids);
	//! Returns the rows the option is expected to have after it is written
	virtual idx_t SetConfigOption(const DuckLakeConfigOption &option);
	virtual bool ResetConfigOption(const DuckLakeConfigOption &option);
	idx_t ConfigOptionRowCount(const DuckLakeConfigOption &option, optional_ptr<const string> value = nullptr);
	virtual void MigrateV01();
	virtual void MigrateV02(bool allow_failures = false);
	virtual void MigrateV03(bool allow_failures = false);
	virtual void MigrateV04();
	virtual void MigrateV10(bool from_dev1 = false);
	//! Completes the steps of 2.0 the catalog lacks
	virtual void MigrateV11(bool from_dev1 = false);
	//! A file table moved aside with the range columns it still holds
	struct V2_0RangeTable {
		string name;
		bool has_begin = false;
		bool has_end = false;
	};
	//! The file tables to move aside, the renamed ones to turn into events, and the event tables the catalog has
	struct V2_0FileRanges {
		vector<string> tables_to_rename;
		vector<V2_0RangeTable> tables_to_convert;
		bool has_file_visibility = false;
		bool has_delete_file_visibility = false;
	};
	V2_0FileRanges ProbeV2_0FileRanges();
	static string V2_0FileRenameSql(const V2_0FileRanges &ranges);
	//! Creates the event tables a catalog lacks and turns the ranges of the renamed tables into events
	static string V2_0FileEventsSql(const V2_0FileRanges &ranges);
	//! The branch 0 events of the ranges a file table holds inline
	static string VisibilityEventBackfillSql(const string &visibility_table, const string &file_table,
	                                         const string &file_id_column);
	static string GetSnapshotTagTableStatement();
	static string GetBranchTableStatement();
	//! The record of the snapshots that merges and rebases renumbered
	static string GetSnapshotRemapTableStatement(bool if_not_exists = false);
	//! Inserts the row of the main branch unless the table has it
	static string GetMainBranchRowStatement();
	//! The table whose one row holds the catalog id and file id counters
	static string GetIdCounterTableStatement();
	static string ReadIdCounterSql();
	//! A table that does not hold one row with both counters is corrupt
	static DuckLakeIdCounter ParseIdCounter(QueryResult &result);
	//! Fails with the text of an id counter table that does not hold one row
	[[noreturn]] static void ThrowCorruptIdCounter();
	//! The prefix of every conflict error, which the guards of the counters embed in the cast that fails
	static const char *TransactionConflictPrefix();
	//! The conflict text of a guarded counter where an error quotes it whole or holds it as a line, empty otherwise
	static string EmbeddedCounterConflict(const string &message);
	//! Fails unless the row holds the counters the commit read
	static string MoveIdCounterSql(const DuckLakeIdCounter &read, const DuckLakeIdCounter &ended);
	//! The table that holds the id of the next column of every table
	static string GetColumnIdCounterTableStatement();
	static string ReadColumnCountersSql(const vector<TableIndex> &table_ids);
	//! Several rows of a table or a row without a number are corrupt
	static map<TableIndex, idx_t> ParseColumnCounters(QueryResult &result);
	//! Fails unless the row of the table holds the number the commit read
	static string MoveColumnCounterSql(TableIndex table_id, const DuckLakeColumnCounterMove &move);
	static string MissingColumnCounterRowText(TableIndex table_id);
	static string BranchesQuery();
	static vector<DuckLakeBranchInfo> ReadBranches(QueryResult &result);
	//! Every branch of the catalog
	virtual vector<DuckLakeBranchInfo> LoadBranches();
	//! The statement that reads the steps of a side, oldest first
	static string BranchStepsQuery(const DuckLakeBranchSide &side);
	static vector<DuckLakeBranchStep> ReadBranchSteps(QueryResult &result);
	//! The statement that reads the version rows of the tables of a side, each with whether it lives at its ends
	static string TableVersionsQuery(const DuckLakeBranchSide &side);
	static vector<DuckLakeTableVersion> ReadTableVersions(QueryResult &result);
	vector<DuckLakeTableVersion> LoadTableVersions(const DuckLakeBranchSide &side);
	//! The path key of every schema by its id, read from the rows of SchemaPathsQuery
	static map<SchemaIndex, string> ReadSchemaKeys(QueryResult &result);
	map<SchemaIndex, string> LoadSchemaKeys();
	//! Counts the snapshot ids of the side that have no snapshot row
	static DuckLakeExpiredBranchSteps ExpiredBranchSteps(const DuckLakeBranchSide &side,
	                                                     const vector<DuckLakeBranchStep> &steps);
	unique_ptr<QueryResult> QueryBranchSteps(const DuckLakeBranchSide &side);
	//! The statement that reads the newest snapshot a branch holds itself, NULL when it holds none
	static string NewestOwnSnapshotQuery(idx_t branch_id);
	//! The statement that reads the newest snapshot row a branch holds itself, no row when it holds none
	static string NewestOwnSnapshotRowQuery(idx_t branch_id);
	//! A catalog table with the columns that hold the id of a branch
	struct BranchKeyedTable {
		string table;
		vector<string> branch_columns;
		//! The column that holds the snapshot of each branch column, none for a table a merge leaves to the drop
		vector<string> snapshot_columns;
	};
	//! The catalog tables with a branch column, the branch row last, a branch drop clears all but the snapshot changes
	static vector<BranchKeyedTable> BranchKeyedTables();
	//! The statements of the branches a commit deletes, retires and creates, but for the snapshot keys of the old rows
	static string WriteBranchChanges(const vector<DuckLakeBranchInfo> &created, idx_t first_branch_id,
	                                 const set<idx_t> &deleted, const set<idx_t> &retired,
	                                 const DuckLakeInlinedTables &inlined_tables,
	                                 const std::function<string(const string &)> &bounded_lock_wait_sql);
	//! The row a drop or a reset adds under the next snapshot key of its branch to the changes that stay
	static string WriteDroppedBranchKeys(const map<idx_t, idx_t> &dropped_keys);
	//! Deletes the rows of the files a branch drop listed and schedules the files under their resolved paths
	static string DropBranchFiles(const DuckLakeBranchFiles &files, const vector<DuckLakePath> &data_file_paths,
	                              const vector<DuckLakePath> &delete_file_paths);
	//! The statement that reads the newest snapshot a branch holds itself and the highest schema version it recorded
	static string BranchHeadQuery(const DuckLakeBranchChain &rows);
	//! The statements that tell whether an inlined data table holds a row of the segment, one per group of tables
	static vector<string> BranchInlinedRowsQueries(const vector<Identifier> &payloads,
	                                               const DuckLakeBranchSegment &rows);
	//! The statement that tells whether a table of a branch holds a row, and one that is no row of it above its fork
	static string MergedInlinedTableProbe(const Identifier &table_name, idx_t branch_id, idx_t fork);
	//! The statement that reads aggregates over the rows a branch holds in an inlined data table it registered
	static string MergedInlinedAggregatesQuery(const Identifier &table_name, const string &select_list,
	                                           idx_t branch_id);
	//! The inlined data table of main for the inlined rows a merge moves, a new one begins at first_snapshot
	Identifier MergedInlinedTarget(DuckLakeSnapshot &commit_snapshot, TableIndex table_id, idx_t first_snapshot,
	                               string &batch_query);
	//! Whether a registered inlined data table exists
	bool RegisteredInlinedTableExists(const Identifier &table_name);
	//! The statement that counts the data files of a table that main reads at its head
	static string LiveDataFileCountQuery(TableIndex table_id);
	//! A branch to merge with the rows its lineage holds above the branch it merges into, its head not read yet
	static DuckLakeBranchMerge NewBranchMerge(const vector<DuckLakeBranchInfo> &branches,
	                                          const DuckLakeBranchInfo &branch);
	//! Takes the head of a branch to merge from the row of BranchHeadQuery
	static void ReadBranchHead(DuckLakeBranchMerge &merge, QueryResult &result);
	//! A branch to merge with the newest snapshot it holds
	DuckLakeBranchMerge LoadBranchMerge(const vector<DuckLakeBranchInfo> &branches, const DuckLakeBranchInfo &branch);
	//! The statement that counts the files of kept commits a merge does not replay, by the next file id at each cap
	static string UnmergedKeptFilesQuery(const DuckLakeBranchChain &rows, const map<idx_t, idx_t> &next_file_ids);
	//! The statement that counts the inlined deletions of a chain on data files with a delete file of a later segment
	static string KeptDeletionsUnderDeleteFilesQuery(const Identifier &deletion_table, const DuckLakeBranchChain &rows);
	//! The statements that give the commits a reset kept under a merged branch the id of the branch
	static string FoldKeptCommitsSql(const DuckLakeBranchMerge &merge);
	//! The same for the inlined deletions of those commits
	static string FoldKeptInlinedDeletionsSql(const DuckLakeBranchMerge &merge,
	                                          const DuckLakeInlinedTables &inlined_tables);
	//! The statement that reads the changes rows of a branch above a snapshot and up to its head, oldest first
	static string BranchChangesQuery(const DuckLakeBranchChain &rows, idx_t after_snapshot, idx_t head);
	//! The snapshots in the rows of BranchChangesQuery, each with the snapshot it becomes when it moves by the offset
	static vector<DuckLakeMergedSnapshot> ReadMergedSnapshots(QueryResult &result, idx_t offset);
	//! The statement that reads the schema version and the next file id a snapshot recorded
	static string SnapshotRecordQuery(idx_t branch_id, idx_t snapshot_id);
	//! The statement that reads the next file id of each snapshot of a branch above a snapshot, oldest first
	static string SnapshotFileIdsQuery(idx_t branch_id, idx_t after_snapshot);
	//! The statement that reads the data files a branch added that hold the snapshot of each of their rows
	static string MergedDatedDataFilesQuery(const DuckLakeBranchChain &rows);
	static vector<DuckLakeMergedDataFile> ReadMergedDatedDataFiles(QueryResult &result);
	//! The statement that reads the variant columns of such files with shredded fields in the catalog
	static string MergedVariantColumnsQuery(const DuckLakeBranchChain &rows);
	//! The statement that reads the views, macros and defaults a branch wrote above a snapshot as texts
	static string MergedVersionTextsQuery(const DuckLakeBranchChain &rows, idx_t after_snapshot);
	//! The statements that let the rows of such files name the files a merge wrote for them
	static string ReplaceMergedDataFilesSql(const vector<DuckLakeMergedDataFile> &files,
	                                        const vector<DuckLakePath> &written_paths,
	                                        const vector<DuckLakePath> &scheduled_paths,
	                                        const vector<idx_t> &scheduled_ids, idx_t fork, idx_t offset);
	//! The statement that reads the version rows of tables or views a branch wrote, on the target above the fork
	static string MergedVersionRowsQuery(const string &table, const string &id_column, const DuckLakeBranchChain &rows,
	                                     idx_t target, idx_t fork);
	//! The statement that reads the tables in which the branch set a column that allowed NULL to NOT NULL
	static string MergedNotNullColumnsQuery(const DuckLakeBranchChain &rows);
	//! The columns of a table the target set NOT NULL since the fork, with their type, the first data file the branch
	//! added to the table and the first of these that counts a NULL or has no count
	static string TargetNotNullColumnsQuery(TableIndex table_id, const DuckLakeBranchChain &source,
	                                        const DuckLakeBranchChain &target, idx_t fork, idx_t head);
	//! The columns of a table the target gave another type since the fork, each with its older and its newer type
	static string TargetRetypedColumnsQuery(TableIndex table_id, const DuckLakeBranchChain &target, idx_t fork,
	                                        idx_t head);
	//! The statement that drops the bounds the files of the branch lose by a new type of the target
	static string ClearMergedBoundsSql(const DuckLakeBranchMerge &merge);
	//! The statement that reads the tables whose inlined rows the branch ended
	static string MergedInlinedRowEndsQuery(const DuckLakeBranchChain &rows);
	//! The statement that reads every schema with its name and the schema it lies in
	static string SchemaPathsQuery();
	//! The statement that reads the data files a branch deleted from or ended, with table, dates and delete file
	static string MergedFileChangesQuery(const DuckLakeBranchChain &rows, idx_t after_snapshot, idx_t next_file_id);
	//! The statement that reads the data files a branch ended above a snapshot, each with its table and no delete file
	static string EndedDataFilesQuery(const DuckLakeBranchChain &rows, idx_t after_snapshot);
	//! The data files of others a branch ended after a snapshot that hold a row born after it, with the end
	static string EndedLaterRowFilesQuery(const DuckLakeBranchChain &rows, idx_t after_snapshot);
	//! The statement that reads the data files with inlined deletions of a branch above a snapshot, newest first
	static string MergedInlinedFileChangesQuery(const Identifier &deletion_table, const DuckLakeBranchChain &rows,
	                                            idx_t after_snapshot);
	//! The statement that reads the delete files a branch added, each with the live one of the target on its data file
	static string MergedDeleteFilesQuery(const DuckLakeBranchChain &rows, idx_t target);
	static vector<DuckLakeMergedDeleteFile> ReadMergedDeleteFiles(QueryResult &result);
	//! The statement that reads the earliest inlined deletion of the target per data file up to the fork of a branch
	static string MergedInlinedDeletionsQuery(TableIndex table_id, const set<DataFileIndex> &data_files, idx_t target,
	                                          idx_t fork);
	//! The statements that let the delete files of a merged branch stand in for the delete files of the target
	static string ReplaceMergedDeleteFilesSql(const vector<DuckLakeMergedDeleteFile> &files, idx_t branch_id,
	                                          idx_t target, idx_t fork, const string &data_path,
	                                          const string &separator);
	//! The statement that gives the end event of a delete file of a branch to the file written in its place
	static string MoveDeleteFileEndSql(idx_t branch_id, DataFileIndex predecessor, DataFileIndex successor);
	//! The statement that reads the data file events of a branch
	static string MergedDataFilesQuery(const DuckLakeBranchChain &rows);
	//! The statement that reads the column stats of the given data files in the columns of the stats of a table
	static string FileColumnStatsQuery(const set<DataFileIndex> &file_ids, bool include_exactness);
	//! The statement that records the snapshots of a merged branch with the ids they had and the ids they get
	static string RecordMergedSnapshotsSql(const DuckLakeBranchMerge &merge);
	//! The statement that gives the snapshots of a merged branch to the branch that takes its rows
	static string MoveBranchSnapshotsSql(const DuckLakeBranchMerge &merge);
	//! The statements that give it the other rows of the merged branch, the changes rows as copies
	static string MoveBranchRowsSql(const DuckLakeBranchMerge &merge, const DuckLakeInlinedTables &inlined_tables);
	//! The statements that delete the file events of a branch for the tables a merge leaves out
	static string LeaveOutBranchTablesSql(idx_t branch_id, const set<TableIndex> &tables);
	//! The statements that give the inlined data tables of a rebased branch to the branch that takes its rows
	string MoveInlinedTablesSql(const DuckLakeBranchMerge &merge,
	                            const std::function<string(const string &)> &bounded_lock_wait_sql);
	//! Whether the catalog holds any branch besides main, false before 2.0
	bool HasBranches();
	//! The uuid of the first schema, empty once its row is gone
	string GetFirstSchemaUUID();
	//! The resolved chain of every branch other than main, checks the attach that read no head or lost its row
	vector<DuckLakeBranchChain> LoadBranchChains();
	//! The snapshots of a branch that the chains of the other branches continue from, the root caps for main
	set<idx_t> LoadBranchCaps(idx_t branch_id);
	//! The snapshots of a branch an expiry keeps, its head, the forks and the unexpired tag targets of other branches
	set<idx_t> GetBranchProtectedSnapshots(idx_t branch_id, timestamp_tz_t start_time, const set<idx_t> &pending_forks,
	                                       const set<pair<idx_t, idx_t>> &parent_forks);
	//! Keeps the files a branch references through its events or, with the root caps, inherits from main
	string FileVisibilityGuard(const string &visibility_table, const string &file_id_column, const string &alias = "f",
	                           bool include_inherited = true);
	//! Keeps the files a branch references through its events and, in a merge, through its deletions
	string CompactionBranchGuard(CompactionType type, TableIndex table_id);
	//! Whether the catalog already has every metadata table and column of v1.1
	bool HasV1_1Additions();
	//! Whether the catalog has the tables of 1.1 under their names in their shape, false once a migration to 2.0 began
	bool HasV1_1Layout();
	//! A snapshot table to rebuild, through a rebuild table and an old table so an interrupted rebuild resumes
	struct V2_0SnapshotTable {
		string name;
		bool has_table = false;
		bool has_branch_column = false;
		bool has_rebuild = false;
		bool has_old = false;
	};
	//! The snapshot additions of 2.0 a catalog is missing, probed so an interrupted migration resumes
	struct V2_0SnapshotAdditions {
		bool snapshot_tag_table = true;
		//! The expiry time of tags, which a 2.0-dev1 tag table can lack
		bool snapshot_tag_expiry = false;
		bool branch_table = true;
		vector<V2_0SnapshotTable> tables_to_rebuild;
		//! The size column of the files scheduled for deletion, which a 2.0-dev1 catalog of an older dev build lacks
		bool scheduled_deletion_file_size = true;
	};
	V2_0SnapshotAdditions ProbeV2_0SnapshotAdditions();
	//! The first batch of a rebuild, which takes the snapshot tables away by name and commits
	static string V2_0SnapshotRenameSql(const V2_0SnapshotAdditions &add);
	//! The other additions, the second batch of a rebuild copies from the renamed tables
	string V2_0SnapshotAdditionsSql(const V2_0SnapshotAdditions &add) const;
	//! The column mapping table against its rebuild with the key on mapping_id, probed so an interrupted one resumes
	struct V2_0ColumnMapping {
		bool has_table = false;
		bool has_rebuild = false;
		bool has_old = false;
	};
	V2_0ColumnMapping ProbeV2_0ColumnMapping();
	//! The first batch of the rebuild, which takes the column mapping table away by name and commits
	static string V2_0ColumnMappingRenameSql(const V2_0ColumnMapping &mapping);
	//! The second batch of the rebuild, which copies the renamed table into one keyed by mapping_id
	static string V2_0ColumnMappingRebuildSql(const V2_0ColumnMapping &mapping);
	//! Refuses the mappings the key cannot hold, a mapping_id that is NULL or appears more than once
	void VerifyV2_0ColumnMapping(const V2_0ColumnMapping &mapping);
	//! The shape of a catalog kind against the row companions, probed so an interrupted step resumes
	struct V2_0RowCompanion {
		string kind;
		//! Whether the row table exists, a catalog without it gets no statement for the kind
		bool present = false;
		bool has_branch_column = false;
		//! Whether the companion still stands under its pending name, the rename into place closes the kind
		bool has_pending = false;
		bool has_companion = false;
		bool has_end_column = false;
		//! Whether the end column is renamed away already, which fences the writers of the previous layout
		bool has_fenced_end_column = false;
		//! Whether the snapshot tag step creates the row table, empty and in its 2.0 shape, before this step runs
		bool created_by_migration = false;
		//! Whether the kind still lacks a part of the step
		bool Incomplete() const;
	};
	//! The row companions of the converted kinds
	struct V2_0RowCompanions {
		vector<V2_0RowCompanion> kinds;
		bool Incomplete() const;
	};
	V2_0RowCompanions ProbeV2_0RowCompanions();
	//! Refuses a kind whose end column and companion are both gone while its table holds rows
	void VerifyV2_0RowCompanions(const V2_0RowCompanions &rows);
	//! Whether a metadata table holds a row
	bool TableHasRows(const string &table);
	//! Renames the filled companion of a kind into place, the last statement of the step for the kind
	virtual string RowCompanionRenameSql(const string &kind) const;
	//! Adds the birth branch and the companion of every converted kind and turns its end column into end rows
	string V2_0RowCompanionsSql(const V2_0RowCompanions &rows) const;
	//! Deletes the rows a kind superseded within their birth, then folds its end column into the pending companion
	static string V2_0RowEndBackfillSql(const RowVisibilityKind &kind, const string &pending);
	//! Turns the end column of a kind into end rows of the companion
	static string V2_0EndRowsSql(const RowVisibilityKind &kind, const string &companion);
	//! Turns the end column of a kind into end rows of the companion and drops the column
	static string V2_0EndColumnSql(const RowVisibilityKind &kind, const string &companion);
	//! The shape of an inlined data table against the shared companion
	struct V2_0InlinedPayload {
		Identifier table;
		idx_t table_id = 0;
		bool present = false;
		bool has_branch_column = false;
		bool has_end_column = false;
		//! Whether a user column of the previous layout carries the name of the branch column
		bool has_user_branch_column = false;
		//! Whether the step removes the payload: the previous shape, or a registration without its table
		bool Incomplete() const;
	};
	struct V2_0InlinedDeletionTable {
		Identifier table;
		bool has_branch_column = false;
	};
	//! The shared companion of the inlined rows and the tables the step removes
	struct V2_0InlinedCompanion {
		vector<V2_0InlinedPayload> payloads;
		vector<V2_0InlinedDeletionTable> deletion_tables;
		bool has_companion = false;
		bool Incomplete() const;
	};
	V2_0InlinedCompanion ProbeV2_0InlinedCompanion();
	//! The step: the empty payloads and deletion tables of the previous shape go, the companion comes last
	string V2_0InlinedCompanionSql(const V2_0InlinedCompanion &inlined) const;
	//! The lineage columns of the schema versions, the tagged snapshots and the inlined data tables, probed to resume
	struct V2_0LineageColumns {
		bool has_schema_versions_branch = false;
		bool has_snapshot_tag_table = false;
		bool has_snapshot_tag_target_branch = false;
		bool has_inlined_tables_begin = false;
		bool has_inlined_tables_branch = false;
	};
	V2_0LineageColumns ProbeV2_0LineageColumns();
	//! Adds the lineage columns the catalog lacks and fills those of the existing rows
	static string V2_0LineageColumnsSql(const V2_0LineageColumns &lineage);
	//! Whether the catalog holds the id counter table under its name, the one probe of the step
	struct V2_0IdCounter {
		bool has_table = false;
	};
	V2_0IdCounter ProbeV2_0IdCounter();
	//! Builds the id counter table a catalog lacks from the head of main, an interrupted step starts over
	static string V2_0IdCounterSql(const V2_0IdCounter &id_counter);
	//! Whether the catalog holds the column id counter table under its name, the one probe of the step
	struct V2_0ColumnIdCounter {
		bool has_table = false;
	};
	V2_0ColumnIdCounter ProbeV2_0ColumnIdCounter();
	//! Builds the column id counter table a catalog lacks from the column ids it holds, an interrupted step starts over
	static string V2_0ColumnIdCounterSql(const V2_0ColumnIdCounter &column_id_counter);
	//! The record of the snapshots that merges and rebases renumbered, probed so an interrupted step resumes
	struct V2_0SnapshotRemap {
		bool has_table = false;
	};
	V2_0SnapshotRemap ProbeV2_0SnapshotRemap();
	//! Creates the record of the merged snapshots when the catalog lacks it
	static string V2_0SnapshotRemapSql(const V2_0SnapshotRemap &remap);
	//! The shape of the catalog against the steps of 2.0, one probe of the metadata schema
	struct V2_0Layout {
		V2_0SnapshotAdditions additions;
		V2_0ColumnMapping mapping;
		V2_0FileRanges ranges;
		V2_0RowCompanions rows;
		V2_0LineageColumns lineage;
		V2_0InlinedCompanion inlined;
		V2_0IdCounter id_counter;
		V2_0ColumnIdCounter column_id_counter;
		V2_0SnapshotRemap remap;
	};
	V2_0Layout ProbeV2_0Layout();
	//! Refuses the names and columns the inlined step cannot take and the inlined rows it does not convert
	void VerifyV2_0InlinedCompanion(const V2_0Layout &layout);
	//! The refusal of inlined rows: a flush reaches those of a live table, an expiry those of a dropped one
	string V2_0InlinedRowsMessage(const string &holder, idx_t table_id);
	//! Whether a deletion table holds a deletion of a data file the catalog still lists
	bool HasListedFileDeletions(const string &deletion_table);
	//! The renames that move the tables of the first batch back, while nothing else of the migration ran
	string V2_0RenameUndoSql(const V2_0Layout &layout);
	//! Verifies the steps that refuse rows, a refused catalog gets its first batch moved back and keeps its version
	void VerifyV2_0RefusingSteps(const V2_0Layout &layout, const string &from_version);
	//! The first step of 2.0 the catalog lacks, empty for a complete layout
	string MissingV2_0Step();
	bool HasMetadataColumn(const string &table, const string &column);
	//! The inlined deletion tables of the catalog that hold the snapshot of their rows, named by the probe
	vector<string> ProbedInlinedDeletionTables();
	//! Scans the metadata schema into the memo, once per probe pass
	void ProbeMetadataSchema();
	//! Reads the columns of every table of the metadata schema into the memo, false when the catalog lists none
	virtual bool ProbeMetadataColumns();
	//! Fills the memo from the table and column names a listing returns, false when the metadata table is not listed
	bool ProbeMetadataColumnsFromListing(string query);
	//! Drops the memo of a probe pass
	void ResetProbedColumns();
	//! Renames inlined metadata columns to the prefixed variants, skipping already renamed tables
	virtual void MigrateInlinedColumnNames(bool probe_renamed);
	//! Renames the given (old name, new name) columns of each inlined table
	virtual void RenameInlinedColumns(const map<Identifier, vector<pair<Identifier, Identifier>>> &renames);
	//! Renames by copying the tables, for a database that parses its whole schema for every renamed column
	void RenameInlinedColumnsByCopy(const map<Identifier, vector<pair<Identifier, Identifier>>> &renames);
	//! Adds the schema version rows of inlined tables that older versions registered without one
	void MigrateInlinedSchemaVersions();
	//! Restores the defaults that older versions dropped when they renamed a struct field
	void MigrateRenamedFieldDefaults();
	//! Clears the bounds that older versions may have stored in the type of a file or of an earlier column type
	void MigrateRetypedBounds();
	//! Rewrites inlined tables whose columns were created with the storage types of an older DuckLake version
	virtual void MigrateInlinedDataTypes() {
	}
	virtual void ExecuteMigration(string migrate_query, bool allow_failures, const string &from_version,
	                              const string &to_version);

	string LoadPath(string path);
	string StorePath(string path);
	string GetPathSeparator(const string &path);

protected:
	enum class FileListType : uint8_t { SCAN, EXTENDED };
	enum class StatsCastType : uint8_t { ORDERING, MIN, MAX };

	//! The query for the newest snapshot a chain reads
	virtual string GetLatestSnapshotQuery(const DuckLakeBranchChain &chain) const;
	//! The query as one statement of the metadata server, which reads one state at any isolation level
	virtual string ServerSideQuery(const DuckLakeSnapshot &snapshot, string query) const {
		return query;
	}
	//! The kinds of rows that the catalog holds for any table at any snapshot
	DuckLakeTableRowKinds GetTableRowKinds(DuckLakeSnapshot snapshot);
	//! The branch conjunct of a lookup on the snapshots of main, preceded by AND, empty before 2.0
	string MainSnapshotFilter() const;
	//! The same for the snapshots of the attached branch
	string AttachedSnapshotFilter() const;
	//! The same for the snapshots that the attached branch sees, also those of its parents
	string AttachedChainFilter() const;
	//! The conjunct that keeps the files that began on the attached branch, empty on main
	string OwnSegmentFilter(const string &begin_segment) const;
	//! The WHERE conditions of a snapshot filter, the latest snapshot is the head of the attached branch from 2.0 on
	string SnapshotFilterSql(const DuckLakeSnapshotFilter &filter) const;
	//! The snapshots of the range in the chain that recorded a rewrite of the table and still exist
	virtual string GetRewriteSnapshotsQuery(TableIndex table_id, idx_t first_snapshot, idx_t last_snapshot,
	                                        const DuckLakeBranchChain &chain) const;
	//! Excludes the files a rewrite ended while the rewrite snapshot exists, the change feed reads its changes
	string RewrittenFilesFilter();

	virtual string GenerateFileColumnStatsCTEBody(const CTERequirement &req, TableIndex table_id,
	                                              const string &metadata_table_prefix, const string &file_ids);
	//! The statistic a file order sorts on, cast to the column type, empty for a type without comparable statistics
	string OrderTermExpression(const DuckLakeFileListOrder &order);
	//! Whether a file order of the listing renders as an ORDER BY on the statistics
	bool OrdersByStats(const vector<DuckLakeFileListOrder> &file_order);
	//! The snapshot placeholders of the query are replaced later, unless an override does it
	virtual string GenerateFileListQuery(DuckLakeTableEntry &table, DuckLakeSnapshot snapshot,
	                                     const FilterPushdownInfo *filter_info,
	                                     const vector<DuckLakeFileListOrder> &file_order,
	                                     vector<idx_t> &runtime_filter_stats_columns,
	                                     FileListType file_list_type = FileListType::SCAN,
	                                     const string &metadata_table_prefix = "{METADATA_CATALOG}");

	//! Wrap field selections with list aggregation of struct objects (DBMS-specific)
	//! For DuckDB: LIST({'key1': val1, 'key2': val2, ...})
	//! For Postgres: jsonb_agg(jsonb_build_object('key1', val1, 'key2', val2, ...))
	static string ListAggregation(const vector<pair<string, string>> &fields, const string &order = string());
	//! Parse tag list from ListAggregation value
	static vector<DuckLakeTag> LoadTags(const Value &tag_map);
	static vector<DuckLakeViewColumnTag> LoadViewColumnTags(const Value &list);
	//! Parse inlined data tables list from ListAggregation value
	static vector<DuckLakeInlinedTableInfo> LoadInlinedDataTables(const Value &list);
	//! Parse macro implementations list from ListAggregation value
	static vector<DuckLakeMacroImplementation> LoadMacroImplementations(const Value &list);

public:
	//! Get path relative to catalog path
	DuckLakePath GetRelativePath(const string &path);
	//! Get path relative to table path
	DuckLakePath GetRelativePath(TableIndex table_id, const string &path, const vector<DuckLakeTableInfo> &new_tables);

	static string StorePath(string path, const string &separator);
	static string LoadPath(string path, const string &separator);
	static string FromRelativePath(const DuckLakePath &path, const string &base_path, const string &separator);
	static DuckLakePath GetRelativePath(const string &path, const string &data_path, const string &separator);
	static string GetPathForSchema(SchemaIndex schema_id, const vector<DuckLakeSchemaInfo> &new_schemas_result,
	                               const std::function<unique_ptr<QueryResult>(string)> &query_executor,
	                               const string &base_data_path, const string &separator);
	//! Adds the paths of the tables to `paths`: from the new tables, then `known_path`, then one metadata query
	static void GetPathsForTables(const set<TableIndex> &table_ids, const vector<DuckLakeTableInfo> &new_tables,
	                              const std::function<string(TableIndex)> &known_path,
	                              const std::function<unique_ptr<QueryResult>(string)> &query_executor,
	                              const string &base_data_path, const string &separator,
	                              unordered_map<idx_t, string> &paths);

protected:
	vector<DuckLakeColumnMappingInfo> GetColumnMappingsWhere(const string &filter);
	string GetInlinedTableQuery(const DuckLakeTableInfo &table, const Identifier &table_name);
	bool CanInlineColumn(const Identifier &name, const LogicalType &type);
	string GetInliningObstacle(const Identifier &name, const LogicalType &type);
	string GetColumnType(const DuckLakeColumnInfo &col);
	string GetColumnDefinitions(const vector<DuckLakeColumnInfo> &columns);
	string GetKnownFilesForCleanupQuery(CleanupType type, const string &older_than) const;
	//! The canonical path of a file, resolving each directory only once when given a cache of directories
	//! An exact name keeps its case, its backslashes and its query string
	string CanonicalFilePath(const string &path, optional_ptr<unordered_map<string, string>> directories = nullptr,
	                         bool exact_name = false);
	//! The canonical paths of the files the metadata or an open transaction refers to
	unordered_set<string> GetKnownFiles(CleanupType type, const string &older_than,
	                                    optional_ptr<unordered_map<string, string>> directories = nullptr);
	//! Rewrites the absolute paths below the stored data path whose files are now below the attached one
	void UpdateMovedFilePaths(bool as_spelled = false);

	//! Optimized data file writing using DuckDB Appender API (DuckDB and SQLite metadata managers)
	void WriteNewDataFilesWithAppender(DuckLakeSnapshot &commit_snapshot, const vector<DuckLakeFileInfo> &new_files,
	                                   const vector<DuckLakeTableInfo> &new_tables);
	DuckLakePath GetRelativePath(const string &path, const string &data_path);
	string FromRelativePath(const DuckLakePath &path, const string &base_path);
	string FromRelativePath(const DuckLakePath &path);
	string FromRelativePath(TableIndex table_id, const DuckLakePath &path);
	string GetPath(TableIndex table_id, const vector<DuckLakeTableInfo> &new_tables);
	//! Loads the paths of tables that are not loaded with the current snapshot with a single query
	void LoadTablePaths(const vector<TableIndex> &table_ids);
	FileSystem &GetFileSystem();

private:
	DuckLakeFileData ReadFile(DuckLakeTableEntry &table, const QueryResultRow &row, idx_t &col_idx, bool is_encrypted);
	DuckLakeFileData ReadDataFile(DuckLakeTableEntry &table, const QueryResultRow &row, idx_t &col_idx,
	                              bool is_encrypted);
	DuckLakeFileData ReadDeleteFile(DuckLakeTableEntry &table, const QueryResultRow &row, idx_t &col_idx,
	                                bool is_encrypted);

	bool IsEncrypted() const;
	//! The row table of a kind from its columns, with the end of a 1.x row or the birth branch of a 2.0 row
	string RowTableStatement(const string &kind, string columns) const;
	class CatalogReader;
	vector<DuckLakeGlobalStatsInfo> ReadGlobalTableStats(DuckLakeSnapshot snapshot, string stats_query);
	vector<DuckLakeGlobalStatsInfo> ReadBlockTableStats(DuckLakeSnapshot snapshot, const string &table_condition);

protected:
	string GetFileSelectList(const string &prefix);
	string GetFileCountsSelectList(const string &prefix, const string &row_count_column);
	void ReadFileCounts(const QueryResultRow &row, idx_t &col_idx, DuckLakeFileData &data);
	string GetDataFileSelectList(const string &prefix);
	string GetDeleteFileSelectList(const string &prefix);
	//! Build an additional WHERE fragment that prunes files by bucket() partition value.
	//! Returns "" when no foldable equality / IN-list predicate exists on a bucket-partitioned column.
	//! The fragment uses only string equality against ducklake_file_partition_value, so it works against
	//! any metadata backend (DuckDB / Postgres / SQLite). Bucket hashes are pre-computed in C++.
	string BuildBucketPartitionPruningClause(
	    DuckLakeTableEntry &table, const FilterPushdownInfo &filter_info,
	    const string &partition_value_table = "{METADATA_CATALOG}.ducklake_file_partition_value");
	//! Find the files of the filters on identity partition columns through ducklake_file_partition_value
	PartitionFiles FindPartitionFiles(DuckLakeTableEntry &table, DuckLakeSnapshot snapshot,
	                                  const FilterPushdownInfo &filter_info, const string &metadata_table_prefix);
	//! The ids of files as a list
	static string FileIdList(const set<idx_t> &file_ids);
	//! Select the files that match every key, false to list the files without the partition values
	virtual bool SelectPartitionFiles(TableIndex table_id, idx_t partition_id, const vector<PartitionKeyFilter> &keys,
	                                  DuckLakeSnapshot snapshot, const string &metadata_table_prefix,
	                                  PartitionFiles &files);
	//! Emit the condition for a single-column filter, registering the stats its CTE must project
	string GenerateColumnFilterCondition(const ColumnFilterInfo &column_filter, FilterSQLResult &result,
	                                     bool &complete);
	//! Emit the condition for a filter tree, combining the per-column conditions of its leaves.
	//! A node under a parent of the same conjunction type is spliced in without parens of its own.
	string GenerateFilterTreeCondition(const DuckLakeFilterNode &node, FilterSQLResult &result,
	                                   bool splice_into_parent = false);
	virtual FilterSQLResult ConvertFilterPushdownToSQL(const FilterPushdownInfo &filter_info);
	//! The lookups of long lists only read the files of the query live_files, which is empty without lookups
	string GenerateCTESectionFromRequirements(const map<idx_t, CTERequirement> &requirements, TableIndex table_id,
	                                          const string &metadata_table_prefix,
	                                          const PartitionFiles &partition_files, const string &live_files);
	//! Whether the stats CTEs of the file list query are materialized, for a database that plans the query itself
	virtual bool MaterializeStatsCTEs() const;
	//! Join each column's stats CTE once. Leading newline per join, empty when there are none.
	static string GenerateStatsJoinList(const map<idx_t, CTERequirement> &requirements);
	virtual bool ValueIsFinite(const Value &val);
	//! Unknown bounds must keep the file
	static string BoundOrInfinity(const string &bound, const string &type_name, StatsCastType cast_type);
	virtual string CastStatsToTarget(const string &stats, const LogicalType &type,
	                                 StatsCastType cast_type = StatsCastType::ORDERING);

private:
	virtual string GenerateFilterFromExpression(const Expression &expr, const LogicalType *type,
	                                            CTERequirement &requirement, const string &stats_alias, bool &complete);
	virtual string CastValueToTarget(const Value &val, const LogicalType &type);
	virtual string GenerateConstantFilter(ExpressionType comparison_type, const Value &constant,
	                                      const LogicalType &type, unordered_set<string> &referenced_stats,
	                                      const string &stats_alias);
	virtual string GenerateConstantFilterDouble(ExpressionType comparison_type, const Value &constant,
	                                            const LogicalType &type, unordered_set<string> &referenced_stats,
	                                            const string &stats_alias);
	string GenerateListFilter(const vector<Value> &values, CTERequirement &requirement, const string &stats_alias);
	//! A condition that holds when a value lies within the bounds of a file, which it does when the largest value up to
	//! the maximum reaches the minimum. In DuckDB SQL the stats CTE finds this value for every list added to the
	//! lookups. Empty when the list cannot be looked up, its values are then compared one by one.
	virtual string ListLookupCondition(const vector<Value> &values, StatsListLookups &lookups,
	                                   const string &stats_alias);
	virtual string GenerateFilterPushdown(const ExpressionFilter &filter, CTERequirement &requirement,
	                                      const string &stats_alias, bool &complete);

public:
	//! Read inlined file deletions for regular table scans (no snapshot info per row)
	//! The delete files of data files of a table at a snapshot, by the id of the data file
	map<idx_t, DuckLakeOverwrittenDeleteFile> GetDeleteFiles(DuckLakeTableEntry &table, DuckLakeSnapshot snapshot,
	                                                         const set<idx_t> &data_file_ids);
	//! Sets the partitioning and the partition values of the files of a table at a snapshot
	void ReadFilePartitions(TableIndex table_id, DuckLakeSnapshot snapshot, vector<DuckLakeFileListEntry> &files);
	//! The inlined file deletions of a table by data file, on request their snapshots by other branches and by its own
	map<idx_t, set<idx_t>>
	ReadInlinedFileDeletions(TableIndex table_id, DuckLakeSnapshot snapshot, bool include_local_changes = true,
	                         optional_ptr<map<idx_t, unordered_map<idx_t, idx_t>>> inherited_deletions = nullptr,
	                         optional_ptr<map<idx_t, unordered_map<idx_t, idx_t>>> own_deletions = nullptr);
	//! Clear inlined table caches (needed after rollback so retry re-creates the tables)
	void ClearInlinedTableCaches();

private:
	static unordered_map<string /* name */, create_t> metadata_managers;
	static mutex metadata_managers_lock;

	unordered_set<idx_t> GetFileIdsWithInlinedDeletions(TableIndex table_id, DuckLakeSnapshot snapshot);
	unique_ptr<QueryResult> ReadInlinedDataChanges(DuckLakeSnapshot start_snapshot, DuckLakeSnapshot end_snapshot,
	                                               const Identifier &inlined_table_name,
	                                               const vector<string> &columns_to_read,
	                                               const Identifier &snapshot_column);

	unordered_map<idx_t, Identifier> insert_inlined_table_name_cache;
	//! The scans of one statement look up their inlined deletion tables in parallel
	mutex delete_inlined_table_cache_lock;
	unordered_set<idx_t> delete_inlined_table_cache;
	//! The inlined deletion tables listed for the running commit attempt
	unique_ptr<unordered_set<string>> committed_inlined_deletion_tables;
	//! The tables whose data files an expiry of this transaction removed from the catalog
	set<TableIndex> expired_file_tables;

protected:
	DuckLakeTransaction &transaction;
	mutex paths_lock;
	map<TableIndex, string> table_paths;
	bool pending_cache_clear = false;
	//! The columns of the metadata tables probed in the current pass, a missing table has none
	unordered_map<string, vector<Identifier>> probed_columns;
	//! Whether the pass scanned the metadata schema, a scan that listed no tables leaves the probes in the memo
	bool probed_metadata_schema = false;
	//! Whether the pass read the columns of every metadata table at once
	bool probed_all_columns = false;
	//! Whether the migration rebuilds the snapshot table, so no other transaction commits beside it
	bool rebuilds_snapshots = false;
	bool read_file_counts = false;
	//! The rewrite snapshots of a (table, snapshot range), valid for the transaction as they are committed
	map<pair<idx_t, pair<idx_t, idx_t>>, set<idx_t>> rewrite_snapshots_memo;
	//! Guards the memo, held across a lookup
	mutex rewrite_snapshots_memo_lock;
};

} // namespace duckdb
