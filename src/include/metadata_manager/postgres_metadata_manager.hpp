//===----------------------------------------------------------------------===//
//                         DuckDB
//
// metadata_manager/postgres_metadata_manager.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "storage/ducklake_metadata_manager.hpp"

namespace duckdb {

class PostgresMetadataManager : public DuckLakeMetadataManager {
public:
	explicit PostgresMetadataManager(DuckLakeTransaction &transaction);

	static unique_ptr<DuckLakeMetadataManager> Create(DuckLakeTransaction &transaction) {
		return make_uniq<PostgresMetadataManager>(transaction);
	}

	bool TypeIsNativelySupported(const LogicalType &type) override;
	bool CanInlineValues(DataChunk &chunk) override;
	bool SupportsAppender() const override {
		return false;
	}
	bool DroppedTablesStayReadable() const override {
		return false;
	}
	bool ShowsConcurrentCommits() const override;
	bool InsertsInlinedRowsAfterBatch(idx_t row_count) const override;
	idx_t MaxIdentifierLength() const override {
		return 63;
	}
	idx_t MaxColumnCount() const override {
		return 1600;
	}
	vector<string> SystemColumnNames() const override {
		return {"tableoid", "xmin", "cmin", "xmax", "cmax", "ctid"};
	}

	string GetColumnTypeInternal(const LogicalType &type) override;
	string GetSnapshotAndStatsAndChangesQuery(DuckLakeSnapshot snapshot, bool include_exactness) const override;
	bool ListsInlinedDeletionTables() const override {
		return true;
	}
	unordered_set<string> ListMetadataTables(const string &prefix) override;
	void MigrateInlinedDataTypes() override;
	bool IsRetryableCommitError(const string &message) const override;
	string CommitErrorHint(const string &message) const override;
	unique_ptr<QueryResult> LockSnapshots(bool short_wait) override;
	bool IsLockTimeout(const ErrorData &error) const override;
	DuckLakeCommitOutcome ReadCommitOutcome(const DuckLakeSnapshot &commit_snapshot,
	                                        const vector<string> &created_files) override;
	bool ProbeMetadataColumns() override;
	string ConfigOptionLockSql() const override;
	string BoundedLockWaitSql(const string &statements) const override;
	string RowCompanionRenameSql(const string &kind) const override;

	using DuckLakeMetadataManager::Query;
	unique_ptr<QueryResult> Query(string &query) override;
	unique_ptr<QueryResult> Execute(DuckLakeSnapshot snapshot, string &query) override;
	unique_ptr<QueryResult> ExecuteWithoutWaiting(DuckLakeSnapshot snapshot, string &query) override;
	unique_ptr<QueryResult> ExecuteDropInTransaction(string &query) override;
	unique_ptr<QueryResult> TryQueryAtHead(string query) override;
	unique_ptr<QueryResult> AttachMetadata(const string &attach_query) override;

	void ClearCache() override;
	//! postgres_scanner looks up a table it has not cached
	bool NewTablesRequireCacheClear() const override {
		return false;
	}

protected:
	string GetLatestSnapshotQuery(const DuckLakeBranchChain &chain) const override;
	string SnapshotTimeSql() const override {
		// the server's clock, as NOW() is the start of the metadata transaction
		return "clock_timestamp()";
	}
	string GenerateFileListQuery(DuckLakeTableEntry &table, DuckLakeSnapshot snapshot,
	                             const FilterPushdownInfo *filter_info, const vector<DuckLakeFileListOrder> &file_order,
	                             vector<idx_t> &runtime_filter_stats_columns, FileListType file_list_type,
	                             const string &metadata_table_prefix) override;
	bool SelectPartitionFiles(TableIndex table_id, idx_t partition_id, const vector<PartitionKeyFilter> &keys,
	                          DuckLakeSnapshot snapshot, const string &metadata_table_prefix,
	                          PartitionFiles &files) override;
	bool MaterializeStatsCTEs(DuckLakeSnapshot snapshot, idx_t cte_count) const override;
	string LimitFileList(const string &query, idx_t max_rows) const override;
	string StoredInlinedRowCountQuery(const vector<DuckLakeInlinedTableInfo> &inlined_tables) const override;
	string CastValueToTarget(const Value &value, const LogicalType &type) override;
	string CastStatsToTarget(const string &stats, const LogicalType &type, StatsCastType cast_type) override;
	string ListLookupCondition(const vector<Value> &values, StatsListLookups &lookups,
	                           const string &stats_alias) override;

private:
	//! The raw error of the last query of Execute, empty where it succeeded
	string executed_error;
};

} // namespace duckdb
