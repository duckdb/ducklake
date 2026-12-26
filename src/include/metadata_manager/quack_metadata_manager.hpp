//===----------------------------------------------------------------------===//
//                         DuckDB
//
// metadata_manager/quack_metadata_manager.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "storage/ducklake_metadata_manager.hpp"

namespace duckdb {

class QuackMetadataManager : public DuckLakeMetadataManager {
public:
	explicit QuackMetadataManager(DuckLakeTransaction &transaction);

	static unique_ptr<DuckLakeMetadataManager> Create(DuckLakeTransaction &transaction) {
		return make_uniq<QuackMetadataManager>(transaction);
	}

	bool SupportsAppender() const override {
		return false;
	}
	bool DroppedTablesStayReadable() const override {
		return false;
	}
	bool CommitsEachStatement() const override {
		return true;
	}
	void ProbeServerCapabilities() override;
	bool ProbeMetadataColumns() override;
	bool CanSkipSnapshotFetch(const TransactionChangeInformation &changes) const override;
	void FlushChangesServerSide(ClientContext &context, DuckLakeTransaction &transaction,
	                            DuckLakeSnapshot transaction_snapshot,
	                            const TransactionChangeInformation &transaction_changes,
	                            const DuckLakeRetryConfig &retry_config) override;
	using DuckLakeMetadataManager::Query;
	unique_ptr<QueryResult> Execute(DuckLakeSnapshot snapshot, string &query) override;
	unique_ptr<QueryResult> Execute(string &query) override;
	unique_ptr<QueryResult> ExecuteInTransaction(string &query) override;
	unique_ptr<QueryResult> Query(string &query) override;
	unique_ptr<QueryResult> AttachMetadata(const string &attach_query) override;
	void ClearCache() override;

	bool MetadataExists() override;
	bool ListsInlinedDeletionTables() const override {
		return true;
	}
	unordered_set<string> ListInlinedDeletionTables() override;
	void BeginMigration() override;
	void CommitMigration() override;
	void RollbackMigration() override;
	void ExecuteMigration(string migrate_query, bool allow_failures, const string &from_version,
	                      const string &to_version) override;
	bool HasV1_1Additions() override;

protected:
	string MetadataExistsQuery() const override;
	string CastStatsToTarget(const string &stats, const LogicalType &type, StatsCastType cast_type) override;
	string SnapshotTimeSql() const override {
		// the server's clock, the commit batch runs in a new server transaction
		return "NOW()";
	}

private:
	//! Whether a migration collects the statements of a batch
	bool migration_transaction = false;
	//! The statements of the batch, which one request sends in a server transaction
	string migration_batch;
	//! The error text of the step the batch belongs to
	string migration_error;
};

} // namespace duckdb
