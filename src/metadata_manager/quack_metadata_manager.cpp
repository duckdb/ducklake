#include "metadata_manager/quack_metadata_manager.hpp"
#include "common/ducklake_row_helpers.hpp"
#include "common/ducklake_util.hpp"
#include "duckdb/catalog/catalog.hpp"
#include "duckdb/main/connection.hpp"
#include "duckdb/main/settings.hpp"
#include "storage/ducklake_catalog.hpp"
#include "storage/ducklake_staged_commit.hpp"
#include "storage/ducklake_stats.hpp"
#include "storage/ducklake_transaction.hpp"
#include "storage/ducklake_transaction_changes.hpp"
#include "storage/ducklake_transaction_state.hpp"

namespace duckdb {

QuackMetadataManager::QuackMetadataManager(DuckLakeTransaction &transaction) : DuckLakeMetadataManager(transaction) {
}

unique_ptr<QueryResult> QuackMetadataManager::Query(string &query) {
	auto &ducklake_catalog = transaction.GetCatalog();
	lock_guard<std::recursive_mutex> guard(ducklake_catalog.GetMetadataQueryLock());
	auto schema_identifier = SQLQuotedIdentifier::ToString(ducklake_catalog.MetadataSchemaName());
	SubstituteCatalogPlaceholders(query, schema_identifier);

	auto metadata_catalog_name_literal =
	    SQLString::ToString(ducklake_catalog.MetadataDatabaseName().GetIdentifierName());
	auto wrapper = StringUtil::Format("CALL system.main.quack_query_by_name(%s, %s)", metadata_catalog_name_literal,
	                                  SQLString(query));
	auto result = transaction.ExecuteRaw(std::move(wrapper));
	if (result->HasError()) {
		// cleanup
		string reset = "ROLLBACK; BEGIN TRANSACTION;";
		transaction.ExecuteRaw(reset);
	}
	return result;
}

unique_ptr<QueryResult> QuackMetadataManager::AttachMetadata(const string &attach_query) {
	auto query = attach_query;
	SubstituteCatalogPlaceholders(query);
	Connection fresh_conn(transaction.GetCatalog().GetDatabase());
	// the attach error becomes part of the error of the DuckLake attach, which a global SET errors_as_json would nest
	Settings::Set<ErrorsAsJSONSetting>(*fresh_conn.context, SetScope::SESSION, Value::BOOLEAN(false));
	auto result = fresh_conn.Query(query);

	for (idx_t attempt = 0; attempt < 5 && result->HasError(); attempt++) {
		auto raw_message = result->GetErrorObject().RawMessage();
		const bool retryable = StringUtil::Contains(raw_message, "Invalid connection id") ||
		                       StringUtil::Contains(raw_message, "Couldn't connect to server") ||
		                       StringUtil::Contains(raw_message, "Failed to send message");
		if (!retryable) {
			break;
		}
		result = fresh_conn.Query(query);
	}
	return std::move(result);
}

unique_ptr<QueryResult> QuackMetadataManager::Execute(DuckLakeSnapshot snapshot, string &query) {
	// the server commits each statement on its own, so the statements run in a server transaction
	SubstituteTransactionPlaceholders(snapshot, query);
	return ExecuteInTransaction(query);
}

unique_ptr<QueryResult> QuackMetadataManager::Execute(string &query) {
	return migration_transaction ? ExecuteInTransaction(query) : Query(query);
}

void QuackMetadataManager::BeginMigration() {
	migration_batch.clear();
	migration_transaction = true;
}

void QuackMetadataManager::CommitMigration() {
	if (!migration_transaction) {
		return; // LCOV_EXCL_LINE: every caller runs inside a migration batch
	}
	migration_transaction = false;
	if (migration_batch.empty()) {
		return;
	}
	// the batch goes as one request between BEGIN TRANSACTION and COMMIT
	auto result = ExecuteInTransaction(migration_batch);
	result->ThrowIfError(migration_error);
}

void QuackMetadataManager::ExecuteMigration(string migrate_query, bool allow_failures, const string &from_version,
                                            const string &to_version) {
	migration_error = "Failed to migrate DuckLake from v" + from_version + " to v" + to_version + ":";
	DuckLakeMetadataManager::ExecuteMigration(std::move(migrate_query), allow_failures, from_version, to_version);
}

void QuackMetadataManager::RollbackMigration() {
	// the server has nothing of a batch that was not sent
	migration_transaction = false;
}

bool QuackMetadataManager::HasV1_1Additions() {
	// the additions are looked up in the column listing of the schema
	ResetProbedColumns();
	for (auto &added : V1_1AddedColumns()) {
		if (!HasMetadataColumn(added.table, added.column)) {
			return false;
		}
	}
	return HasMetadataColumn("ducklake_view_column_tag", "view_id");
}

unique_ptr<QueryResult> QuackMetadataManager::ExecuteInTransaction(string &query) {
	// hold the lock through the rollback
	lock_guard<std::recursive_mutex> guard(transaction.GetCatalog().GetMetadataQueryLock());
	if (migration_transaction) {
		// the statements go to the server with the request of their batch
		migration_batch += query + "\n";
		return make_uniq<QueryResult>(StatementType::INVALID_STATEMENT, StatementProperties(), vector<Identifier>(),
		                              make_uniq<ColumnDataCollection>(Allocator::DefaultAllocator()),
		                              transaction.GetConnection().context->GetClientProperties());
	}
	return DuckLakeMetadataManager::ExecuteInTransaction(query);
}

string QuackMetadataManager::MetadataExistsQuery() const {
	return "SELECT COUNT(*) FROM information_schema.tables "
	       "WHERE table_name = 'ducklake_metadata' AND table_schema = {METADATA_SCHEMA_NAME_LITERAL}";
}

string QuackMetadataManager::CastStatsToTarget(const string &stats, const LogicalType &type, StatsCastType cast_type) {
	if (RequiresValueComparison(type)) {
		return DuckLakeMetadataManager::CastStatsToTarget(stats, type, cast_type);
	}
	// the server compares text under its own default collation, the bounds are in byte order
	return DuckLakeUtil::WithBinaryCollation(stats);
}

unordered_set<string> QuackMetadataManager::ListInlinedDeletionTables() {
	// duckdb_tables() builds a row for every table on the server
	string query = "SELECT table_name FROM duckdb_tables() WHERE database_name = current_database() "
	               "AND schema_name = {METADATA_SCHEMA_NAME_LITERAL} AND starts_with(table_name, "
	               "'ducklake_inlined_delete_')";
	return ReadTableNames(*Query(query));
}

void QuackMetadataManager::ClearCache() {
	lock_guard<std::recursive_mutex> guard(transaction.GetCatalog().GetMetadataQueryLock());
	string clear = "CALL quack_clear_cache();";
	transaction.ExecuteRaw(clear);
}

bool QuackMetadataManager::ProbeMetadataColumns() {
	// duckdb_columns() lists every column of the server's metadata schema, so one statement serves every probe
	return ProbeMetadataColumnsFromListing(
	    "SELECT table_name, column_name FROM duckdb_columns() WHERE database_name = current_database() "
	    "AND schema_name = {METADATA_SCHEMA_NAME_LITERAL} ORDER BY table_name, column_index");
}

void QuackMetadataManager::ProbeServerCapabilities() {
	// Check whether the quack server has the ducklake_commit function loaded (i.e. the ducklake
	// extension is available server-side).
	string probe = "SELECT 1 FROM duckdb_functions() WHERE function_name = 'ducklake_commit' LIMIT 1";
	auto result = Query(probe);
	if (!result || result->HasError()) {
		// LCOV_EXCL_START
		return;
		// LCOV_EXCL_STOP
	}
	if (result->RowCount() > 0) {
		transaction.GetCatalog().SetRetrialsServerSide(true);
	}
}

//! Whether the commit has to take the client-side path
static bool RequiresClientSideCommit(DuckLakeTransaction &transaction) {
	// the server-side commit cannot create inlined-data tables, delete flushed inlined data, rewrite delete files,
	// expire snapshots or read the snapshots of a cherry pick, and it commits on main
	return transaction.GetRequiresNewInlinedTable() || !transaction.GetFlushedInlinedTables().empty() ||
	       !transaction.GetFlushedInlinedFileDeletions().empty() ||
	       transaction.GetLocalChanges().HasDatedNewDeletes() || transaction.ExpiresSnapshotsOnCommit() ||
	       transaction.HasPickedCommits() || transaction.GetCatalog().OnBranch();
}

//! Whether the commit writes inlined file deletions, which create the deletion table of a table on first use
static bool HasNewInlinedFileDeletes(DuckLakeTransaction &transaction) {
	for (auto &entry : transaction.GetLocalChanges().Changes()) {
		if (entry.second.new_inlined_file_deletes) {
			return true;
		}
	}
	return false;
}

bool QuackMetadataManager::CanSkipSnapshotFetch(const TransactionChangeInformation &changes) const {
	if (RequiresClientSideCommit(transaction)) {
		return false;
	}
	return ExecuteRetrialsServerSide() && changes.IsDataOnly();
}

void QuackMetadataManager::FlushChangesServerSide(ClientContext &context, DuckLakeTransaction &flush_transaction,
                                                  DuckLakeSnapshot transaction_snapshot,
                                                  const TransactionChangeInformation &transaction_changes,
                                                  const DuckLakeRetryConfig &retry_config) {
	if (!transaction_changes.IsDataOnly() || RequiresClientSideCommit(flush_transaction)) {
		flush_transaction.RunCommitLoop(context, transaction_snapshot, transaction_changes, retry_config);
		return;
	}
	string batch;
	try {
		transaction.GetCatalog().EnsureCommitInfoProvided(flush_transaction.GetCommitInfo());
		DuckLakeStagedCommit staged;
		batch = staged.Build(context, flush_transaction, transaction_snapshot, retry_config);
	} catch (std::exception &) {
		// the server never sees this commit, so its files are only removed here
		try {
			flush_transaction.CleanupFiles();
		} catch (std::exception &) { // NOLINT
		}
		throw;
	}
	unique_ptr<QueryResult> result;
	{
		annotated_shared_lock<StorageLock> attempt_guard(transaction.GetCatalog().GetCommitAttemptLock(),
		                                                 std::defer_lock);
		// a commit without retries does not wait, it can need the snapshot id that the expiry takes
		if (retry_config.max_retry_count > 0) {
			// the attempts of the server share the lock as well, no transaction is open there that the wait could block
			attempt_guard.lock();
		}
		result = Query(batch);
	}
	if (!result) {
		throw IOException("Failed to invoke server-side ducklake_commit: empty result");
	}
	if (result->HasError()) {
		auto &error = result->GetErrorObject();
		if (DuckLakeTransactionState::CommitMayHaveBeenPublished(error)) {
			// the server did not answer, or its checkpoint failed after it committed
			flush_transaction.ReportCommitOutcome(DuckLakeCommitOutcome::PUBLICATION_UNKNOWN);
		} else if (!DuckLakeTransactionState::IsCommitRejection(error)) {
			// a commit that was sent and that the commit function did not reject may have been published
			flush_transaction.ReportCommitOutcome(DuckLakeCommitOutcome::PUBLICATION_UNKNOWN);
			// an internal error keeps its type and its text
			if (error.Type() != ExceptionType::INTERNAL) {
				result->SetError(ErrorOfCommitOutcome(DuckLakeCommitOutcome::PUBLICATION_UNKNOWN, error));
			}
		}
	}
	result->ThrowIfError("Failed to invoke server-side ducklake_commit: ");
	// the server answered: the commit is published, also if applying its answer fails
	flush_transaction.ReportCommitOutcome(DuckLakeCommitOutcome::PUBLISHED);
	auto row = result->begin();
	if (row == result->end()) {
		throw IOException("Server-side ducklake_commit returned no rows");
	}
	flush_transaction.GetCatalog().SetCommittedSnapshotId(AsIdx(*row, 0));
	flush_transaction.ApplyServerSideCommit(AsIdx(*row, 1));
	if (OptBoolFalse(*row, 2)) {
		// With quack we need to clear up superseded inlines tables on the client side to avoid dangling caching
		// references
		// LCOV_EXCL_START
		flush_transaction.DropEmptySupersededInlinedTablesClientSide();
		// LCOV_EXCL_STOP
	}
	// reloading the remote catalog costs a scan of every table on the server, so only after a table can be new
	if (HasNewInlinedFileDeletes(flush_transaction)) {
		ClearCache();
	}
}

bool QuackMetadataManager::MetadataExists() {
	auto query = MetadataExistsQuery();
	auto result = Query(query);
	result->ThrowIfError("Failed to probe DuckLake metadata: ");
	auto chunk = result->Fetch();
	if (!chunk || chunk->size() == 0) {
		// LCOV_EXCL_START
		return false;
		// LCOV_EXCL_STOP
	}
	return chunk->GetValue(0, 0).GetValue<int64_t>() > 0;
}

} // namespace duckdb
