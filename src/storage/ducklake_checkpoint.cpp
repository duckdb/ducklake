#include "common/ducklake_util.hpp"
#include "ducklake_extension.hpp"
#include "duckdb/main/attached_database.hpp"
#include "duckdb/main/connection.hpp"
#include "duckdb/main/settings.hpp"
#include "functions/ducklake_table_functions.hpp"
#include "storage/ducklake_transaction_manager.hpp"
#include "storage/ducklake_catalog.hpp"
#include "storage/ducklake_schema_entry.hpp"
#include "storage/ducklake_table_entry.hpp"
#include "storage/ducklake_transaction.hpp"
#include "duckdb/main/database.hpp"
#include "duckdb/common/sql_identifier.hpp"

namespace duckdb {

void DuckLakeTransactionManager::Checkpoint(ClientContext &context, bool force) {
	// The maintenance connection does not inherit the caller's transaction.
	DuckLakeTableFunctionUtil::VerifyTransactionWritable(context, ducklake_catalog);
	auto conn =
	    DuckLakeInternalConnectionState::CreateConnection(ducklake_catalog.GetDatabase(), context.shared_from_this());
	// the steps name the catalog, and its name can come to stand for another attach while they run
	auto &registered_state = conn->context->GetContext().GetRegisteredState();
	registered_state.GetOrCreate<DuckLakeCheckpointState>(DuckLakeCheckpointState::KEY, ducklake_catalog);
	DuckLakeUtil::CopyExtensionSettings(context, *conn->context);
	// the errors of the steps become part of the CHECKPOINT error, which a global SET errors_as_json would nest
	Settings::Set<ErrorsAsJSONSetting>(*conn->context, SetScope::SESSION, Value::BOOLEAN(false));
	// 1. We first flush inlined data, since these can generate many files, which would be important for compaction
	// 2. We expire snapshots since these can create more compaction opportunities.
	// 3. We call the compaction functions, merge_adjacent and rewrite, unclear what is the best order here.
	// 4. We call the functions that delete files last, since these mostly result from compaction or expired snapshots.
	vector<string> checkpoint_queries;
	if (!ducklake_catalog.OnBranch() || ducklake_catalog.GetAttached().IsReadOnly()) {
		// a writable branch attach has no flush yet
		checkpoint_queries.push_back("CALL ducklake_flush_inlined_data({CATALOG})");
	}
	// the server of a REST catalog performs the maintenance that expires snapshots and deletes files
	bool expire_and_cleanup = !ducklake_catalog.IsREST();
	if (expire_and_cleanup) {
		checkpoint_queries.push_back("CALL ducklake_expire_snapshots({CATALOG})");
	}
	checkpoint_queries.push_back("CALL ducklake_merge_adjacent_files({CATALOG})");
	checkpoint_queries.push_back("CALL ducklake_rewrite_data_files({CATALOG})");
	if (expire_and_cleanup) {
		checkpoint_queries.push_back("CALL ducklake_cleanup_old_files({CATALOG})");
		checkpoint_queries.push_back("CALL ducklake_delete_orphaned_files({CATALOG})");
	}

	for (const auto &query : checkpoint_queries) {
		auto checkpoint_query = StringUtil::Replace(
		    query, "{CATALOG}", SQLString::ToString(ducklake_catalog.GetName().GetIdentifierName()));
		auto res = conn->Query(checkpoint_query);
		res->ThrowIfError("Failed to perform CHECKPOINT; in DuckLake:  ");
	}
}

} // namespace duckdb
