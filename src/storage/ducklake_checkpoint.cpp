#include "ducklake_extension.hpp"
#include "duckdb/main/attached_database.hpp"
#include "duckdb/main/connection.hpp"
#include "duckdb/main/settings.hpp"
#include "functions/ducklake_table_functions.hpp"
#include "storage/ducklake_transaction_manager.hpp"
#include "storage/ducklake_catalog.hpp"
#include "storage/ducklake_schema_entry.hpp"
#include "storage/ducklake_table_entry.hpp"
#include "duckdb/main/database.hpp"
#include "duckdb/common/sql_identifier.hpp"
#include "common/ducklake_util.hpp"

namespace duckdb {

//! Flushes the tables one after another once flushing them together failed with the given error
//! Returns the first error with the table that failed
static ErrorData FlushTablesSeparately(Connection &conn, DuckLakeCatalog &catalog, const ErrorData &flush_error) {
	auto &context = *conn.context;
	vector<pair<string, string>> flushes;
	try {
		context.RunFunctionInTransaction([&]() {
			for (auto &table_ref :
			     DuckLakeBaseMetadataFunction::GetTablesInScope(context, catalog, string(), string())) {
				auto &table = table_ref.get();
				auto &schema = table.ParentSchema().Cast<DuckLakeSchemaEntry>();
				flushes.emplace_back(
				    StringUtil::Format("%s.%s", schema.GetSchemaName(), SQLIdentifier(table.name)),
				    StringUtil::Format("CALL ducklake_flush_inlined_data(%s, schema_name => %s, table_name => %s)",
				                       SQLString(catalog.GetName().GetIdentifierName()),
				                       SQLString(schema.GetArgumentName()), SQLString(table.name.GetIdentifierName())));
			}
		});
	} catch (const std::exception &) { // LCOV_EXCL_START
		// without the list of tables only the first failure is left to report
		return flush_error;
	} // LCOV_EXCL_STOP
	ErrorData first_error;
	for (auto &flush : flushes) {
		auto res = conn.Query(flush.second);
		if (res->HasError() && !first_error.HasError()) {
			auto &error = res->GetErrorObject();
			first_error = ErrorData(
			    error.Type(), StringUtil::Format("Failed to flush table %s: %s", flush.first, error.RawMessage()));
		}
	}
	return first_error;
}

void DuckLakeTransactionManager::Checkpoint(ClientContext &context, bool force) {
	// The maintenance connection does not inherit the caller's transaction.
	DuckLakeTableFunctionUtil::VerifyTransactionWritable(context, ducklake_catalog);
	auto conn = make_uniq<Connection>(ducklake_catalog.GetDatabase());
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
	vector<string> checkpoint_queries {"CALL ducklake_flush_inlined_data({CATALOG})"};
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

	ErrorData first_error;
	for (const auto &query : checkpoint_queries) {
		auto checkpoint_query = StringUtil::Replace(
		    query, "{CATALOG}", SQLString::ToString(ducklake_catalog.GetName().GetIdentifierName()));
		auto res = conn->Query(checkpoint_query);
		if (!res->HasError()) {
			continue;
		}
		auto &error = res->GetErrorObject();
		// a commit that runs out of memory fails with a transaction error, which keeps DuckDB's advice to raise the
		// limit
		bool out_of_memory = error.Type() == ExceptionType::OUT_OF_MEMORY ||
		                     StringUtil::Contains(error.RawMessage(), "SET memory_limit");
		if (query == checkpoint_queries.front() && out_of_memory) {
			// tables that are flushed at once share the memory, and one that fails holds back the others
			first_error = FlushTablesSeparately(*conn, ducklake_catalog, error);
			continue;
		}
		if (!first_error.HasError()) {
			first_error = error;
		}
		break;
	}
	if (first_error.HasError()) {
		first_error.Throw("Failed to perform CHECKPOINT; in DuckLake:  ");
	}
}

} // namespace duckdb
