#include "ducklake_extension.hpp"
#include "duckdb/main/config.hpp"
#include "duckdb.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/string_util.hpp"
#include "storage/ducklake_storage.hpp"
#include "common/ducklake_version.hpp"
#include "storage/ducklake_scan.hpp"
#include "functions/ducklake_table_functions.hpp"
#include "storage/ducklake_secret.hpp"
#include "duckdb/logging/log_manager.hpp"
#include "duckdb/function/scalar_function.hpp"
#include "duckdb/storage/storage_extension.hpp"
#include "storage/ducklake_log_type.hpp"
#include "rest/ducklake_rest_server.hpp"

namespace duckdb {

ScalarFunction DuckLakeMurmur3Function();
ScalarFunction DuckLakeUnreadableMacroDefaultFunction();

static void LoadInternal(ExtensionLoader &loader) {
	loader.SetDescription("Adds support for DuckLake, SQL as a Lakehouse Format");

	auto &instance = loader.GetDatabaseInstance();
	instance.GetLogManager().RegisterLogType(make_uniq<DuckLakeMetadataLogType>());

	auto &config = DBConfig::GetConfig(instance);
	StorageExtension::Register(config, "ducklake", make_shared_ptr<DuckLakeStorageExtension>());

	config.AddExtensionOption("ducklake_max_retry_count",
	                          "The maximum amount of retry attempts for a ducklake transaction", LogicalType::UBIGINT,
	                          Value::UBIGINT(10), nullptr, SetScope::GLOBAL);
	config.AddExtensionOption("ducklake_retry_wait_ms", "Time between retries", LogicalType::UBIGINT,
	                          Value::UBIGINT(100), nullptr, SetScope::GLOBAL);
	config.AddExtensionOption("ducklake_retry_backoff", "Backoff factor for exponentially increasing retry wait time",
	                          LogicalType::DOUBLE, Value::DOUBLE(1.5), nullptr, SetScope::GLOBAL);
	config.AddExtensionOption("ducklake_default_data_inlining_row_limit",
	                          "Default row limit for data inlining (0 disables inlining)", LogicalType::UBIGINT,
	                          Value::UBIGINT(10), nullptr, SetScope::GLOBAL);
	config.AddExtensionOption("ducklake_default_version", "Default DuckLake version for new catalogs",
	                          LogicalType::VARCHAR, Value(), nullptr, SetScope::GLOBAL);
	auto set_target_file_size = [](ClientContext &, SetScope, Value &parameter) {
		if (!parameter.IsNull() && !parameter.ToString().empty()) {
			DBConfig::ParseMemoryLimit(parameter.ToString());
		}
	};
	config.AddExtensionOption("ducklake_target_file_size", "Target file size for insertion and compaction",
	                          LogicalType::VARCHAR, Value(), set_target_file_size, SetScope::GLOBAL);
	config.AddExtensionOption("ducklake_commit_queue",
	                          "Queue the commits of each DuckLake catalog in this process, so they take turns instead "
	                          "of colliding on the snapshot id and retrying. You almost always want "
	                          "ducklake_group_commit instead: on its own the queue fixes the retries, not throughput",
	                          LogicalType::BOOLEAN, Value::BOOLEAN(false), nullptr, SetScope::GLOBAL);
	config.AddExtensionOption("ducklake_group_commit",
	                          "Queue the commits of each DuckLake catalog in this process, and commit the queued "
	                          "transactions that only append together, in one shared snapshot. Turns on "
	                          "ducklake_commit_queue",
	                          LogicalType::BOOLEAN, Value::BOOLEAN(false), nullptr, SetScope::GLOBAL);
	config.AddExtensionOption(
	    "ducklake_write_deletion_vectors",
	    "[EXPERIMENTAL] Write Iceberg V3 deletion vectors (puffin) instead of positional delete files (parquet)",
	    LogicalType::BOOLEAN, Value::BOOLEAN(false), nullptr, SetScope::GLOBAL);

	config.AddExtensionOption("ducklake_rest_group_commit",
	                          "Commit through the group commit of a DuckLake REST server, where transactions that only "
	                          "insert data can share a snapshot with other transactions. SET changes it for all "
	                          "connections of the database, SET SESSION for the connection only",
	                          LogicalType::BOOLEAN, Value::BOOLEAN(false), nullptr, SetScope::GLOBAL);

	config.AddExtensionOption(
	    "ducklake_debug_commit_hold",
	    "DEBUG SETTING: the number of commits that have to wait in the commit queue of a DuckLake "
	    "catalog before they run, for tests that need their commits to wait together",
	    LogicalType::UBIGINT, Value::UBIGINT(0), nullptr, SetScope::GLOBAL);
	config.AddExtensionOption("ducklake_debug_rest_commit_hold",
	                          "DEBUG SETTING: the number of commits that have to wait in the queue of a DuckLake REST "
	                          "server before they run, for tests that need their commits to wait together",
	                          LogicalType::UBIGINT, Value::UBIGINT(0), nullptr, SetScope::GLOBAL);

	DuckLakeRESTServeFunction rest_serve;
	loader.RegisterFunction(rest_serve);

	DuckLakeRESTStopFunction rest_stop;
	loader.RegisterFunction(rest_stop);

	DuckLakeRESTRequestFunction rest_request;
	loader.RegisterFunction(rest_request);

	DuckLakeRESTRowsFunction rest_rows;
	loader.RegisterFunction(rest_rows);

	DuckLakeSnapshotsFunction snapshots;
	loader.RegisterFunction(snapshots);

	DuckLakeTableInfoFunction table_info;
	loader.RegisterFunction(table_info);

	auto table_insertions = DuckLakeTableInsertionsFunction::GetFunctions();
	loader.RegisterFunction(table_insertions);

	auto table_deletions = DuckLakeTableDeletionsFunction::GetFunctions();
	loader.RegisterFunction(table_deletions);

	auto merge_adjacent_files = DuckLakeMergeAdjacentFilesFunction::GetFunctions();
	loader.RegisterFunction(merge_adjacent_files);

	auto rewrite_files = DuckLakeRewriteDataFilesFunction::GetFunctions();
	loader.RegisterFunction(rewrite_files);

	DuckLakeCleanupOldFilesFunction cleanup_old_files;
	loader.RegisterFunction(cleanup_old_files);

	DuckLakeCleanupOrphanedFilesFunction cleanup_orphaned_files;
	loader.RegisterFunction(cleanup_orphaned_files);

	DuckLakeExpireSnapshotsFunction expire_snapshots;
	loader.RegisterFunction(expire_snapshots);

	DuckLakeFlushInlinedDataFunction flush_inlined_data;
	loader.RegisterFunction(flush_inlined_data);

	DuckLakeSetOptionFunction set_options;
	loader.RegisterFunction(set_options);

	DuckLakeOptionsFunction options;
	loader.RegisterFunction(options);

	DuckLakeSetCommitMessage set_commit_message;
	loader.RegisterFunction(set_commit_message);

	DuckLakeCreateTagFunction create_tag;
	loader.RegisterFunction(create_tag);

	DuckLakeReplaceTagFunction replace_tag;
	loader.RegisterFunction(replace_tag);

	DuckLakeDropTagFunction drop_tag;
	loader.RegisterFunction(drop_tag);

	DuckLakeSetTagExpiryFunction set_tag_expiry;
	loader.RegisterFunction(set_tag_expiry);

	DuckLakeTagsFunction tags;
	loader.RegisterFunction(tags);

	auto table_changes = DuckLakeTableInsertionsFunction::GetDuckLakeTableChanges();
	loader.RegisterFunction(*table_changes);

	DuckLakeListFilesFunction list_files;
	loader.RegisterFunction(list_files);

	auto add_files = DuckLakeAddDataFilesFunction::GetFunctions();
	loader.RegisterFunction(add_files);

	auto remove_files = DuckLakeRemoveDataFilesFunction::GetFunctions();
	loader.RegisterFunction(remove_files);

	DuckLakeCurrentSnapshotFunction current_snapshot;
	loader.RegisterFunction(current_snapshot);

	DuckLakeMetadataTableFunction metadata_table;
	loader.RegisterFunction(metadata_table);

	DuckLakeLastCommittedSnapshotFunction last_committed;
	loader.RegisterFunction(last_committed);

	DuckLakeSettingsFunction settings;
	loader.RegisterFunction(settings);

	DuckLakeCommitFunction commit;
	loader.RegisterFunction(commit);

	DuckLakeRegisterMetadataProfileFunction register_metadata_profile;
	loader.RegisterFunction(register_metadata_profile);

	// Register ducklake_scan so it can be found during deserialization
	auto ducklake_scan = DuckLakeFunctions::GetDuckLakeScanFunction(loader.GetDatabaseInstance());
	loader.RegisterFunction(ducklake_scan);

	// secrets
	auto secret_type = DuckLakeSecret::GetSecretType();
	loader.RegisterSecretType(secret_type);

	auto ducklake_secret_function = DuckLakeSecret::GetFunction();
	loader.RegisterFunction(ducklake_secret_function);

	// Register murmur3_32 scalar function for Iceberg-compatible bucket partitioning
	auto murmur3_func = DuckLakeMurmur3Function();
	loader.RegisterFunction(murmur3_func);

	auto unreadable_macro_default_func = DuckLakeUnreadableMacroDefaultFunction();
	loader.RegisterFunction(unreadable_macro_default_func);
}

// LCOV_EXCL_START
void DucklakeExtension::Load(ExtensionLoader &loader) {
	LoadInternal(loader);
}
std::string DucklakeExtension::Name() {
	return "ducklake";
}

std::string DucklakeExtension::Version() const {
#ifdef EXT_VERSION_DUCKLAKE
	return EXT_VERSION_DUCKLAKE;
// LCOV_EXCL_STOP
#else
	return "";
#endif
}

} // namespace duckdb

extern "C" {

DUCKDB_CPP_EXTENSION_ENTRY(ducklake, loader) {
	LoadInternal(loader);
}
}
