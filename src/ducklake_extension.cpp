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

ScalarFunction DuckLakeUncallableMacroFunction();
ScalarFunction DuckLakeMurmur3Function();
ScalarFunction DuckLakeUnreadableMacroDefaultFunction();
ScalarFunction DuckLakeEncodeInlinedVariantFunction();
ScalarFunction DuckLakeDecodeInlinedVariantFunction();

//! Refuses NULL for a setting that has a default value
struct DuckLakeNotNullSetting : public ExtensionOptionInfo {
	explicit DuckLakeNotNullSetting(string name_p) : name(std::move(name_p)) {
	}

	void OnSet(ClientContext &, SetScope, Value &parameter, bool) const override {
		if (parameter.IsNull()) {
			throw InvalidInputException("%s setting cannot be NULL", name);
		}
	}

	string name;
};

static void AddNotNullSetting(DBConfig &config, const string &name, string description, LogicalType type,
                              Value default_value) {
	D_ASSERT(!default_value.IsNull());
	ExtensionOption option(std::move(description), std::move(type), nullptr, std::move(default_value), SetScope::GLOBAL,
	                       false, false);
	option.info = make_shared_ptr<DuckLakeNotNullSetting>(name);
	config.AddExtensionOption(Identifier(name), std::move(option));
}

static void LoadInternal(ExtensionLoader &loader) {
	loader.SetDescription("Adds support for DuckLake, SQL as a Lakehouse Format");

	auto &instance = loader.GetDatabaseInstance();
	instance.GetLogManager().RegisterLogType(make_uniq<DuckLakeMetadataLogType>());

	auto &config = DBConfig::GetConfig(instance);
	StorageExtension::Register(config, "ducklake", make_shared_ptr<DuckLakeStorageExtension>());

	AddNotNullSetting(config, "ducklake_max_retry_count",
	                  "The maximum amount of retry attempts for a ducklake transaction", LogicalType::UBIGINT,
	                  Value::UBIGINT(10));
	AddNotNullSetting(config, "ducklake_retry_wait_ms", "Time between retries", LogicalType::UBIGINT,
	                  Value::UBIGINT(100));
	AddNotNullSetting(config, "ducklake_retry_backoff", "Backoff factor for exponentially increasing retry wait time",
	                  LogicalType::DOUBLE, Value::DOUBLE(1.5));
	AddNotNullSetting(config, "ducklake_default_data_inlining_row_limit",
	                  "Default row limit for data inlining (0 disables inlining)", LogicalType::UBIGINT,
	                  Value::UBIGINT(10));
	config.AddExtensionOption("ducklake_default_version", "Default DuckLake version for new catalogs",
	                          LogicalType::VARCHAR, Value(), nullptr, SetScope::GLOBAL);
	auto set_target_file_size = [](ClientContext &, SetScope, Value &parameter) {
		if (!parameter.IsNull() && !parameter.ToString().empty()) {
			DBConfig::ParseMemoryLimit(parameter.ToString());
		}
	};
	config.AddExtensionOption("ducklake_target_file_size", "Target file size for insertion and compaction",
	                          LogicalType::VARCHAR, Value(), set_target_file_size, SetScope::GLOBAL);
	AddNotNullSetting(
	    config, "ducklake_write_deletion_vectors",
	    "[EXPERIMENTAL] Write Iceberg V3 deletion vectors (puffin) instead of positional delete files (parquet)",
	    LogicalType::BOOLEAN, Value::BOOLEAN(false));

	AddNotNullSetting(config, "ducklake_rest_group_commit",
	                  "Commit through the group commit of a DuckLake REST server, where transactions that only "
	                  "insert data can share a snapshot with other transactions. SET changes it for all "
	                  "connections of the database, SET SESSION for the connection only",
	                  LogicalType::BOOLEAN, Value::BOOLEAN(false));

	AddNotNullSetting(config, "ducklake_debug_rest_commit_hold",
	                  "DEBUG SETTING: the number of commits that have to wait in the queue of a DuckLake REST "
	                  "server before they run, for tests that need their commits to wait together",
	                  LogicalType::UBIGINT, Value::UBIGINT(0));

	AddNotNullSetting(config, "ducklake_debug_internal_commit_error",
	                  "DEBUG SETTING: fail the commit of the metadata with an internal error after it was "
	                  "sent, for tests of a commit whose publication is unknown",
	                  LogicalType::BOOLEAN, Value::BOOLEAN(false));

	AddNotNullSetting(config, "ducklake_debug_commit_reply_error",
	                  "DEBUG SETTING: the error that the commit of the metadata reports after it was carried out, for "
	                  "tests of a commit whose reply is lost",
	                  LogicalType::VARCHAR, Value(""));

	loader.RegisterFunction(DuckLakeRESTServeFunction());
	loader.RegisterFunction(DuckLakeRESTStopFunction());
	loader.RegisterFunction(DuckLakeRESTRequestFunction());
	loader.RegisterFunction(DuckLakeRESTRowsFunction());
	loader.RegisterFunction(DuckLakeSnapshotsFunction());
	loader.RegisterFunction(DuckLakeSnapshotsSinceFunction());
	loader.RegisterFunction(DuckLakeTablesChangedSinceFunction());
	loader.RegisterFunction(DuckLakeTableInfoFunction());
	loader.RegisterFunction(DuckLakeTableInsertionsFunction::GetFunctions());
	loader.RegisterFunction(DuckLakeTableDeletionsFunction::GetFunctions());
	loader.RegisterFunction(DuckLakeTableInsertionsFunction::GetSinceFunction());
	loader.RegisterFunction(DuckLakeTableDeletionsFunction::GetSinceFunction());
	loader.RegisterFunction(DuckLakeMergeAdjacentFilesFunction::GetFunctions());
	loader.RegisterFunction(DuckLakeRewriteDataFilesFunction::GetFunctions());
	loader.RegisterFunction(DuckLakeCleanupOldFilesFunction());
	loader.RegisterFunction(DuckLakeCleanupOrphanedFilesFunction());
	loader.RegisterFunction(DuckLakeExpireSnapshotsFunction());
	loader.RegisterFunction(DuckLakeFlushInlinedDataFunction());
	loader.RegisterFunction(DuckLakeSetOptionFunction());
	loader.RegisterFunction(DuckLakeOptionsFunction());
	loader.RegisterFunction(DuckLakeSetCommitMessage());
	loader.RegisterFunction(DuckLakeCreateTagFunction());
	loader.RegisterFunction(DuckLakeReplaceTagFunction());
	loader.RegisterFunction(DuckLakeDropTagFunction());
	loader.RegisterFunction(DuckLakeSetTagExpiryFunction());
	loader.RegisterFunction(DuckLakeTagsFunction());

	DuckLakeCreateBranchFunction create_branch;
	loader.RegisterFunction(create_branch);

	DuckLakeDropBranchFunction drop_branch;
	loader.RegisterFunction(drop_branch);

	DuckLakeResetBranchFunction reset_branch;
	loader.RegisterFunction(reset_branch);

	DuckLakeMergeBranchFunction merge_branch;
	loader.RegisterFunction(merge_branch);

	DuckLakeMergeConflictsFunction merge_conflicts;
	loader.RegisterFunction(merge_conflicts);
	DuckLakeRebaseBranchFunction rebase_branch;
	loader.RegisterFunction(rebase_branch);

	DuckLakeSwitchBranchFunction switch_branch;
	loader.RegisterFunction(switch_branch);

	DuckLakeBranchesFunction branches;
	loader.RegisterFunction(branches);

	DuckLakeCherryPickFunction cherry_pick;
	loader.RegisterFunction(cherry_pick);

	DuckLakeRevertFunction revert;
	loader.RegisterFunction(revert);

	DuckLakeSharedSnapshotFunction shared_snapshot;
	loader.RegisterFunction(shared_snapshot);

	DuckLakeCurrentBranchFunction current_branch;
	loader.RegisterFunction(current_branch);

	auto table_changes = DuckLakeTableInsertionsFunction::GetDuckLakeTableChanges();
	loader.RegisterFunction(*table_changes);
	auto table_changes_since = DuckLakeTableInsertionsFunction::GetDuckLakeTableChangesSince();
	loader.RegisterFunction(*table_changes_since);
	auto table_net_changes_since = DuckLakeTableInsertionsFunction::GetDuckLakeTableNetChangesSince();
	loader.RegisterFunction(*table_net_changes_since);
	loader.RegisterFunction(DuckLakeListFilesFunction());
	loader.RegisterFunction(DuckLakeAddDataFilesFunction::GetFunctions());
	loader.RegisterFunction(DuckLakeRemoveDataFilesFunction::GetFunctions());
	loader.RegisterFunction(DuckLakeCurrentSnapshotFunction());
	loader.RegisterFunction(DuckLakeMetadataTableFunction());
	loader.RegisterFunction(DuckLakeLastCommittedSnapshotFunction());
	loader.RegisterFunction(DuckLakeSettingsFunction());
	loader.RegisterFunction(DuckLakeCommitFunction());
	loader.RegisterFunction(DuckLakeRegisterMetadataProfileFunction());

	// Register ducklake_scan so it can be found during deserialization
	loader.RegisterFunction(DuckLakeFunctions::GetDuckLakeScanFunction(loader.GetDatabaseInstance()));

	// secrets
	loader.RegisterSecretType(DuckLakeSecret::GetSecretType());
	loader.RegisterFunction(DuckLakeSecret::GetFunction());

	auto uncallable_macro_func = DuckLakeUncallableMacroFunction();
	loader.RegisterFunction(uncallable_macro_func);

	// Register murmur3_32 scalar function for Iceberg-compatible bucket partitioning
	loader.RegisterFunction(DuckLakeMurmur3Function());
	loader.RegisterFunction(DuckLakeUnreadableMacroDefaultFunction());

	// the metadata queries call these for the VARIANT values of inlined rows
	loader.RegisterFunction(DuckLakeEncodeInlinedVariantFunction());
	loader.RegisterFunction(DuckLakeDecodeInlinedVariantFunction());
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
