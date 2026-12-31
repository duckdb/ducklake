//===----------------------------------------------------------------------===//
//                         DuckDB
//
// functions/ducklake_table_functions.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/function/table_function.hpp"
#include "duckdb/function/table_function_input.hpp"
#include "duckdb/catalog/catalog.hpp"
#include "duckdb/parser/parsed_data/create_macro_info.hpp"
#include "duckdb/function/function_set.hpp"

namespace duckdb {
class BoundAtClause;
class DuckLakeCatalog;
class DuckLakeTableEntry;
struct DuckLakeBranchSide;
struct DuckLakeSnapshotInfo;

class DuckLakeTableFunctionUtil {
public:
	// Conform timestamp to ISO-8601 extended format with optional fractional seconds and timezone offset, e.g.:
	// "2025-12-26T06:13:30.673176+00:00" (UTC) or "2025-12-26T01:13:30.673176-05:00" (EST)
	static string FormatTimestampISO8601(const timestamp_t timestamp) {
		auto ts_string = Timestamp::ToString(timestamp);
		std::replace(ts_string.begin(), ts_string.end(), ' ', 'T');
		return ts_string + "+00";
	}
	static string FormatTimestampOlderThan(const string &option, const string &interval);
	static bool TryGetNonNullOption(const TableFunctionBindInput &input, const string &name, const string &type_name,
	                                Value &result);
	static bool TryGetTimestampOption(const TableFunctionBindInput &input, const string &name, Value &result);
	//! Fails unless the timestamp is finite and in the year 1 or later
	static void CheckTimestampOption(const string &name, const Value &value);
	static string GetStringOption(const TableFunctionBindInput &input, const string &name);
	//! The snapshot id of an integer option, unset when the option is not given
	static optional_idx GetSnapshotIdOption(const TableFunctionBindInput &input, const string &name);
	static bool GetBooleanOption(const TableFunctionBindInput &input, const string &name, bool default_value);
	static string GetTableName(const Value &input);
	static void VerifySnapshotIdentifier(const Value &input);
	static BoundAtClause AtClauseFromValue(const Value &input);
	//! A string is the name of a snapshot tag or a branch, any other value a snapshot id
	static BoundAtClause VersionAtClauseFromValue(const Value &input);
	static void VerifyTransactionWritable(ClientContext &context, DuckLakeCatalog &catalog);
	//! Maintenance may share a transaction with writes on another attach
	static void VerifyMaintenanceWrite(ClientContext &context, DuckLakeCatalog &catalog);
	//! Refuses a read only catalog and registers the modification of the statement
	static void RegisterCatalogWrite(ClientContext &context, TableFunctionBindInput &input, DuckLakeCatalog &catalog,
	                                 DatabaseModificationType modification);
	//! The catalog a function writes, refuses a REST client and a catalog before 2.0 by the feature, a read only attach
	static DuckLakeCatalog &GetBranchCatalog(ClientContext &context, TableFunctionBindInput &input,
	                                         DatabaseModificationType modification, const string &feature = "branches");
	//! The name of a tag or a branch, the kind names it in the error
	static string NameFromInput(const Value &input, const char *kind);
	//! Refuses a name that reads as a snapshot id
	static void RefuseSnapshotIdName(const Value &input, const char *kind);
	//! The Success column of a function that returns no rows
	static void SuccessReturnType(vector<LogicalType> &return_types, vector<Identifier> &names);
	//! The AT clause of the version or timestamp option, unset when neither is given, both are refused
	static unique_ptr<BoundAtClause> AtClauseFromOptions(const TableFunctionBindInput &input,
	                                                     const string &function_name);
	//! The snapshot of the version or timestamp option, or else the snapshot the transaction reads
	static idx_t SnapshotFromOptions(ClientContext &context, TableFunctionBindInput &input, DuckLakeCatalog &catalog,
	                                 const string &function_name);
	//! Refuses a REST client for a function that its requests do not carry, the feature names it in the error
	static void RefuseRemoteCatalog(ClientContext &context, DuckLakeCatalog &catalog,
	                                const string &feature = "branches");
	//! The catalog of a function, no REST client and no catalog before 2.0, the feature names it in both errors
	static DuckLakeCatalog &GetBranchCatalog(ClientContext &context, TableFunctionBindInput &input,
	                                         const string &feature = "branches");
	//! Refuses a branch function on an attach of a branch, by default with the words of a creation and a drop
	static void RefuseBranchAttach(const DuckLakeCatalog &catalog,
	                               const string &action = "creating or dropping branches",
	                               const string &hint = "create and drop branches on an attach of main");
	//! The side of the branch the branch option names against the base branch, by default the attached branch
	static DuckLakeBranchSide BranchSideFromInput(ClientContext &context, DuckLakeCatalog &catalog,
	                                              const Value &base_branch, const TableFunctionBindInput &input);
	//! Refuses a side whose branch went while it was read, a described branch also when its base went
	static void VerifyBranchSide(ClientContext &context, DuckLakeCatalog &catalog, const DuckLakeBranchSide &side,
	                             const TableFunctionBindInput &input);
};

struct MetadataBindData : public TableFunctionData {
	MetadataBindData() {
	}

	vector<vector<Value>> rows;
};

struct DuckLakeRunOnceState : public GlobalTableFunctionState {
	bool executed = false;
	idx_t offset = 0;
	//! The rows of a function that produces them when it runs
	vector<vector<Value>> rows;

	static unique_ptr<GlobalTableFunctionState> Init(ClientContext &context, TableFunctionInitInput &input);
};

//! The table and the paths that ducklake_add_data_files and ducklake_remove_data_files are called with
struct DuckLakeDataFilesBindData : public TableFunctionData {
	//! Binds the table, whose catalog has to be writable
	DuckLakeDataFilesBindData(ClientContext &context, TableFunctionBindInput &input,
	                          DatabaseModificationType modification);
	//! Reads a path or a list of paths
	void BindPaths(const Value &input);
	//! The overloads of a function for a path and for a list of paths
	static TableFunctionSet GetFunctions(const char *name, table_function_t function, table_function_bind_t bind,
	                                     const std::function<void(TypedKwargs &)> &add_options);

	DuckLakeCatalog &catalog;
	DuckLakeTableEntry &table;
	vector<string> paths;
};

class DuckLakeBaseMetadataFunction : public TableFunction {
public:
	DuckLakeBaseMetadataFunction(Identifier name, table_function_bind_t bind);

	static DuckLakeCatalog &GetCatalog(ClientContext &context, TableFunctionBindInput &input);
	static DuckLakeTableEntry &GetTableEntry(ClientContext &context, DuckLakeCatalog &catalog, const string &schema,
	                                         const EntryLookupInfo &lookup, const string &not_a_table_hint = "");
	static DuckLakeTableEntry &GetTableEntry(ClientContext &context, DuckLakeCatalog &catalog, const string &schema,
	                                         const string &table);
	static vector<reference<DuckLakeTableEntry>> GetTablesInSchema(ClientContext &context, SchemaCatalogEntry &schema);
	static vector<reference<DuckLakeTableEntry>> GetTablesInScope(ClientContext &context, DuckLakeCatalog &catalog,
	                                                              const string &schema, const string &table);
	static void ScanRows(const vector<vector<Value>> &rows, idx_t &offset, DataChunk &output);
};

class DuckLakeSnapshotsFunction : public DuckLakeBaseMetadataFunction {
public:
	DuckLakeSnapshotsFunction();

	static void GetSnapshotTypes(vector<LogicalType> &return_types, vector<Identifier> &names);
	static vector<Value> GetSnapshotValues(const DuckLakeSnapshotInfo &snapshot);
	//! The change list of a snapshot as the snapshots function shows it
	static Value ChangesMadeToValue(const string &changes_made);
	//! The tables of a merged snapshot that an answer of the merge resolved, by answer
	static Value ResolvedTablesToValue(const set<TableIndex> &main_tables, const set<TableIndex> &both_tables);
};

class DuckLakeSnapshotsSinceFunction : public DuckLakeBaseMetadataFunction {
public:
	DuckLakeSnapshotsSinceFunction();
};

class DuckLakeTablesChangedSinceFunction : public DuckLakeBaseMetadataFunction {
public:
	DuckLakeTablesChangedSinceFunction();
};

class DuckLakeTableInfoFunction : public DuckLakeBaseMetadataFunction {
public:
	DuckLakeTableInfoFunction();
};

class DuckLakeTableInsertionsFunction {
public:
	static TableFunctionSet GetFunctions();
	static TableFunction GetSinceFunction();
	static unique_ptr<CreateMacroInfo> GetDuckLakeTableChanges();
	static unique_ptr<CreateMacroInfo> GetDuckLakeTableChangesSince();
	static unique_ptr<CreateMacroInfo> GetDuckLakeTableNetChangesSince();
};

class DuckLakeTableDeletionsFunction {
public:
	static TableFunctionSet GetFunctions();
	static TableFunction GetSinceFunction();
};

class DuckLakeMergeAdjacentFilesFunction : public TableFunction {
public:
	static TableFunctionSet GetFunctions();
};

class DuckLakeRewriteDataFilesFunction : public TableFunction {
public:
	static TableFunctionSet GetFunctions();
};

class DuckLakeCleanupOldFilesFunction : public TableFunction {
public:
	DuckLakeCleanupOldFilesFunction();
};

class DuckLakeCleanupOrphanedFilesFunction : public TableFunction {
public:
	DuckLakeCleanupOrphanedFilesFunction();
};

class DuckLakeExpireSnapshotsFunction : public TableFunction {
public:
	DuckLakeExpireSnapshotsFunction();
};

class DuckLakeFlushInlinedDataFunction : public TableFunction {
public:
	DuckLakeFlushInlinedDataFunction();
};

class DuckLakeSetOptionFunction : public TableFunction {
public:
	DuckLakeSetOptionFunction();
};

class DuckLakeSetCommitMessage : public TableFunction {
public:
	DuckLakeSetCommitMessage();
};

class DuckLakeRegisterMetadataProfileFunction : public TableFunction {
public:
	DuckLakeRegisterMetadataProfileFunction();
};

class DuckLakeCreateTagFunction : public TableFunction {
public:
	DuckLakeCreateTagFunction();
};

class DuckLakeReplaceTagFunction : public TableFunction {
public:
	DuckLakeReplaceTagFunction();
};

class DuckLakeDropTagFunction : public TableFunction {
public:
	DuckLakeDropTagFunction();
};

class DuckLakeSetTagExpiryFunction : public TableFunction {
public:
	DuckLakeSetTagExpiryFunction();
};

class DuckLakeTagsFunction : public DuckLakeBaseMetadataFunction {
public:
	DuckLakeTagsFunction();
};

class DuckLakeCreateBranchFunction : public TableFunction {
public:
	DuckLakeCreateBranchFunction();
};

class DuckLakeDropBranchFunction : public TableFunction {
public:
	DuckLakeDropBranchFunction();
};

class DuckLakeResetBranchFunction : public TableFunction {
public:
	DuckLakeResetBranchFunction();
};

class DuckLakeMergeBranchFunction : public TableFunction {
public:
	DuckLakeMergeBranchFunction();
};

class DuckLakeMergeConflictsFunction : public TableFunction {
public:
	DuckLakeMergeConflictsFunction();
};

class DuckLakeRebaseBranchFunction : public TableFunction {
public:
	DuckLakeRebaseBranchFunction();
};

class DuckLakeSwitchBranchFunction : public TableFunction {
public:
	DuckLakeSwitchBranchFunction();
};

class DuckLakeBranchesFunction : public DuckLakeBaseMetadataFunction {
public:
	DuckLakeBranchesFunction();
};

class DuckLakeCherryPickFunction : public TableFunction {
public:
	DuckLakeCherryPickFunction();
};

class DuckLakeRevertFunction : public TableFunction {
public:
	DuckLakeRevertFunction();
};

class DuckLakeSharedSnapshotFunction : public DuckLakeBaseMetadataFunction {
public:
	DuckLakeSharedSnapshotFunction();
};

class DuckLakeCurrentBranchFunction : public DuckLakeBaseMetadataFunction {
public:
	DuckLakeCurrentBranchFunction();
};

class DuckLakeOptionsFunction : public DuckLakeBaseMetadataFunction {
public:
	DuckLakeOptionsFunction();
};

class DuckLakeMetadataTableFunction : public DuckLakeBaseMetadataFunction {
public:
	DuckLakeMetadataTableFunction();
};

class DuckLakeLastCommittedSnapshotFunction : public DuckLakeBaseMetadataFunction {
public:
	DuckLakeLastCommittedSnapshotFunction();
};

class DuckLakeListFilesFunction : public DuckLakeBaseMetadataFunction {
public:
	DuckLakeListFilesFunction();
};

class DuckLakeCurrentSnapshotFunction : public DuckLakeBaseMetadataFunction {
public:
	DuckLakeCurrentSnapshotFunction();
};

class DuckLakeAddDataFilesFunction : public TableFunction {
public:
	static TableFunctionSet GetFunctions();
};

class DuckLakeRemoveDataFilesFunction : public TableFunction {
public:
	static TableFunctionSet GetFunctions();
};

class DuckLakeSettingsFunction : public DuckLakeBaseMetadataFunction {
public:
	DuckLakeSettingsFunction();
};

class DuckLakeCommitFunction : public TableFunction {
public:
	DuckLakeCommitFunction();
};

} // namespace duckdb
