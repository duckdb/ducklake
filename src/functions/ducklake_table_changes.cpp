#include "duckdb/catalog/default/default_table_functions.hpp"
#include "functions/ducklake_table_functions.hpp"

namespace duckdb {

//! The body of the change macros, the call names the pair of row functions and their arguments
static string TableChangesMacroBody(const string &call) {
	return StringUtil::Format(R"(
SELECT i.snapshot_id, i.rowid,
       CASE WHEN d.rowid IS NOT NULL THEN 'update_postimage' ELSE 'insert' END AS change_type,
       i.*
FROM ducklake_table_insertions%s i
LEFT JOIN ducklake_table_deletions%s d
ON i.snapshot_id = d.snapshot_id AND i.rowid = d.rowid
UNION ALL
SELECT d.snapshot_id, d.rowid,
       CASE WHEN i.rowid IS NOT NULL THEN 'update_preimage' ELSE 'delete' END AS change_type,
       d.*
FROM ducklake_table_deletions%s d
LEFT JOIN ducklake_table_insertions%s i
ON d.snapshot_id = i.snapshot_id AND d.rowid = i.rowid
)",
	                          call, call, call, call);
}

//! One macro over the body, the fourth and fifth parameter tell the two macros apart
static unique_ptr<CreateMacroInfo> TableChangesMacro(const char *name, const char *fourth_parameter,
                                                     const char *fifth_parameter, const string &call) {
	DefaultTableMacro macro {DEFAULT_SCHEMA,
	                         name,
	                         {"catalog", "schema_name", "table_name", fourth_parameter, fifth_parameter, nullptr},
	                         {{nullptr, nullptr}},
	                         nullptr};
	auto body = TableChangesMacroBody(call);
	macro.macro = body.c_str();
	return DefaultTableFunctionGenerator::CreateTableMacroInfo(macro);
}

unique_ptr<CreateMacroInfo> DuckLakeTableInsertionsFunction::GetDuckLakeTableChanges() {
	return TableChangesMacro("ducklake_table_changes", "start_snapshot", "end_snapshot",
	                         "(catalog, schema_name, table_name, start_snapshot, end_snapshot)");
}

unique_ptr<CreateMacroInfo> DuckLakeTableInsertionsFunction::GetDuckLakeTableChangesSince() {
	return TableChangesMacro("ducklake_table_changes_since", "base_branch", nullptr,
	                         "_since(catalog, schema_name, table_name, base_branch)");
}

} // namespace duckdb
