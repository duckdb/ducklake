#include "duckdb/catalog/default/default_table_functions.hpp"
#include "functions/ducklake_table_functions.hpp"

namespace duckdb {

// clang-format off
static const DefaultTableMacro ducklake_table_macros[] = {
	{DEFAULT_SCHEMA, "ducklake_table_changes", {"catalog", "schema_name", "table_name", "start_snapshot", "end_snapshot", nullptr}, {{nullptr, nullptr}},  R"(
SELECT i.snapshot_id, i.rowid,
       CASE WHEN d.rowid IS NOT NULL THEN 'update_postimage' ELSE 'insert' END AS change_type,
       i.*
FROM ducklake_table_insertions(catalog, schema_name, table_name, start_snapshot, end_snapshot) i
LEFT JOIN ducklake_table_deletions(catalog, schema_name, table_name, start_snapshot, end_snapshot) d
ON i.snapshot_id = d.snapshot_id AND i.rowid = d.rowid
UNION ALL
SELECT d.snapshot_id, d.rowid,
       CASE WHEN i.rowid IS NOT NULL THEN 'update_preimage' ELSE 'delete' END AS change_type,
       d.*
FROM ducklake_table_deletions(catalog, schema_name, table_name, start_snapshot, end_snapshot) d
LEFT JOIN ducklake_table_insertions(catalog, schema_name, table_name, start_snapshot, end_snapshot) i
ON d.snapshot_id = i.snapshot_id AND d.rowid = i.rowid
)"},
	{nullptr, nullptr, {nullptr}, {{nullptr, nullptr}}, nullptr}
	};
// clang-format on

unique_ptr<CreateMacroInfo> DuckLakeTableInsertionsFunction::GetDuckLakeTableChanges() {
	return DefaultTableFunctionGenerator::CreateTableMacroInfo(ducklake_table_macros[0]);
}

unique_ptr<CreateMacroInfo> DuckLakeTableInsertionsFunction::GetDuckLakeTableChangesSince() {
	// the text of ducklake_table_changes over the two functions of a side
	auto macro = ducklake_table_macros[0];
	auto text = StringUtil::Replace(macro.macro, "(catalog, schema_name, table_name, start_snapshot, end_snapshot)",
	                                "_since(catalog, schema_name, table_name, base_branch)");
	macro.name = "ducklake_table_changes_since";
	macro.parameters[3] = "base_branch";
	macro.parameters[4] = nullptr;
	macro.macro = text.c_str();
	return DefaultTableFunctionGenerator::CreateTableMacroInfo(macro);
}

} // namespace duckdb
