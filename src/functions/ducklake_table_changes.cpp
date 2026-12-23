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

//! The body of the net change macro, it keeps the deletion a row id starts with and the insertion it ends with
static string TableNetChangesMacroBody(const string &call) {
	// list_unique tells two images apart without the collation of the session
	// the inner query checks the events because a filter of a caller can run ahead of QUALIFY
	return StringUtil::Format(R"(
SELECT max(snapshot_id) OVER row_events AS snapshot_id, rowid,
       CASE WHEN first_value(change_type) OVER row_events = last_value(change_type) OVER row_events THEN change_type
            WHEN change_type = 'insert' THEN 'update_postimage' ELSE 'update_preimage' END AS change_type,
       image.*
FROM (
    SELECT snapshot_id, rowid, image,
           CASE WHEN CASE lead(change_type) OVER row_order WHEN 'insert' THEN change_type = 'insert'
                          WHEN 'delete' THEN lead(image) OVER row_order IS DISTINCT FROM image END
                THEN error('Cannot tell the net change of row id ' || rowid || ': its insertions and deletions do not '
                           'follow one another, as files of an older release or a file added twice can leave them')
                ELSE change_type END AS change_type
    FROM (
        SELECT snapshot_id, rowid, 'insert' AS change_type, struct_pack(*COLUMNS(*)) AS image
        FROM ducklake_table_insertions%s
        UNION ALL
        SELECT snapshot_id, rowid, 'delete', struct_pack(*COLUMNS(*))
        FROM ducklake_table_deletions%s
    )
    WINDOW row_order AS (PARTITION BY rowid ORDER BY snapshot_id ASC, change_type ASC)
)
WINDOW row_events AS (PARTITION BY rowid ORDER BY snapshot_id ASC, change_type ASC
                      ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING)
QUALIFY CASE change_type WHEN 'insert' THEN lead(change_type) OVER row_events
                         ELSE lag(change_type) OVER row_events END IS NULL
    AND (first_value(change_type) OVER row_events = last_value(change_type) OVER row_events
         OR list_unique([first_value(image) OVER row_events, last_value(image) OVER row_events]) = 2)
)",
	                          call, call);
}

//! One macro over a body, behind the table it takes a range of snapshots or a base branch
static unique_ptr<CreateMacroInfo> TableChangesMacro(const char *name, const char *fourth_parameter,
                                                     const char *fifth_parameter, const string &body) {
	DefaultTableMacro macro {DEFAULT_SCHEMA,
	                         name,
	                         {"catalog", "schema_name", "table_name", fourth_parameter, fifth_parameter, nullptr},
	                         {{nullptr, nullptr}},
	                         body.c_str()};
	return DefaultTableFunctionGenerator::CreateTableMacroInfo(macro);
}

unique_ptr<CreateMacroInfo> DuckLakeTableInsertionsFunction::GetDuckLakeTableChanges() {
	return TableChangesMacro("ducklake_table_changes", "start_snapshot", "end_snapshot",
	                         TableChangesMacroBody("(catalog, schema_name, table_name, start_snapshot, end_snapshot)"));
}

unique_ptr<CreateMacroInfo> DuckLakeTableInsertionsFunction::GetDuckLakeTableChangesSince() {
	return TableChangesMacro("ducklake_table_changes_since", "base_branch", nullptr,
	                         TableChangesMacroBody("_since(catalog, schema_name, table_name, base_branch)"));
}

unique_ptr<CreateMacroInfo> DuckLakeTableInsertionsFunction::GetDuckLakeTableNetChangesSince() {
	return TableChangesMacro("ducklake_table_net_changes_since", "base_branch", nullptr,
	                         TableNetChangesMacroBody("_since(catalog, schema_name, table_name, base_branch)"));
}

} // namespace duckdb
