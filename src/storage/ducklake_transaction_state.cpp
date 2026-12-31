#include "storage/ducklake_transaction_state.hpp"
#include "duckdb/common/operator/cast_operators.hpp"
#include "duckdb/common/type_visitor.hpp"

#include "common/ducklake_types.hpp"
#include "common/ducklake_util.hpp"
#include "duckdb/catalog/catalog_entry/macro_catalog_entry.hpp"
#include "duckdb/function/scalar_macro_function.hpp"
#include "duckdb/function/table_macro_function.hpp"
#include "duckdb/parser/expression/constant_expression.hpp"
#include "duckdb/parser/parser.hpp"
#include "storage/ducklake_catalog.hpp"
#include "storage/ducklake_commit_state.hpp"
#include "storage/ducklake_metadata_manager.hpp"
#include "storage/ducklake_schema_entry.hpp"
#include "storage/ducklake_table_entry.hpp"
#include "storage/ducklake_transaction_changes.hpp"
#include "common/ducklake_snapshot.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/random_engine.hpp"
#include "duckdb/common/string_util.hpp"

#include <algorithm>
#include <chrono>
#include <cmath>
#include <thread>
#include <tuple>

namespace duckdb {

void DuckLakeCommitState::EnsureIdCounter() {
	if (!id_counter_reader || read_id_counter) {
		return;
	}
	auto result = id_counter_reader(DuckLakeMetadataManager::ReadIdCounterSql());
	id_counter_read = DuckLakeMetadataManager::ParseIdCounter(*result);
	read_id_counter = true;
	// the row replaces the counters of the snapshot the attempt continues
	commit_snapshot.next_catalog_id = id_counter_read.next_catalog_id;
	commit_snapshot.next_file_id = id_counter_read.next_file_id;
}

idx_t DuckLakeCommitState::TakeCatalogId() {
	EnsureIdCounter();
	return commit_snapshot.next_catalog_id++;
}

idx_t DuckLakeCommitState::TakeFileId() {
	EnsureIdCounter();
	took_file_id = true;
	return commit_snapshot.next_file_id++;
}

void DuckLakeCommitState::ClearRetypedCreatedBounds(TableIndex table_id,
                                                    map<FieldIndex, DuckLakeColumnStats> &column_stats) const {
	auto entry = retyped_created_columns.find(table_id);
	if (entry == retyped_created_columns.end()) {
		return;
	}
	for (const auto &field_index : entry->second) {
		auto column_entry = column_stats.find(field_index);
		if (column_entry == column_stats.end()) {
			continue;
		}
		column_entry->second.ClearBounds();
		column_entry->second.bounds_unknown = true;
	}
}

bool DuckLakeCommitState::WidensFloatColumns(TableIndex table_id) const {
	return float_widened_columns.find(table_id) != float_widened_columns.end();
}

void DuckLakeCommitState::PrepareFloatBounds(TableIndex table_id, map<FieldIndex, DuckLakeColumnStats> &column_stats,
                                             bool can_widen) const {
	auto entry = float_widened_columns.find(table_id);
	if (entry == float_widened_columns.end()) {
		return;
	}
	auto clear_entry = float_bounds_to_clear.find(table_id);
	for (const auto &field_index : entry->second) {
		auto column_entry = column_stats.find(field_index);
		if (column_entry == column_stats.end()) {
			continue;
		}
		auto &stats = column_entry->second;
		if (stats.type.id() != LogicalTypeId::FLOAT) {
			// written with the new type already
			continue;
		}
		bool keep_bounds =
		    can_widen && (clear_entry == float_bounds_to_clear.end() || !clear_entry->second.count(field_index));
		if (keep_bounds) {
			stats.WidenFloatBounds();
		} else {
			stats.ClearBounds();
			stats.bounds_unknown = true;
		}
	}
}

//! Whether the default of a widened FLOAT column reads as its FLOAT value widened to DOUBLE
static bool DefaultSurvivesFloatWidening(const Value &initial_default) {
	if (initial_default.IsNull()) {
		return true;
	}
	// the catalog stores the default as text and casts it to the type of the column
	Value default_text(initial_default.ToString());
	return default_text.DefaultCastAs(LogicalType::FLOAT).DefaultCastAs(LogicalType::DOUBLE) ==
	       default_text.DefaultCastAs(LogicalType::DOUBLE);
}

DuckLakeTransactionState::DuckLakeTransactionState(DatabaseInstance &db, bool require_commit_message,
                                                   DuckLakeNameMapSet &new_name_maps, string data_path,
                                                   string separator)
    : db(db), require_commit_message(require_commit_message), new_name_maps(new_name_maps),
      data_path(std::move(data_path)), separator(std::move(separator)) {
}

void DuckLakeTransactionState::EnsureCommitInfoProvided(bool required, const DuckLakeSnapshotCommit &commit_info) {
	if (!required || commit_info.is_commit_info_set) {
		return;
	}
	throw InvalidConfigurationException(
	    "Commit Information for the snapshot is required but has not been provided. \n * Provide the information "
	    "with \"CALL ducklake.set_commit_message('author_name', 'commit_message'); \n * Set the required commit "
	    "message to false with \"CALL ducklake.set_option('require_commit_message', False)\" '\"");
}

DuckLakeTransactionState::~DuckLakeTransactionState() {
}

void DuckLakeTransactionState::CleanupFiles() {
	if (files_owned_by_client) {
		// the client that wrote the files removes them, also when the commit was passed on to another server
		return;
	}
	// remove any files that were written
	local_changes.CleanupFiles(db);
	RemoveMergedFiles();
}

void DuckLakeTransactionState::AddDataChanges(TransactionChangeInformation &changes,
                                              optional_ptr<const DuckLakeCommitState> commit_state) const {
	changes.tables_deleted_from = tables_deleted_from;
	changes.tables_delete_attempted = tables_delete_attempted;
	for (auto &entry : local_changes.Changes()) {
		auto table_id = commit_state ? commit_state->GetTableId(entry.first) : entry.first;
		if (IsTransactionLocal(table_id)) {
			// reported once the commit gives the table its id
			continue;
		}
		DuckLakeTransaction::AddTableChanges(table_id, entry.second, changes);
	}
}

bool DuckLakeTransactionState::SchemaChangesMade() const {
	return !new_tables.empty() || !dropped_tables.empty() || new_schemas || !dropped_schemas.empty() ||
	       !dropped_views.empty() || !renamed_views.empty() || !new_scalar_macros.empty() ||
	       !new_table_macros.empty() || !dropped_scalar_macros.empty() || !dropped_table_macros.empty();
}

bool DuckLakeTransactionState::InlinedTableFlushed(const Identifier &table_name) const {
	return std::any_of(flushed_inlined_tables.begin(), flushed_inlined_tables.end(),
	                   [&](const FlushedInlinedTableInfo &flushed_table) {
		                   return flushed_table.inlined_table.table_name == table_name;
	                   });
}

void DuckLakeTransactionState::ThrowNameConflict(const string &name, const char *action, const char *conflict_action) {
	throw TransactionException("Transaction conflict - attempting to %s with name %s"
	                           " - but another transaction has %s",
	                           action, name, conflict_action);
}

namespace {

//! The text of a rule: what a commit attempted on an entry and what another transaction did to it
template <class T>
string ConflictText(T index, const char *action, const char *conflict_action) {
	return StringUtil::Format("attempting to %s with index \"%d\" - but another transaction has %s", action,
	                          index.index, conflict_action);
}

template <class T>
[[noreturn]] void ThrowConflict(T index, const char *action, const char *conflict_action) {
	throw TransactionException("Transaction conflict - %s", ConflictText(index, action, conflict_action));
}

template <class T, class MAP>
void ConflictCheck(T index, const MAP &conflict_map, const char *action, const char *conflict_action) {
	if (conflict_map.find(index) != conflict_map.end()) {
		ThrowConflict(index, action, conflict_action);
	}
}

//! The entries other transactions changed in a way that conflicts with an action on them
template <class T>
struct ConflictingChange {
	const set<T> &entries;
	const char *conflict_action;
};

//! Checks each index against the changes in their order
template <class T>
void ConflictCheck(const set<T> &indexes, const char *action, std::initializer_list<ConflictingChange<T>> conflicts) {
	for (auto &index : indexes) {
		for (auto &conflict : conflicts) {
			ConflictCheck(index, conflict.entries, action, conflict.conflict_action);
		}
	}
}

//! A rule of a commit: a change it made to a table conflicts with a change others made to that table
struct TableRule {
	set<TableIndex> SnapshotChangeInformation::*other_tables;
	const char *action;
	const char *conflict_action;
	//! The change of the others as a change list spells it
	const char *other_change;
	//! Whether both sides can stay, the rows of the commit and the change of the others
	bool takes_both;
};

//! The rules for a table the commit inserted into, in the order they are checked
constexpr TableRule INSERT_RULES[] = {
    {&SnapshotChangeInformation::dropped_tables, "insert into table", "dropped it", "dropped_table", false},
    {&SnapshotChangeInformation::altered_tables, "insert into table", "altered it", "altered_table", true},
    {&SnapshotChangeInformation::tables_deleted_from, "insert into table", "deleted from it", "deleted_from_table",
     true},
    {&SnapshotChangeInformation::tables_deleted_inlined, "insert into table", "deleted inlined data from it",
     "inlined_delete", true}};

//! The rules for a table the commit deleted from
constexpr TableRule DELETE_RULES[] = {
    {&SnapshotChangeInformation::dropped_tables, "delete from table", "dropped it", "dropped_table", false},
    {&SnapshotChangeInformation::altered_tables, "delete from table", "altered it", "altered_table", true},
    {&SnapshotChangeInformation::inserted_tables, "delete from table", "inserted into it", "inserted_into_table", true},
    {&SnapshotChangeInformation::tables_inserted_inlined, "delete from table", "inserted into it", "inlined_insert",
     true}};

//! The rules for a table the commit tried to delete from
constexpr TableRule DELETE_ATTEMPT_RULES[] = {
    {&SnapshotChangeInformation::inserted_tables, "delete from table", "inserted into it", "inserted_into_table", true},
    {&SnapshotChangeInformation::tables_inserted_inlined, "delete from table", "inserted into it", "inlined_insert",
     true}};

//! Checks each table against the rules of an array in their order
template <idx_t RULE_COUNT>
void ConflictCheck(const set<TableIndex> &tables, const TableRule (&rules)[RULE_COUNT],
                   const SnapshotChangeInformation &other_changes) {
	for (auto &table_id : tables) {
		for (auto &rule : rules) {
			ConflictCheck(table_id, other_changes.*rule.other_tables, rule.action, rule.conflict_action);
		}
	}
}

//! A rule that holds for a table a commit changed
struct TableConflict {
	TableIndex table_id;
	reference<const TableRule> rule;
	//! The place of the rule among the rules of the three arrays
	idx_t rule_order;
	//! The change of the commit as a change list spells it
	const char *change;
};

//! Adds the rules of an array that hold for the tables a commit changed in one way
template <idx_t RULE_COUNT>
void CollectTableConflicts(const set<TableIndex> &tables, const char *change, const TableRule (&rules)[RULE_COUNT],
                           const SnapshotChangeInformation &other_changes, idx_t &rule_order,
                           vector<TableConflict> &conflicts) {
	for (auto &rule : rules) {
		auto &other_tables = other_changes.*rule.other_tables;
		for (auto &table_id : tables) {
			if (other_tables.find(table_id) != other_tables.end()) {
				conflicts.push_back(TableConflict {table_id, rule, rule_order, change});
			}
		}
		rule_order++;
	}
}

//! Every rule of the three arrays that holds between what a commit and what others changed, none is thrown
vector<TableConflict> CollectTableConflicts(const TransactionChangeInformation &changes,
                                            const SnapshotChangeInformation &other_changes) {
	vector<TableConflict> conflicts;
	idx_t rule_order = 0;
	CollectTableConflicts(changes.tables_inserted_into, "inserted_into_table", INSERT_RULES, other_changes, rule_order,
	                      conflicts);
	CollectTableConflicts(changes.tables_deleted_from, "deleted_from_table", DELETE_RULES, other_changes, rule_order,
	                      conflicts);
	CollectTableConflicts(changes.tables_delete_attempted, "delete_attempted_on_table", DELETE_ATTEMPT_RULES,
	                      other_changes, rule_order, conflicts);
	return conflicts;
}

//! The changes of a commit without the three sets a merge lists by table, its inlined inserts stay
TransactionChangeInformation WithoutTableRules(TransactionChangeInformation changes) {
	changes.tables_inserted_into.clear();
	changes.tables_deleted_from.clear();
	changes.tables_delete_attempted.clear();
	return changes;
}

//! The changes of a commit without its inserts, deletes and attempted deletes of rows of the given tables
TransactionChangeInformation WithoutRowChanges(TransactionChangeInformation changes, const set<TableIndex> &tables) {
	for (auto &table_id : tables) {
		changes.tables_inserted_into.erase(table_id);
		changes.tables_deleted_from.erase(table_id);
		changes.tables_delete_attempted.erase(table_id);
	}
	return changes;
}

[[noreturn]] void ThrowPickConflict(const DuckLakePickedCommit &commit, const string &conflict_action) {
	throw TransactionException("Transaction conflict - attempting to %s snapshot %d of branch %s"
	                           " - but another transaction has %s",
	                           commit.Operation(), commit.snapshot.snapshot_id, commit.branch_name, conflict_action);
}

void NameConflictCheck(const string &name, const case_insensitive_set_t &conflict_set, const char *action,
                       const char *conflict_action) {
	if (conflict_set.find(name) == conflict_set.end()) {
		return;
	}
	DuckLakeTransactionState::ThrowNameConflict(name, action, conflict_action);
}

optional_ptr<const string> FindDroppedAncestor(const case_insensitive_set_t &dropped_keys, const string &schema_key) {
	idx_t pos = 0;
	while (pos < schema_key.size()) {
		DuckLakeUtil::ParseQuotedValue(schema_key, pos);
		auto entry = dropped_keys.find(schema_key.substr(0, pos));
		if (entry != dropped_keys.end()) {
			return &*entry;
		}
		if (pos < schema_key.size()) {
			D_ASSERT(schema_key[pos] == '.');
			pos++;
		}
	}
	return nullptr;
}

void SchemaSubtreeConflictCheck(const case_insensitive_set_t &dropped_keys, const string &schema_key,
                                const char *conflict_action) {
	auto dropped_key = FindDroppedAncestor(dropped_keys, schema_key);
	if (dropped_key) {
		throw TransactionException("Transaction conflict - attempting to drop schema with name %s"
		                           " - but another transaction has %s",
		                           *dropped_key, conflict_action);
	}
}

template <class MAP>
void SchemaSubtreeConflictCheck(const case_insensitive_set_t &dropped_keys, const MAP &conflict_map,
                                const char *conflict_action) {
	for (auto &entry : conflict_map) {
		SchemaSubtreeConflictCheck(dropped_keys, entry.first, conflict_action);
	}
}

string GetCatalogType(CatalogType type) {
	switch (type) {
	case CatalogType::TABLE_ENTRY:
		return "table";
	case CatalogType::VIEW_ENTRY:
		return "view";
	case CatalogType::MACRO_ENTRY:
		return "scalar";
	case CatalogType::TABLE_MACRO_ENTRY:
		return "table";
	default:
		throw InternalException("Can't handle catalog type in GetCatalogType()");
	}
}

void ConflictCheck(const case_insensitive_map_t<reference_set_t<CatalogEntry>> &created_changes,
                   const set<SchemaIndex> &dropped_schemas,
                   const case_insensitive_map_t<identifier_map_t<string>> &other_created_changes) {
	for (auto &entry : created_changes) {
		auto &schema_name = entry.first;
		auto &created_entry = entry.second;
		for (auto &catalog_ref : created_entry) {
			auto &catalog_entry = catalog_ref.get();
			auto &schema = catalog_entry.ParentSchema().Cast<DuckLakeSchemaEntry>();
			auto entry_type = GetCatalogType(catalog_entry.type);
			string action =
			    StringUtil::Format("create %s %s in schema %s", entry_type, catalog_entry.name, schema_name);
			ConflictCheck(schema.GetSchemaId(), dropped_schemas, action.c_str(), "dropped this schema");

			auto tbl_entry = other_created_changes.find(schema_name);
			if (tbl_entry != other_created_changes.end()) {
				auto &other_created_tables = tbl_entry->second;
				auto sub_entry = other_created_tables.find(catalog_entry.name);
				if (sub_entry != other_created_tables.end()) {
					// a table with this name in this schema was already created
					throw TransactionException("Transaction conflict - attempting to create %s %s in schema %s "
					                           "- but this %s has been created by another transaction already",
					                           entry_type, catalog_entry.name, schema_name, sub_entry->second);
				}
			}
		}
	}
}

} // namespace

void DuckLakeTransactionState::ThrowIndexConflict(idx_t index, const char *action, const char *conflict_action) {
	ThrowConflict(TableIndex(index), action, conflict_action);
}

//! The renamed and dropped tables or views that other transactions renamed since the snapshot
static set<TableIndex> GetRenamedAfterSnapshot(const string &kind, const set<TableIndex> &renamed,
                                               const set<TableIndex> &dropped, const DuckLakeCommitContext &context) {
	// the snapshot changes record a rename only by its new name, so renamed and dropped entries look it up
	auto ids = renamed;
	ids.insert(dropped.begin(), dropped.end());
	set<TableIndex> renamed_by_others;
	if (!ids.empty()) {
		auto query_result = context.conflict_query_executor(DuckLakeMetadataManager::GetRenamedAfterSnapshotSql(
		    "ducklake_" + kind, kind + "_id", ids, context.SupportsRowVisibility(), context.commit_chain.BranchId()));
		query_result->ThrowIfError("Failed to commit DuckLake transaction - failed to get renamed tables and views "
		                           "for conflict resolution:");
		for (auto &row : *query_result) {
			renamed_by_others.insert(TableIndex(row.GetValue<idx_t>(0)));
		}
	}
	return renamed_by_others;
}

void DuckLakeTransactionState::CheckSchemaConflicts(const TransactionChangeInformation &changes,
                                                    const SnapshotChangeInformation &other_changes) {
	// check if we are dropping the same schema as another transaction
	case_insensitive_set_t dropped_keys;
	for (auto &entry : changes.dropped_schemas) {
		ConflictCheck(entry.first, other_changes.dropped_schemas, "drop schema", "dropped it already");
		dropped_keys.insert(entry.second.get().PathKey());
	}
	if (!dropped_keys.empty()) {
		for (auto &schema_key : other_changes.created_schemas) {
			SchemaSubtreeConflictCheck(dropped_keys, schema_key, "created a schema inside this schema");
		}
		SchemaSubtreeConflictCheck(dropped_keys, other_changes.created_tables, "created an entry in this schema");
		SchemaSubtreeConflictCheck(dropped_keys, other_changes.created_scalar_macros,
		                           "created an entry in this schema");
		SchemaSubtreeConflictCheck(dropped_keys, other_changes.created_table_macros, "created an entry in this schema");
	}
	// check if we are creating the same schema as another transaction
	for (auto &created_schema : changes.created_schemas) {
		NameConflictCheck(created_schema.first, other_changes.created_schemas, "create schema",
		                  "created a schema with this name already");
		for (auto parent = created_schema.second.get().ParentDuckLakeSchema(); parent;
		     parent = parent->ParentDuckLakeSchema()) {
			if (other_changes.dropped_schemas.find(parent->GetSchemaId()) == other_changes.dropped_schemas.end()) {
				continue;
			}
			throw TransactionException("Transaction conflict - attempting to create schema with name %s"
			                           " - but another transaction has dropped one of its parent schemas %s",
			                           created_schema.first, parent->PathKey());
		}
	}
	// check if we are creating the same macro as another transaction
	ConflictCheck(changes.created_table_macros, other_changes.dropped_schemas, other_changes.created_table_macros);
	ConflictCheck(changes.created_scalar_macros, other_changes.dropped_schemas, other_changes.created_scalar_macros);
	ConflictCheck(changes.created_tables, other_changes.dropped_schemas, other_changes.created_tables);
}

void DuckLakeTransactionState::CheckRenameConflicts(const string &kind, const set<TableIndex> &renamed,
                                                    const set<TableIndex> &dropped,
                                                    const set<TableIndex> &dropped_by_others,
                                                    const set<TableIndex> &altered_by_others,
                                                    const set<TableIndex> &renamed_by_others) {
	auto rename_action = "rename " + kind;
	auto drop_action = "drop " + kind;
	ConflictCheck(
	    renamed, rename_action.c_str(),
	    {{dropped_by_others, "dropped it"}, {altered_by_others, "altered it"}, {renamed_by_others, "renamed it"}});
	ConflictCheck(dropped, drop_action.c_str(), {{renamed_by_others, "renamed it"}});
}

void DuckLakeTransactionState::CheckChangeConflicts(const TransactionChangeInformation &changes,
                                                    const SnapshotChangeInformation &other_changes,
                                                    const DuckLakeConflictChecks &checks) {
	// check if we are dropping the same table, view or macro as another transaction
	ConflictCheck(changes.dropped_tables, "drop table", {{other_changes.dropped_tables, "dropped it already"}});
	ConflictCheck(changes.dropped_views, "drop view", {{other_changes.dropped_views, "dropped it already"}});
	ConflictCheck(changes.dropped_scalar_macros, "drop macro",
	              {{other_changes.dropped_scalar_macros, "dropped it already"}});
	ConflictCheck(changes.dropped_table_macros, "drop macro",
	              {{other_changes.dropped_table_macros, "dropped it already"}});
	checks.schemas();
	for (auto inserted_tables : {&changes.tables_inserted_into, &changes.tables_inserted_inlined}) {
		ConflictCheck(*inserted_tables, INSERT_RULES, other_changes);
	}
	ConflictCheck(changes.tables_deleted_from, DELETE_RULES, other_changes);
	// a delete that matched no rows must still conflict with concurrent inserts to the same table
	ConflictCheck(changes.tables_delete_attempted, DELETE_ATTEMPT_RULES, other_changes);
	checks.files();
	for (auto &table_id : changes.tables_deleted_inlined) {
		ConflictCheck(table_id, other_changes.dropped_tables, "delete from table", "dropped it");
		ConflictCheck(table_id, other_changes.altered_tables, "delete from table", "altered it");
		bool deleted_rows =
		    checks.tables_deleted_inlined_rows.find(table_id) != checks.tables_deleted_inlined_rows.end();
		if (deleted_rows) {
			ConflictCheck(table_id, other_changes.tables_deleted_inlined, "delete from table", "deleted from it");
		}
		if (deleted_rows || checks.flush_meets_every_inlined_delete) {
			ConflictCheck(table_id, other_changes.tables_flushed_inlined, "delete from table",
			              "flushed the inlined data");
		}
		ConflictCheck(table_id, other_changes.inserted_tables, "delete from table", "inserted into it");
		ConflictCheck(table_id, other_changes.tables_inserted_inlined, "delete from table", "inserted into it");
	}
	for (auto &table_id : changes.tables_flushed_inlined) {
		ConflictCheck(table_id, other_changes.dropped_tables, "flush inline data", "dropped it");
		if (checks.flush_meets_inlined_writers) {
			ConflictCheck(table_id, other_changes.tables_deleted_inlined, "flush inline data", "deleted from it");
			ConflictCheck(table_id, other_changes.tables_flushed_inlined, "flush inline data", "flushed it");
		}
	}
	for (auto &table_id : changes.tables_merge_adjacent) {
		ConflictCheck(table_id, other_changes.dropped_tables, "compact table", "dropped it");
		if (checks.branches_read_merged_files && !other_changes.created_branches.empty()) {
			// a merge removes the rows of its sources, which a branch created since it planned can read
			ThrowConflict(table_id, "compact table", "created a branch");
		}
	}
	ConflictCheck(changes.tables_rewrite_delete, "compact table", {{other_changes.dropped_tables, "dropped it"}});
	ConflictCheck(changes.altered_tables, "alter table",
	              {{other_changes.dropped_tables, "dropped it"}, {other_changes.altered_tables, "altered it"}});
	// the rows checked for NULL values do not include rows inserted by others since the snapshot
	ConflictCheck(changes.tables_set_not_null, "set not null on table",
	              {{other_changes.inserted_tables, "inserted into it"},
	               {other_changes.tables_inserted_inlined, "inserted into it"}});
	ConflictCheck(changes.altered_views, "alter view",
	              {{other_changes.dropped_views, "dropped it"}, {other_changes.altered_views, "altered it"}});
	checks.renames();
	for (auto &name : changes.created_snapshot_tags) {
		NameConflictCheck(name, other_changes.created_snapshot_tags, "create tag",
		                  "created a tag with this name already");
		NameConflictCheck(name, other_changes.dropped_snapshot_tags, "create tag", "dropped a tag with this name");
	}
	for (auto &name : changes.dropped_snapshot_tags) {
		NameConflictCheck(name, other_changes.dropped_snapshot_tags, "drop tag", "dropped it already");
		// only a backend that reads the latest metadata validates a drop against a tag of the window
		NameConflictCheck(name, other_changes.created_snapshot_tags, "drop tag", "created a tag with this name");
	}
}

void DuckLakeTransactionState::CheckForConflicts(const TransactionChangeInformation &changes,
                                                 const SnapshotChangeInformation &other_changes,
                                                 const DuckLakeCommitContext &context) const {
	for (auto &commit : picked_commits) {
		for (auto &reverted_id : other_changes.reverted_snapshots) {
			// a revert of a revert brings back what that one had undone
			if (commit.standing_reverts.find(reverted_id) != commit.standing_reverts.end()) {
				ThrowPickConflict(commit, StringUtil::Format("reverted snapshot %d", reverted_id));
			}
		}
	}
	DuckLakeConflictChecks checks;
	checks.schemas = [&]() {
		CheckSchemaConflicts(changes, other_changes);
	};
	checks.files = [&]() {
		CheckFileConflicts(changes, other_changes, context);
	};
	checks.renames = [&]() {
		CheckRenameConflicts("table", renamed_tables, changes.dropped_tables, other_changes.dropped_tables,
		                     other_changes.altered_tables,
		                     GetRenamedAfterSnapshot("table", renamed_tables, changes.dropped_tables, context));
		CheckRenameConflicts("view", renamed_views, changes.dropped_views, other_changes.dropped_views,
		                     other_changes.altered_views,
		                     GetRenamedAfterSnapshot("view", renamed_views, changes.dropped_views, context));
	};
	// inlined deletes of data file rows conflict per file in CheckFileConflicts
	for (auto &entry : local_changes.Changes()) {
		if (!entry.second.new_inlined_data_deletes.empty()) {
			checks.tables_deleted_inlined_rows.insert(entry.first);
		}
	}
	CheckChangeConflicts(changes, other_changes, checks);
}

// the filter of a catalog before 2.0 alone lists the tagged snapshots, and tags need a 2.0 catalog
// LCOV_EXCL_START
string DuckLakeTransactionState::TaggedSnapshotIdList(const case_insensitive_map_t<DuckLakeSnapshotTagInfo> &tags) {
	vector<string> snapshot_ids;
	for (auto &tag : tags) {
		snapshot_ids.push_back(to_string(tag.second.snapshot_id));
	}
	return StringUtil::Join(snapshot_ids, ", ");
}
// LCOV_EXCL_STOP

set<pair<idx_t, idx_t>>
DuckLakeTransactionState::ExistingSnapshots(const std::function<unique_ptr<QueryResult>(string)> &executor,
                                            const vector<pair<idx_t, idx_t>> &targets,
                                            const vector<string> &stretches) {
	vector<string> filters;
	for (auto &target : targets) {
		filters.push_back(StringUtil::Format("(branch_id = %llu AND snapshot_id = %llu)", target.first, target.second));
	}
	filters.insert(filters.end(), stretches.begin(), stretches.end());
	auto result =
	    executor(StringUtil::Format("SELECT snapshot_id, branch_id FROM {METADATA_CATALOG}.ducklake_snapshot WHERE %s",
	                                StringUtil::Join(filters, " OR ")));
	set<pair<idx_t, idx_t>> existing;
	for (auto &row : *result) {
		existing.emplace(row.GetValue<idx_t>(1), row.GetValue<idx_t>(0));
	}
	return existing;
}

void DuckLakeTransactionState::CheckTaggedSnapshotsExist(const DuckLakeCommitContext &context) const {
	if (new_snapshot_tags.empty()) {
		return;
	}
	// a tag names a snapshot of a branch, other branches hold the same ids from 2.0 on
	set<pair<idx_t, idx_t>> existing;
	if (context.SupportsBranching()) {
		vector<pair<idx_t, idx_t>> targets;
		for (auto &tag : new_snapshot_tags) {
			targets.emplace_back(tag.second.snapshot_branch_id, tag.second.snapshot_id);
		}
		existing = ExistingSnapshots(context.conflict_query_executor, targets);
	} else {
		// LCOV_EXCL_START
		auto result = context.conflict_query_executor(
		    StringUtil::Format("SELECT snapshot_id FROM {METADATA_CATALOG}.ducklake_snapshot WHERE snapshot_id IN (%s)",
		                       TaggedSnapshotIdList(new_snapshot_tags)));
		for (auto &row : *result) {
			existing.emplace(idx_t(0), row.GetValue<idx_t>(0));
		}
		// LCOV_EXCL_STOP
	}
	for (auto &tag : new_snapshot_tags) {
		auto target =
		    make_pair(context.SupportsBranching() ? tag.second.snapshot_branch_id : idx_t(0), tag.second.snapshot_id);
		if (existing.find(target) == existing.end()) {
			// a dropped, reset or merged branch answers with its own text ahead of the text of an expiry
			context.verify_commit_chain();
			throw TransactionException("Transaction conflict - attempting to create tag %s for snapshot %d"
			                           " - but another transaction has expired the snapshot",
			                           tag.first, tag.second.snapshot_id);
		}
	}
}

vector<pair<idx_t, idx_t>> DuckLakeTransactionState::PickedSnapshots(const DuckLakePickedCommit &commit) {
	vector<pair<idx_t, idx_t>> snapshots;
	snapshots.emplace_back(commit.snapshot.branch_id, commit.snapshot.snapshot_id);
	if (commit.previous_branch_id.IsValid()) {
		snapshots.emplace_back(commit.previous_branch_id.GetIndex(), commit.snapshot.snapshot_id - 1);
	}
	for (auto &later : commit.range) {
		snapshots.emplace_back(later.snapshot.branch_id, later.snapshot.snapshot_id);
	}
	return snapshots;
}

void DuckLakeTransactionState::AddPickedSnapshots(const DuckLakePickedCommit &commit,
                                                  vector<pair<idx_t, idx_t>> &targets, vector<string> &stretches) {
	if (commit.range.empty()) {
		auto snapshots = PickedSnapshots(commit);
		targets.insert(targets.end(), snapshots.begin(), snapshots.end());
		return;
	}
	// a range reads from the snapshot before its first commit to its last commit over the chain of its branch
	stretches.push_back(StringUtil::Format("(snapshot_id >= %llu AND snapshot_id <= %llu AND (%s))",
	                                       commit.snapshot.snapshot_id - (commit.previous_branch_id.IsValid() ? 1 : 0),
	                                       commit.Last().snapshot.snapshot_id, commit.chain.Predicate("")));
}

void DuckLakeTransactionState::CheckPickedSnapshotRows(const DuckLakePickedCommit &commit,
                                                       const set<pair<idx_t, idx_t>> &existing) {
	// a drop or a merge of its branch removes the row of a commit, behind an expired snapshot its feed is not whole
	for (auto &snapshot : PickedSnapshots(commit)) {
		if (existing.find(snapshot) == existing.end()) {
			bool before = snapshot.second < commit.snapshot.snapshot_id;
			ThrowPickConflict(commit.At(snapshot.second),
			                  before ? "removed the snapshot before it" : "removed the snapshot");
		}
	}
}

void DuckLakeTransactionState::CheckPickedSnapshotsExist(const DuckLakeCommitContext &context) const {
	if (picked_commits.empty()) {
		return;
	}
	vector<pair<idx_t, idx_t>> targets;
	vector<string> stretches;
	for (auto &commit : picked_commits) {
		AddPickedSnapshots(commit, targets, stretches);
	}
	auto existing = ExistingSnapshots(context.conflict_query_executor, targets, stretches);
	for (auto &commit : picked_commits) {
		CheckPickedSnapshotRows(commit, existing);
	}
}

void DuckLakeTransactionState::CheckPickedBranchRow(const vector<DuckLakeBranchInfo> &branches,
                                                    const DuckLakePickedCommit &commit) {
	// the row of a dropped or merged branch is gone, the row of a reset one holds its name no more
	auto branch = DuckLakeBranchChain::FindBranch(branches, commit.chain.BranchId());
	if (!branch || !StringUtil::CIEquals(branch->name, commit.branch_name)) {
		ThrowPickConflict(commit, "dropped, reset or merged the branch");
	}
}

void DuckLakeTransactionState::PrepareBranchChanges(const DuckLakeCommitContext &context,
                                                    const DuckLakeSnapshot &latest_snapshot) {
	branch_merges.clear();
	merged_chains.clear();
	if (new_branches.empty() && dropped_branches.empty() && merged_branches.empty() && rebased_branches.empty()) {
		return;
	}
	// the parent heads are read first, a later commit of a parent forces a retry
	auto parent_heads = ParentHeads(context);
	// every branch change commits a snapshot, so a change these rows miss fails the snapshot insert of the attempt
	auto result = context.conflict_query_executor(DuckLakeMetadataManager::BranchesQuery());
	auto branches = DuckLakeMetadataManager::ReadBranches(*result);
	auto continuing = ContinuingBranches(branches);
	CheckBranchConflicts(branches, continuing);
	CheckBranchForksExist(context);
	parent_records = ParentRecords(branches, parent_heads);
	try {
		branch_merges = ReadBranchMerges(context, branches, latest_snapshot, parent_heads);
	} catch (const std::exception &ex) {
		if (IsMergeRefusal(ErrorData(ex))) {
			// a refusal of the plan rests on rows read behind the listing, a drop or a reset since then is told first
			RecheckBranchConflicts(context);
		}
		throw;
	}
	merged_kept_commits.clear();
	for (auto &merge : branch_merges) {
		merged_chains.emplace(merge.branch.branch_id, DuckLakeBranchChain::Resolve(branches, merge.branch.branch_id));
		for (auto &kept : merge.source.Segments()) {
			if (kept.last_snapshot.IsValid()) {
				merged_kept_commits[kept.branch_id] = kept.last_snapshot.GetIndex();
			}
		}
		if (keeps_merged_branch && !merge.LandsOnCommit()) {
			// the branch a kept one continues from takes a snapshot as for a creation, above those that land
			auto record = *parent_heads[merge.moved_to];
			record.snapshot_id = merge.head + merge.snapshot_offset + 1;
			record.schema_version = MaxValue(record.schema_version, merge.schema_version + merge.schema_version_offset);
			parent_records.emplace(merge.moved_to, record);
		}
	}
	retired_branches.clear();
	deleted_branches.clear();
	for (auto &branch : branches) {
		auto branch_id = branch.branch_id;
		bool reset = ResetsBranch(branch_id);
		bool dropped = !reset && DuckLakeBranchChain::FindBranch(dropped_branches, branch_id);
		// a row without a name behind the commit stays for a named branch that continues from it, main always stays
		bool nameless = reset || (branch.name.empty() && branch_id != 0);
		if (dropped || (nameless && continuing.find(branch_id) == continuing.end())) {
			deleted_branches.insert(branch_id);
		} else if (reset) {
			retired_branches.insert(branch_id);
		}
	}
	dropped_branch_keys = DroppedBranchKeys(context, branches, deleted_branches, deleted_branch_holds_snapshot);
	if (!new_branches.empty() || !rebased_branches.empty() || keeps_merged_branch) {
		next_branch_id = AllocateBranchIds(context, branches);
		// the rows of a rebased branch go to a new branch, which takes an id behind the created ones
		auto moved_to = next_branch_id + new_branches.size();
		for (auto &merge : branch_merges) {
			if (merge.rebase) {
				merge.moved_to = moved_to++;
			}
		}
	}
}

bool DuckLakeTransactionState::ResetsBranch(idx_t branch_id) const {
	return reset_branch_heads.find(branch_id) != reset_branch_heads.end();
}

bool DuckLakeTransactionState::MergesKeptCommits(const vector<DuckLakeBranchInfo> &branches,
                                                 const DuckLakeBranchInfo &branch) const {
	auto below = branch.branch_id;
	auto parent = DuckLakeBranchChain::FindBranch(branches, branch.parent_id.GetIndex());
	for (idx_t step = 0; step < branches.size(); step++) {
		if (!parent || parent->branch_id == 0 || !parent->name.empty()) {
			break;
		}
		for (auto &other : branches) {
			// a branch that reads the row besides the merged one keeps the row where it is
			if (other.parent_id.IsValid() && other.parent_id.GetIndex() == parent->branch_id &&
			    other.branch_id != below && other.branch_id != parent->branch_id) {
				return false;
			}
		}
		below = parent->branch_id;
		parent = DuckLakeBranchChain::FindBranch(branches, parent->parent_id.GetIndex());
	}
	// a branch this transaction resets or drops holds no name behind its commit
	return parent && !DuckLakeBranchChain::FindBranch(dropped_branches, parent->branch_id);
}

bool DuckLakeTransactionState::ResetsBranch(const string &name) const {
	auto dropped = DuckLakeBranchChain::FindBranch(dropped_branches, name);
	return dropped && ResetsBranch(dropped->branch_id);
}

map<idx_t, optional_ptr<const DuckLakeBranchInfo>>
DuckLakeTransactionState::ContinuingBranches(const vector<DuckLakeBranchInfo> &branches) const {
	map<idx_t, optional_ptr<const DuckLakeBranchInfo>> continuing;
	// the parents of a named branch are walked while they hold no name behind the commit, a reset takes the name
	auto walk = [&](const DuckLakeBranchInfo &branch) {
		auto parent_id = branch.parent_id;
		for (idx_t step = 0; step < branches.size(); step++) {
			// a row that names itself as its parent is no other branch
			if (!parent_id.IsValid() || parent_id.GetIndex() == branch.branch_id) {
				break;
			}
			continuing.emplace(parent_id.GetIndex(), &branch);
			auto parent = DuckLakeBranchChain::FindBranch(branches, parent_id.GetIndex());
			if (!parent || (!parent->name.empty() && !ResetsBranch(parent->branch_id))) {
				break;
			}
			parent_id = parent->parent_id;
		}
	};
	for (auto &branch : branches) {
		// a row this commit drops or resets is no named branch behind it
		if (!branch.name.empty() && !DuckLakeBranchChain::FindBranch(dropped_branches, branch.branch_id)) {
			// a merged branch is walked from the branch it lands on, no row below it stays for it
			auto merged = DuckLakeBranchChain::FindBranch(merged_branches, branch.branch_id);
			walk(merged ? *merged : branch);
		}
	}
	for (auto &branch : new_branches) {
		walk(branch);
	}
	return continuing;
}

optional_ptr<const DuckLakeBranchInfo>
DuckLakeTransactionState::FindContinuingBranch(const vector<DuckLakeBranchInfo> &branches, idx_t branch_id) const {
	auto continuing = ContinuingBranches(branches);
	auto entry = continuing.find(branch_id);
	if (entry == continuing.end()) {
		return nullptr;
	}
	return entry->second;
}

void DuckLakeTransactionState::CheckResetBranchRow(const vector<DuckLakeBranchInfo> &branches,
                                                   const DuckLakeBranchInfo &branch) {
	auto committed = DuckLakeBranchChain::FindBranch(branches, branch.branch_id);
	if (!committed) {
		ThrowNameConflict(branch.name, "reset branch", "dropped it already");
	}
	if (!StringUtil::CIEquals(committed->name, branch.name)) {
		ThrowNameConflict(branch.name, "reset branch", "reset it already");
	}
}

void DuckLakeTransactionState::CheckMergedBranchRow(const vector<DuckLakeBranchInfo> &branches,
                                                    const DuckLakeBranchInfo &branch, bool rebase, bool parent_named) {
	auto action = rebase ? "rebase branch" : "merge branch";
	auto committed = DuckLakeBranchChain::FindBranch(branches, branch.branch_id);
	if (!committed) {
		ThrowNameConflict(branch.name, action, "dropped, merged, rebased or reset it already");
	}
	if (!StringUtil::CIEquals(committed->name, branch.name)) {
		// a reset took the name from the row, which stays for a branch that continues from it
		ThrowNameConflict(branch.name, action, "reset it already");
	}
	if (!parent_named) {
		// the call of a rebase and the call of a merge that listed no named branch to land on leave that branch out
		return;
	}
	auto parent_id = branch.parent_id.GetIndex();
	auto parent = DuckLakeBranchChain::FindBranch(branches, parent_id);
	if (parent_id != 0 && (!parent || parent->name.empty())) {
		// the merge ends when the branch it lands on is gone or lost its name
		ThrowNameConflict(branch.name, action, "removed the branch it continues from");
	}
}

bool DuckLakeTransactionState::IsMergeRefusal(const ErrorData &error) {
	auto type = error.Type();
	return type == ExceptionType::INVALID_INPUT || type == ExceptionType::NOT_IMPLEMENTED ||
	       type == ExceptionType::TRANSACTION;
}

void DuckLakeTransactionState::CheckBranchConflicts(
    const vector<DuckLakeBranchInfo> &branches,
    const map<idx_t, optional_ptr<const DuckLakeBranchInfo>> &continuing) const {
	for (auto &branch : dropped_branches) {
		if (ResetsBranch(branch.branch_id)) {
			// a reset retires the row for a named branch that continues from it
			CheckResetBranchRow(branches, branch);
			continue;
		}
		auto committed = DuckLakeBranchChain::FindBranch(branches, branch.branch_id);
		if (!committed) {
			ThrowNameConflict(branch.name, "drop branch", "dropped it already");
		}
		// a named branch that continues from the row ends a drop
		if (continuing.find(branch.branch_id) != continuing.end()) {
			ThrowNameConflict(branch.name, "drop branch", "created a branch that continues from it");
		}
		if (!StringUtil::CIEquals(committed->name, branch.name)) {
			// a row without its name that no named branch continues from is what a drop of the name left
			ThrowNameConflict(branch.name, "drop branch", "dropped it already");
		}
	}
	auto check_replayed = [&](const DuckLakeBranchInfo &branch, bool rebase) {
		CheckMergedBranchRow(branches, branch, rebase);
		if (continuing.find(branch.branch_id) != continuing.end()) {
			ThrowNameConflict(branch.name, rebase ? "rebase branch" : "merge branch",
			                  "created a branch that continues from it");
		}
	};
	for (auto &branch : merged_branches) {
		check_replayed(branch, false);
	}
	for (auto &branch : rebased_branches) {
		check_replayed(branch, true);
	}
	for (auto &branch : new_branches) {
		if (DuckLakeBranchChain::FindBranch(branches, branch.name, dropped_branches)) {
			ThrowNameConflict(branch.name, "create branch", "created a branch with this name already");
		}
		auto parent_id = branch.parent_id.GetIndex();
		// the new row of a reset is left to the checks of the reset
		if (parent_id == 0 || ResetsBranch(branch.name)) {
			continue;
		}
		// the creation ends when its parent is gone or lost the name it held at the call
		auto parent = DuckLakeBranchChain::FindBranch(branches, parent_id);
		if (!parent || (parent->name.empty() && branch.parent_named)) {
			ThrowNameConflict(branch.name, "create branch", "removed the branch it continues from");
		}
	}
}

bool DuckLakeTransactionState::IsSevereError(const ErrorData &error) {
	auto type = error.Type();
	return type == ExceptionType::INTERNAL || type == ExceptionType::INTERRUPT ||
	       type == ExceptionType::OUT_OF_MEMORY || Exception::InvalidatesDatabase(type);
}

bool DuckLakeTransactionState::TryListBranches(const std::function<unique_ptr<QueryResult>(string)> &executor,
                                               vector<DuckLakeBranchInfo> &branches) {
	try {
		auto result = executor(DuckLakeMetadataManager::BranchesQuery());
		// an executor returns its error or throws it
		result->ThrowIfError("Failed to get branches from DuckLake: ");
		branches = DuckLakeMetadataManager::ReadBranches(*result);
		return true;
	} catch (const std::exception &ex) {
		// a severe error of the second listing is thrown, any other keeps the error in front of it
		if (IsSevereError(ErrorData(ex))) {
			throw;
		}
		return false;
	}
}

void DuckLakeTransactionState::RecheckBranchConflicts(const DuckLakeCommitContext &context) const {
	vector<DuckLakeBranchInfo> branches;
	if (TryListBranches(context.conflict_query_executor, branches)) {
		CheckBranchConflicts(branches, ContinuingBranches(branches));
	}
}

vector<DuckLakeBranchMerge> DuckLakeTransactionState::ReadBranchMerges(
    const DuckLakeCommitContext &context, const vector<DuckLakeBranchInfo> &branches, const DuckLakeSnapshot &main_head,
    const map<idx_t, unique_ptr<DuckLakeSnapshot>> &parent_heads) const {
	vector<DuckLakeBranchMerge> merges;
	auto read_merge = [&](const DuckLakeBranchInfo &replayed, bool rebase) {
		auto &branch = *DuckLakeBranchChain::FindBranch(branches, replayed.branch_id);
		if (branch.parent_id.GetIndex() != 0 && (rebase || !MergesKeptCommits(branches, branch))) {
			throw NotImplementedException("Cannot %s branch \"%s\" yet, it continues from the commits a reset kept "
			                              "and not from main",
			                              DuckLakeBranchMerge::Verb(rebase), branch.name);
		}
		auto merge = DuckLakeMetadataManager::NewBranchMerge(branches, branch);
		auto result = context.conflict_query_executor(DuckLakeMetadataManager::BranchHeadQuery(merge.source));
		result->ThrowIfError("Failed to read the newest snapshot of a merged branch from DuckLake: ");
		DuckLakeMetadataManager::ReadBranchHead(merge, *result);
		merge.rebase = rebase;
		auto call = merge_calls.find(branch.branch_id);
		if (call != merge_calls.end()) {
			if (merge.head != call->second.head) {
				throw TransactionException(
				    "Transaction conflict - attempting to merge branch \"%s\" with answers - but "
				    "the branch has committed since the call, its newest snapshot was %d and is "
				    "%d. Run the dry run again, in a new transaction",
				    merge.branch.name, call->second.head, merge.head);
			}
			// every attempt plans with the answers the call applied
			merge.answers = call->second.answers;
			merge.commit_attempt = true;
		}
		auto target_head = main_head;
		auto parent_id = merge.branch.parent_id.GetIndex();
		if (parent_id != 0) {
			// a merge into a branch other than main is planned at the head the attempt read of that branch
			auto parent_head = parent_heads.find(parent_id);
			if (parent_head == parent_heads.end() || !parent_head->second) {
				ThrowMergeForkMissing(merge);
			}
			target_head = *parent_head->second;
		}
		// the plan reads the deletion tables alone
		PlanBranchMerge(
		    merge, target_head, [&]() { return context.list_inlined_tables({}); }, context.conflict_query_executor);
		ThrowMergeConflict(merge);
		merges.push_back(std::move(merge));
	};
	for (auto &merged : merged_branches) {
		read_merge(merged, false);
	}
	for (auto &rebased : rebased_branches) {
		read_merge(rebased, true);
	}
	return merges;
}

idx_t DuckLakeTransactionState::MergedSnapshotCount() const {
	idx_t count = 0;
	for (auto &merge : branch_merges) {
		if (!merge.LandsOnCommit()) {
			// the snapshots land on another branch, the snapshot of the commit follows none of them
			continue;
		}
		count += merge.head - merge.branch.parent_branch_snapshot.GetIndex();
	}
	return count;
}

vector<DuckLakeMergedDeleteFile>
DuckLakeTransactionState::ReadMergedDeleteFiles(const DuckLakeBranchMerge &merge,
                                                const std::function<bool(TableIndex)> &deletion_table_exists,
                                                const std::function<unique_ptr<QueryResult>(string)> &executor) {
	auto fork = merge.branch.parent_branch_snapshot.GetIndex();
	auto target = merge.branch.parent_id.GetIndex();
	auto result = executor(DuckLakeMetadataManager::MergedDeleteFilesQuery(merge.source, target));
	result->ThrowIfError("Failed to read the delete files of a merged branch from DuckLake: ");
	auto files = DuckLakeMetadataManager::ReadMergedDeleteFiles(*result);
	// the inlined deletions of the target up to the fork are in the delete file the branch wrote on the same data file
	map<TableIndex, set<DataFileIndex>> data_files;
	for (auto &file : files) {
		data_files[file.table_id].insert(file.data_file_id);
	}
	map<idx_t, idx_t> folded_begin_snapshots;
	for (auto &entry : data_files) {
		if (!deletion_table_exists(entry.first)) {
			continue;
		}
		auto deletions =
		    executor(DuckLakeMetadataManager::MergedInlinedDeletionsQuery(entry.first, entry.second, target, fork));
		deletions->ThrowIfError("Failed to read the inlined deletions under a merged branch from DuckLake: ");
		for (auto &row : *deletions) {
			folded_begin_snapshots[row.GetValue<idx_t>(0)] = row.GetValue<idx_t>(1);
		}
	}
	for (auto &file : files) {
		auto folded = folded_begin_snapshots.find(file.data_file_id.index);
		if (folded != folded_begin_snapshots.end()) {
			file.folded_begin_snapshot = folded->second;
		}
	}
	return files;
}

void DuckLakeTransactionState::CheckMergedDeleteFileTables(const DuckLakeBranchMerge &merge,
                                                           const vector<DuckLakeMergedDeleteFile> &files) {
	for (const auto &file : files) {
		if (file.table_id.index == file.data_file_table_id.index) {
			continue;
		}
		throw InvalidInputException("Cannot %s branch \"%s\", its delete file %s is registered for table %d "
		                            "and its data file for table %d",
		                            merge.Verb(), merge.branch.name, file.path, file.table_id.index,
		                            file.data_file_table_id.index);
	}
}

void DuckLakeTransactionState::GetWrittenFiles(vector<string> &result, bool include_added_files) const {
	local_changes.GetWrittenFiles(result, include_added_files);
	lock_guard<mutex> guard(merged_files_lock);
	result.insert(result.end(), merged_files.begin(), merged_files.end());
}

void DuckLakeTransactionState::AddMergedFile(const string &path) {
	lock_guard<mutex> guard(merged_files_lock);
	merged_files.push_back(path);
}

void DuckLakeTransactionState::KeepMergedFiles() {
	lock_guard<mutex> guard(merged_files_lock);
	merged_files.clear();
}

void DuckLakeTransactionState::RemoveMergedFiles() {
	auto &fs = FileSystem::GetFileSystem(db);
	// only the committing thread changes the list, the files stay listed until they are gone
	for (const auto &file_name : merged_files) {
		fs.TryRemoveFile(file_name);
	}
	KeepMergedFiles();
}

void DuckLakeTransactionState::RewriteMergedFiles(const DuckLakeCommitContext &context,
                                                  const DuckLakeSnapshot &commit_snapshot) {
	// an attempt that did not commit planned at the head it read, a file of it that cannot be removed is final
	merge_refused = true;
	RemoveMergedFiles();
	merge_refused = false;
	for (auto &merge : branch_merges) {
		// a file is written again under the options of its table
		PublishMergedTableOptions(merge, context);
		if (merge.snapshot_offset == 0) {
			continue;
		}
		auto fork = merge.branch.parent_branch_snapshot.GetIndex();
		// the paths of a delete file and of its data file are stored against their table
		set<TableIndex> tables;
		for (const auto &file : merge.delete_files) {
			if (file.HoldsSnapshots()) {
				tables.insert(file.table_id);
			}
		}
		for (const auto &file : merge.data_files) {
			tables.insert(file.table_id);
		}
		map<idx_t, string> moved_data_files;
		unordered_map<idx_t, string> table_paths;
		DuckLakeMetadataManager::GetPathsForTables(tables, vector<DuckLakeTableInfo>(), context.get_table_path,
		                                           context.query_metadata, data_path, separator, table_paths);
		// a data file keeps the types it holds, those of its table at the head of the branch tell a narrowed timestamp
		auto head_snapshot = commit_snapshot;
		head_snapshot.snapshot_id = merge.head;
		map<TableIndex, map<idx_t, LogicalType>> column_types;
		for (const auto &file : merge.data_files) {
			if (column_types.find(file.table_id) != column_types.end()) {
				continue;
			}
			auto columns = context.query_metadata_with_snapshot(
			    head_snapshot,
			    DuckLakeMetadataManager::GetTableColumnSchemaSql(file.table_id, context.SupportsRowVisibility(),
			                                                     merged_chains.at(merge.branch.branch_id)));
			columns->ThrowIfError("Failed to read the columns of a table of a merged branch from DuckLake: ");
			auto &table_types = column_types[file.table_id];
			for (auto &row : *columns) {
				table_types.emplace(row.GetValue<idx_t>(0), DuckLakeTypes::FromString(row.GetValue<string>(2)));
			}
		}
		try {
			for (auto &file : merge.data_files) {
				auto committed_file = file;
				committed_file.column_types = column_types[file.table_id];
				committed_file.path = DuckLakeMetadataManager::FromRelativePath(
				    DuckLakePath {file.path, file.path_is_relative}, table_paths[file.table_id.index], separator);
				file.rewritten = context.rewrite_merged_data_file(committed_file, fork, merge.snapshot_offset);
				moved_data_files[file.data_file_id.index] = file.rewritten.file_name;
			}
			for (auto &file : merge.delete_files) {
				if (!file.HoldsSnapshots() && !file.data_file_moved) {
					continue;
				}
				auto committed_file = file;
				auto &table_path = table_paths[file.table_id.index];
				committed_file.path = DuckLakeMetadataManager::FromRelativePath(
				    DuckLakePath {file.path, file.path_is_relative}, table_path, separator);
				auto moved_data_file = moved_data_files.find(file.data_file_id.index);
				committed_file.data_file_path =
				    moved_data_file != moved_data_files.end()
				        ? moved_data_file->second
				        : DuckLakeMetadataManager::FromRelativePath(
				              DuckLakePath {file.data_file_path, file.data_file_path_is_relative}, table_path,
				              separator);
				file.rewritten = context.rewrite_merged_delete_file(committed_file, fork, merge.snapshot_offset);
				if (!file.rewritten.file_name.empty()) {
					continue;
				}
				if (file.replaced_begin_snapshot.IsValid() || file.folded_begin_snapshot.IsValid()) {
					throw InvalidInputException("Cannot %s branch \"%s\", its delete file %s holds no snapshot "
					                            "ids for the deletions %s made on its data file before the fork",
					                            merge.Verb(), merge.branch.name, file.path, merge.Target());
				}
			}
		} catch (...) {
			// what the rewrite of a file finds is final, its text holds a path
			merge_refused = true;
			throw;
		}
	}
}

string DuckLakeTransactionState::MergedDataFilesSql(const DuckLakeBranchMerge &merge,
                                                    const DuckLakeCommitContext &context,
                                                    DuckLakeCommitState &commit_state) const {
	if (merge.snapshot_offset == 0 || merge.data_files.empty()) {
		return {};
	}
	// the path of a data file is stored against its table, a scheduled deletion against the data path
	set<TableIndex> tables;
	for (const auto &file : merge.data_files) {
		tables.insert(file.table_id);
	}
	unordered_map<idx_t, string> table_paths;
	DuckLakeMetadataManager::GetPathsForTables(tables, vector<DuckLakeTableInfo>(), context.get_table_path,
	                                           context.query_metadata, data_path, separator, table_paths);
	vector<DuckLakePath> written_paths;
	vector<DuckLakePath> scheduled_paths;
	vector<idx_t> scheduled_ids;
	for (const auto &file : merge.data_files) {
		auto &table_path = table_paths[file.table_id.index];
		written_paths.push_back(
		    DuckLakeMetadataManager::GetRelativePath(file.rewritten.file_name, table_path, separator));
		auto old_path = DuckLakeMetadataManager::FromRelativePath(DuckLakePath {file.path, file.path_is_relative},
		                                                          table_path, separator);
		scheduled_paths.push_back(DuckLakeMetadataManager::GetRelativePath(old_path, data_path, separator));
		// the row keeps the id of the file, so the old file is scheduled under an id of its own
		scheduled_ids.push_back(commit_state.TakeFileId());
	}
	return DuckLakeMetadataManager::ReplaceMergedDataFilesSql(
	    merge.data_files, written_paths, scheduled_paths, scheduled_ids, merge.branch.parent_branch_snapshot.GetIndex(),
	    merge.snapshot_offset);
}

string DuckLakeTransactionState::MergedDeleteFilesSql(const DuckLakeBranchMerge &merge,
                                                      const DuckLakeCommitContext &context,
                                                      DuckLakeCommitState &commit_state) {
	if (merge.rebase && merge.snapshot_offset == 0) {
		// a rebase that moves no snapshot writes no file again and leaves the delete files of main alone
		return {};
	}
	auto fork = merge.branch.parent_branch_snapshot.GetIndex();
	auto target = merge.branch.parent_id.GetIndex();
	// a merge above commits of the target read the files with its plan, their successors are written by now
	auto files = merge.snapshot_offset > 0 ? merge.delete_files
	                                       : ReadMergedDeleteFiles(merge, context.inlined_file_deletion_table_exists,
	                                                               context.conflict_query_executor);
	if (merge.snapshot_offset == 0) {
		// the text of the refusal holds a path
		merge_refused = true;
		CheckMergedDeleteFileTables(merge, files);
		merge_refused = false;
	}
	// the path of a delete file is stored against its table, a scheduled deletion against the data path
	set<TableIndex> tables;
	for (const auto &file : files) {
		if (file.replaced_begin_snapshot.IsValid() || !file.rewritten.file_name.empty()) {
			tables.insert(file.table_id);
		}
	}
	unordered_map<idx_t, string> table_paths;
	DuckLakeMetadataManager::GetPathsForTables(tables, vector<DuckLakeTableInfo>(), context.get_table_path,
	                                           context.query_metadata, data_path, separator, table_paths);
	vector<DuckLakeDeleteFileInfo> successors;
	vector<DuckLakePath> successor_paths;
	vector<DuckLakeOverwrittenDeleteFile> rewritten_files;
	vector<DuckLakePath> rewritten_paths;
	string moved_ends;
	for (auto &file : files) {
		auto &table_path = table_paths[file.table_id.index];
		if (file.replaced_begin_snapshot.IsValid()) {
			DuckLakePath stored_path {file.replaced.path, file.replaced_path_is_relative};
			file.replaced.path = DuckLakeMetadataManager::FromRelativePath(stored_path, table_path, separator);
		}
		auto &written_file = file.rewritten;
		if (written_file.file_name.empty()) {
			continue;
		}
		// the successor is a file of the target from where its predecessor lands, or from the oldest date it holds
		auto begin_snapshot = file.begin_snapshot + (merge.LandsOnCommit() ? merge.snapshot_offset : 0);
		if (file.replaced_begin_snapshot.IsValid()) {
			begin_snapshot = MinValue(begin_snapshot, file.replaced_begin_snapshot.GetIndex());
		}
		if (file.folded_begin_snapshot.IsValid()) {
			begin_snapshot = MinValue(begin_snapshot, file.folded_begin_snapshot.GetIndex());
		}
		if (merge.rebase) {
			// a rebased branch keeps the file where its predecessor stood, the move of its rows carries the event
			begin_snapshot = file.begin_snapshot;
		}
		auto successor = DuckLakeTransaction::GetNewDeleteFile(file.table_id, commit_state, written_file);
		successor.begin_snapshot = begin_snapshot;
		successor_paths.push_back(DuckLakeMetadataManager::GetRelativePath(successor.path, table_path, separator));
		DuckLakeOverwrittenDeleteFile predecessor;
		predecessor.delete_file_id = file.delete_file_id;
		predecessor.path = DuckLakeMetadataManager::FromRelativePath(DuckLakePath {file.path, file.path_is_relative},
		                                                             table_path, separator);
		rewritten_paths.push_back(DuckLakeMetadataManager::GetRelativePath(predecessor.path, data_path, separator));
		if (file.end_snapshot.IsValid()) {
			// the end the branch gave the file is the end of its successor and moves with the events of the branch
			moved_ends += DuckLakeMetadataManager::MoveDeleteFileEndSql(merge.branch.branch_id,
			                                                            predecessor.delete_file_id, successor.id);
		}
		rewritten_files.push_back(std::move(predecessor));
		// the statements below name the successor, whose event stands where it belongs
		file.delete_file_id = successor.id;
		file.begin_snapshot = begin_snapshot;
		successors.push_back(std::move(successor));
	}
	auto result =
	    moved_ends + DuckLakeMetadataManager::DeleteOverwrittenDeleteFiles(rewritten_files, rewritten_paths, true);
	// an event of the branch moves with its rows, an event of the commit chain stands where it lands
	const auto &chain = merge.LandsOnCommit() ? context.commit_chain : merged_chains.at(merge.branch.branch_id);
	result += DuckLakeMetadataManager::WriteNewDeleteFiles(successors, successor_paths, context.SupportsV1_1Metadata(),
	                                                       true, chain);
	if (merge.rebase) {
		// what main holds on the data files of the branch stays as it is
		return result;
	}
	return result + DuckLakeMetadataManager::ReplaceMergedDeleteFilesSql(files, merge.branch.branch_id, target, fork,
	                                                                     data_path, separator);
}

namespace {

//! What a snapshot of one side of a merge changed
struct MergeSideSnapshot {
	idx_t snapshot_id = 0;
	//! The change list as the catalog holds it
	string changes_made;
	SnapshotChangeInformation changes;
	//! The tables and views a version row was written for
	set<TableIndex> renamed_tables;
	set<TableIndex> renamed_views;
	//! The dropped tables whose name the branch gave to another table or view
	set<TableIndex> replaced_tables;
	//! The tables in which a column lost its NULL values and those whose inlined rows were ended
	set<TableIndex> tables_set_not_null;
	set<TableIndex> tables_deleted_inlined_rows;
	//! The data files that were deleted from or ended, other than by the drop of their table, each with its table
	map<DataFileIndex, TableIndex> files;
	//! The names of the macros of the fork that were dropped and not made again
	identifier_set_t lost_macros;
};

//! The snapshot of a side that a row with the given snapshot counts for, the list is ordered by id
optional_ptr<MergeSideSnapshot> FindSideSnapshot(vector<MergeSideSnapshot> &side, idx_t snapshot_id) {
	for (auto &snapshot : side) {
		if (snapshot.snapshot_id >= snapshot_id) {
			return &snapshot;
		}
	}
	// a row that names no snapshot of the side counts for its newest one
	return side.empty() ? nullptr : &side.back();
}

//! What CheckChangeConflicts reads of a commit of the target, commits with equal keys get equal answers from it
string MergeSideKey(const MergeSideSnapshot &snapshot) {
	auto id = [](const TableIndex &entry) {
		return to_string(entry.index);
	};
	auto tables = StringUtil::Join(snapshot.renamed_tables, ",", id);
	auto views = StringUtil::Join(snapshot.renamed_views, ",", id);
	return tables + ";" + views + ";" + snapshot.changes_made;
}

//! What a snapshot of a merged branch changed, as the changes of a commit
TransactionChangeInformation MergedSnapshotChanges(const MergeSideSnapshot &snapshot) {
	auto &changes = snapshot.changes;
	TransactionChangeInformation result;
	result.altered_tables = changes.altered_tables;
	result.altered_views = changes.altered_views;
	result.tables_set_not_null = snapshot.tables_set_not_null;
	result.dropped_tables = changes.dropped_tables;
	result.dropped_views = changes.dropped_views;
	result.dropped_scalar_macros = changes.dropped_scalar_macros;
	result.dropped_table_macros = changes.dropped_table_macros;
	result.tables_inserted_into = changes.inserted_tables;
	result.tables_deleted_from = changes.tables_deleted_from;
	result.tables_delete_attempted = changes.tables_delete_attempted;
	result.tables_inserted_inlined = changes.tables_inserted_inlined;
	result.tables_deleted_inlined = changes.tables_deleted_inlined;
	result.tables_flushed_inlined = changes.tables_flushed_inlined;
	result.tables_merge_adjacent = changes.tables_merge_adjacent;
	result.tables_rewrite_delete = changes.tables_rewrite_delete;
	result.created_snapshot_tags = changes.created_snapshot_tags;
	result.dropped_snapshot_tags = changes.dropped_snapshot_tags;
	return result;
}

//! A rule that holds for a table a snapshot of a merged branch changed, as a conflict of the merge
DuckLakeMergeConflict TableMergeConflict(const TableConflict &found) {
	auto &rule = found.rule.get();
	DuckLakeMergeConflict conflict;
	conflict.unit = DuckLakeMergeConflictUnit::TABLE;
	conflict.table_id = found.table_id;
	conflict.rule = ConflictText(found.table_id, rule.action, rule.conflict_action);
	conflict.rule_order = found.rule_order;
	conflict.branch_change = found.change;
	conflict.main_change = rule.other_change;
	conflict.takes_both = rule.takes_both;
	return conflict;
}

//! The unit and the rule of a conflict
auto UnitAndRule(const DuckLakeMergeConflict &conflict) {
	return std::tie(conflict.unit, conflict.table_id, conflict.data_file_id, conflict.rule_order, conflict.rule);
}

//! Leaves one conflict per unit and rule: its first snapshot, its oldest commit and how many snapshots show it
void GroupMergeConflicts(vector<DuckLakeMergeConflict> &conflicts) {
	// the snapshots that show a rule on a unit stand together, oldest first
	std::stable_sort(conflicts.begin(), conflicts.end(),
	                 [](const DuckLakeMergeConflict &left, const DuckLakeMergeConflict &right) {
		                 return UnitAndRule(left) < UnitAndRule(right);
	                 });
	vector<DuckLakeMergeConflict> rows;
	for (auto &conflict : conflicts) {
		// a conflict without a unit stays the row of its snapshot
		if (conflict.unit == DuckLakeMergeConflictUnit::OTHER || rows.empty() ||
		    UnitAndRule(rows.back()) != UnitAndRule(conflict)) {
			rows.push_back(std::move(conflict));
			continue;
		}
		auto &row = rows.back();
		row.main_snapshot = MinValue(row.main_snapshot, conflict.main_snapshot);
		row.source_snapshots.push_back(conflict.first_source_snapshot);
		row.snapshots++;
	}
	std::sort(rows.begin(), rows.end(), [](const DuckLakeMergeConflict &left, const DuckLakeMergeConflict &right) {
		return std::tie(left.first_source_snapshot, left.main_snapshot, left.unit, left.table_id, left.data_file_id,
		                left.rule_order, left.rule) < std::tie(right.first_source_snapshot, right.main_snapshot,
		                                                       right.unit, right.table_id, right.data_file_id,
		                                                       right.rule_order, right.rule);
	});
	conflicts = std::move(rows);
}

//! The tables a snapshot of a merged branch changed, dropped or wrote a version row for
set<TableIndex> SnapshotTables(const MergeSideSnapshot &snapshot, const TransactionChangeInformation &changes) {
	auto tables = snapshot.renamed_tables;
	tables.insert(changes.dropped_tables.begin(), changes.dropped_tables.end());
	auto changed_tables = changes.GetChangedTables();
	tables.insert(changed_tables.begin(), changed_tables.end());
	return tables;
}

//! Whether a snapshot of a merged branch changed a view, a schema or a macro
bool ChangesOtherEntries(const MergeSideSnapshot &snapshot) {
	auto &changes = snapshot.changes;
	for (auto &schema : changes.created_tables) {
		for (auto &entry : schema.second) {
			if (entry.second == "view") {
				return true;
			}
		}
	}
	return !changes.created_schemas.empty() || !changes.dropped_schemas.empty() ||
	       !changes.created_scalar_macros.empty() || !changes.created_table_macros.empty() ||
	       !changes.dropped_scalar_macros.empty() || !changes.dropped_table_macros.empty() ||
	       !changes.altered_views.empty() || !changes.dropped_views.empty() || !snapshot.renamed_views.empty();
}

//! A change of a merged branch to a table that is more than rows: its snapshot and what it did, without the table
struct MergedOtherChange {
	idx_t snapshot_id;
	const char *action;
};

//! A data file the branch deleted from or added, which keeps the answer both from its table since main changed it
struct MergeBothObstacle {
	//! What main holds on the file: a delete file or its end, an inlined deletion, no row any more, later rows, or a
	//! column set NOT NULL
	enum class Kind : uint8_t { NONE, FILE_CHANGE, INLINED_DELETION, NO_ROW, LATER_ROWS, NULL_VALUE };
	Kind kind = Kind::NONE;
	DataFileIndex data_file_id;
	//! The column main set NOT NULL
	string column_name;
	//! The first snapshot of the branch that deleted from the file or ended it, for later rows the one of the end
	idx_t source_snapshot = 0;
};

//! What main holds on such a data file, as a refusal of the answer both words it
string BothObstacleText(const MergeBothObstacle &obstacle, idx_t fork, bool ended) {
	auto file_id = obstacle.data_file_id.index;
	if (obstacle.kind == MergeBothObstacle::Kind::NULL_VALUE) {
		return StringUtil::Format("main set column \"%s\" NOT NULL since snapshot %d, and data file %d of the branch "
		                          "may hold a NULL in it",
		                          obstacle.column_name, fork, file_id);
	}
	if (obstacle.kind == MergeBothObstacle::Kind::LATER_ROWS) {
		return StringUtil::Format("data file %d holds rows main added since snapshot %d, and snapshot %d of the branch "
		                          "ended the file",
		                          file_id, fork, obstacle.source_snapshot);
	}
	string held;
	switch (obstacle.kind) {
	case MergeBothObstacle::Kind::FILE_CHANGE:
		held = ended ? StringUtil::Format("the end of data file %d since snapshot %d", file_id, fork)
		             : StringUtil::Format("a delete file added since snapshot %d on data file %d", fork, file_id);
		break;
	case MergeBothObstacle::Kind::INLINED_DELETION:
		held = StringUtil::Format("an inlined deletion made since snapshot %d on data file %d", fork, file_id);
		break;
	default:
		held = StringUtil::Format("no row of data file %d any more", file_id);
	}
	return StringUtil::Format("main holds %s, which snapshot %d of the branch deleted from", held,
	                          obstacle.source_snapshot);
}

//! Refuses a merge with the answer both for a table that cannot take it, yet where a later merge may take it
[[noreturn]] void ThrowCannotTakeBoth(const DuckLakeBranchMerge &merge, TableIndex table_id, const string &reason,
                                      bool yet) {
	auto &name = merge.branch.name;
	if (merge.commit_attempt) {
		// the call took the answer, so a commit of main behind it keeps both from the table
		throw TransactionException("Transaction conflict - attempting to merge branch \"%s\" with answers - but table "
		                           "%d cannot take both any more: %s. Run the dry run again, in a new transaction",
		                           name, table_id.index, reason);
	}
	if (yet) {
		throw NotImplementedException("Cannot merge branch \"%s\" yet, table %d cannot take both: %s", name,
		                              table_id.index, reason);
	}
	throw InvalidInputException("Cannot merge branch \"%s\", table %d cannot take both: %s", name, table_id.index,
	                            reason);
}

//! What the snapshots of a merged branch changed by table, kept for the answers of the conflicts
struct MergedTableChanges {
	//! The snapshots that changed a table and the tables a snapshot changed
	map<TableIndex, set<idx_t>> snapshots;
	map<idx_t, set<TableIndex>> tables;
	//! The tables a snapshot did more to than insert, delete or try to delete rows, each with the first such change
	map<TableIndex, MergedOtherChange> other_changes;
	//! How many data files and delete files the branch added to a table
	map<TableIndex, idx_t> data_files;
	map<TableIndex, idx_t> delete_files;

	//! Keeps a change that is more than rows for the tables that hold none yet
	void AddOtherChange(idx_t snapshot_id, const set<TableIndex> &changed, const char *action) {
		for (auto &table_id : changed) {
			other_changes.emplace(table_id, MergedOtherChange {snapshot_id, action});
		}
	}

	//! Takes in the changes of a snapshot, the rest of them is what it did besides the three changes of rows
	void AddSnapshot(const MergeSideSnapshot &snapshot, const TransactionChangeInformation &changes,
	                 const TransactionChangeInformation &rest) {
		auto snapshot_id = snapshot.snapshot_id;
		auto &changed = tables[snapshot_id];
		changed = SnapshotTables(snapshot, changes);
		AddOtherChange(snapshot_id, rest.dropped_tables, "dropped");
		AddOtherChange(snapshot_id, rest.altered_tables, "altered");
		AddOtherChange(snapshot_id, rest.tables_inserted_inlined, "inserted inlined data into");
		AddOtherChange(snapshot_id, rest.tables_deleted_inlined, "deleted inlined data from");
		AddOtherChange(snapshot_id, rest.tables_merge_adjacent, "compacted");
		AddOtherChange(snapshot_id, snapshot.renamed_tables, "created or renamed");
		AddOtherChange(snapshot_id, SnapshotTables(snapshot, rest), "changed more than the rows of");
		for (auto &file : snapshot.files) {
			// a table that only a file of the snapshot names has no entry that says what was done to it
			if (changed.insert(file.second).second) {
				AddOtherChange(snapshot_id, {file.second}, "changed a file without listing");
			}
		}
		if (ChangesOtherEntries(snapshot)) {
			// a view, a schema or a macro of the snapshot would land without the rows of its tables
			AddOtherChange(snapshot_id, changed, "changed a view, a schema or a macro beside");
		}
		for (auto &table_id : changed) {
			snapshots[table_id].insert(snapshot_id);
		}
	}
};

//! The table and the tables in the same snapshots of the branch, directly or through other tables
set<TableIndex> TablesInSameSnapshots(TableIndex table_id, const MergedTableChanges &changes) {
	set<TableIndex> group {table_id};
	set<idx_t> visited_snapshots;
	vector<TableIndex> pending {table_id};
	while (!pending.empty()) {
		auto snapshots = changes.snapshots.find(pending.back());
		pending.pop_back();
		if (snapshots == changes.snapshots.end()) {
			continue;
		}
		for (auto &snapshot_id : snapshots->second) {
			if (!visited_snapshots.insert(snapshot_id).second) {
				continue;
			}
			for (auto &other : changes.tables.at(snapshot_id)) {
				if (group.insert(other).second) {
					pending.push_back(other);
				}
			}
		}
	}
	return group;
}

//! How many files of a kind the branch added to a table
idx_t AddedFileCount(const map<TableIndex, idx_t> &files, TableIndex table_id) {
	auto added = files.find(table_id);
	return added == files.end() ? 0 : added->second;
}

//! Gives each conflict with a table its answers, the tables in the same snapshots and what main leaves out
void AnswerMergeConflicts(vector<DuckLakeMergeConflict> &conflicts, const MergedTableChanges &changes,
                          const set<TableIndex> &both_tables) {
	for (auto &conflict : conflicts) {
		if (conflict.unit == DuckLakeMergeConflictUnit::OTHER) {
			continue;
		}
		// main is an answer where the branch changed nothing but rows in these tables
		bool rows_only = true;
		set<idx_t> snapshots;
		for (auto &table_id : TablesInSameSnapshots(conflict.table_id, changes)) {
			rows_only = rows_only && changes.other_changes.find(table_id) == changes.other_changes.end();
			auto changed = changes.snapshots.find(table_id);
			if (changed != changes.snapshots.end()) {
				snapshots.insert(changed->second.begin(), changed->second.end());
			}
			conflict.left_out_data_files += AddedFileCount(changes.data_files, table_id);
			conflict.left_out_delete_files += AddedFileCount(changes.delete_files, table_id);
			if (table_id != conflict.table_id) {
				conflict.tables_in_same_snapshots.push_back(table_id);
			}
		}
		conflict.left_out_snapshots = snapshots.size();
		if (rows_only) {
			conflict.answers.emplace_back("main");
		}
		// both is an answer to a rule that takes it where the table passes the test
		if (conflict.takes_both && both_tables.find(conflict.table_id) != both_tables.end()) {
			conflict.answers.emplace_back("both");
		}
	}
}

//! The table of the rule with the given text among the rules that hold for a commit, unset when it is none of them
TableIndex ConflictTable(const vector<TableConflict> &conflicts, const string &rule_text) {
	for (auto &found : conflicts) {
		auto &rule = found.rule.get();
		if (ConflictText(found.table_id, rule.action, rule.conflict_action) == rule_text) {
			return found.table_id;
		}
	}
	return TableIndex();
}

//! Fails unless every answer of a call fits its plan, the refusals come in the order a call names them
void CheckMergeAnswers(const DuckLakeBranchMerge &merge, const MergedTableChanges &changes,
                       const set<TableIndex> &conflict_tables) {
	auto &name = merge.branch.name;
	auto takes_main = [&](TableIndex table_id) {
		auto answer = merge.answers.find(table_id);
		return answer != merge.answers.end() && answer->second == DuckLakeMergeAnswer::MAIN;
	};
	for (auto &answer : merge.answers) {
		if (answer.second != DuckLakeMergeAnswer::MAIN) {
			continue;
		}
		for (auto &table_id : TablesInSameSnapshots(answer.first, changes)) {
			auto other = changes.other_changes.find(table_id);
			if (other == changes.other_changes.end()) {
				continue;
			}
			auto object = table_id == answer.first
			                  ? string("it")
			                  : StringUtil::Format("table %d, which is in the same snapshots", table_id.index);
			throw NotImplementedException("Cannot merge branch \"%s\" yet, table %d cannot take main: snapshot %d of "
			                              "the branch %s %s",
			                              name, answer.first.index, other->second.snapshot_id, other->second.action,
			                              object);
		}
	}
	for (auto &answer : merge.answers) {
		// both names a table by a conflict of its own, main can name one by a conflict of its group
		bool conflicts = conflict_tables.find(answer.first) != conflict_tables.end();
		if (answer.second == DuckLakeMergeAnswer::MAIN) {
			for (auto &table_id : TablesInSameSnapshots(answer.first, changes)) {
				conflicts =
				    conflicts || (takes_main(table_id) && conflict_tables.find(table_id) != conflict_tables.end());
			}
		}
		if (!conflicts) {
			throw InvalidInputException("Cannot merge branch \"%s\", resolve_tables names table %d, which has no "
			                            "conflict in this merge",
			                            name, answer.first.index);
		}
	}
	for (auto &answer : merge.answers) {
		auto snapshots = changes.snapshots.find(answer.first);
		if (answer.second != DuckLakeMergeAnswer::MAIN || snapshots == changes.snapshots.end()) {
			continue;
		}
		for (auto &snapshot_id : snapshots->second) {
			for (auto &table_id : changes.tables.at(snapshot_id)) {
				if (!takes_main(table_id)) {
					throw InvalidInputException("Cannot merge branch \"%s\", table %d cannot take main alone: snapshot "
					                            "%d of the branch also changed table %d, which has no answer 'main'",
					                            name, answer.first.index, snapshot_id, table_id.index);
				}
			}
		}
	}
}

//! Takes the files of the given tables out of a list of files of a merged branch
template <class T>
void LeaveOutFiles(vector<T> &files, const set<TableIndex> &tables) {
	files.erase(std::remove_if(files.begin(), files.end(),
	                           [&](const T &file) { return tables.find(file.table_id) != tables.end(); }),
	            files.end());
}

//! The rules of a commit for schemas and created entries, over the change lists of a merged snapshot and of others
void CheckMergedSchemaConflicts(const SnapshotChangeInformation &changes,
                                const SnapshotChangeInformation &other_changes,
                                const map<SchemaIndex, string> &schema_keys) {
	case_insensitive_set_t dropped_keys;
	for (auto &schema_id : changes.dropped_schemas) {
		ConflictCheck(schema_id, other_changes.dropped_schemas, "drop schema", "dropped it already");
		auto key = schema_keys.find(schema_id);
		if (key != schema_keys.end()) {
			dropped_keys.insert(key->second);
		}
	}
	if (!dropped_keys.empty()) {
		for (auto &schema_key : other_changes.created_schemas) {
			SchemaSubtreeConflictCheck(dropped_keys, schema_key, "created a schema inside this schema");
		}
		SchemaSubtreeConflictCheck(dropped_keys, other_changes.created_tables, "created an entry in this schema");
		SchemaSubtreeConflictCheck(dropped_keys, other_changes.created_scalar_macros,
		                           "created an entry in this schema");
		SchemaSubtreeConflictCheck(dropped_keys, other_changes.created_table_macros, "created an entry in this schema");
	}
	// a schema of the fork that others dropped, by its path
	case_insensitive_map_t<SchemaIndex> other_dropped_schemas;
	for (auto &schema_id : other_changes.dropped_schemas) {
		auto key = schema_keys.find(schema_id);
		if (key != schema_keys.end()) {
			other_dropped_schemas.insert(make_pair(key->second, schema_id));
		}
	}
	case_insensitive_set_t other_dropped_keys;
	for (auto &entry : other_dropped_schemas) {
		other_dropped_keys.insert(entry.first);
	}
	for (auto &created_schema : changes.created_schemas) {
		NameConflictCheck(created_schema, other_changes.created_schemas, "create schema",
		                  "created a schema with this name already");
		auto dropped_parent = FindDroppedAncestor(other_dropped_keys, created_schema);
		if (dropped_parent) {
			throw TransactionException("Transaction conflict - attempting to create schema with name %s"
			                           " - but another transaction has dropped one of its parent schemas %s",
			                           created_schema, *dropped_parent);
		}
	}
	auto check_created = [&](const case_insensitive_map_t<identifier_map_t<string>> &created,
	                         const case_insensitive_map_t<identifier_map_t<string>> &other_created,
	                         const char *macro_type) {
		for (auto &schema_entry : created) {
			auto &schema_key = schema_entry.first;
			auto dropped_schema = other_dropped_schemas.find(schema_key);
			auto other_entries = other_created.find(schema_key);
			for (auto &created_entry : schema_entry.second) {
				string entry_type = macro_type ? macro_type : created_entry.second;
				if (dropped_schema != other_dropped_schemas.end()) {
					auto action =
					    StringUtil::Format("create %s %s in schema %s", entry_type, created_entry.first, schema_key);
					ConflictCheck(dropped_schema->second, other_changes.dropped_schemas, action.c_str(),
					              "dropped this schema");
				}
				if (other_entries == other_created.end()) {
					continue;
				}
				auto other_entry = other_entries->second.find(created_entry.first);
				if (other_entry != other_entries->second.end()) {
					throw TransactionException("Transaction conflict - attempting to create %s %s in schema %s "
					                           "- but this %s has been created by another transaction already",
					                           entry_type, created_entry.first, schema_key, other_entry->second);
				}
			}
		}
	};
	check_created(changes.created_table_macros, other_changes.created_table_macros, "table");
	check_created(changes.created_scalar_macros, other_changes.created_scalar_macros, "scalar");
	check_created(changes.created_tables, other_changes.created_tables, nullptr);
}

//! The length of the tag that opens a string in dollar quotes, zero for every other word
idx_t DollarTagSize(const string &word) {
	if (word.empty() || word.front() != '$') {
		return 0;
	}
	auto tag_end = word.find('$', 1);
	return tag_end == string::npos ? 0 : tag_end + 1;
}

//! The text a string constant holds between its quotes
string StringConstantContent(const string &word) {
	auto tag_size = DollarTagSize(word);
	if (tag_size > 0) {
		// a string in dollar quotes holds its text as written between two equal tags
		return word.substr(tag_size, word.size() - 2 * tag_size);
	}
	// every other string holds a quote, a prefix can stand in front of the first
	auto content = word.substr(word.find('\'') + 1);
	if (!content.empty() && content.back() == '\'') {
		content.pop_back();
	}
	return StringUtil::Replace(content, "''", "'");
}

//! Whether a function takes the ids of snapshots among its arguments
bool TakesSnapshotIds(const string &function_name) {
	static const case_insensitive_set_t NAMES = {
	    "table_changes",          "table_insertions",          "table_deletions",          "ducklake_list_files",
	    "ducklake_table_changes", "ducklake_table_insertions", "ducklake_table_deletions", "ducklake_cherry_pick",
	    "ducklake_revert",        "ducklake_create_branch",    "ducklake_reset_branch",    "ducklake_create_tag",
	    "ducklake_replace_tag",   "ducklake_expire_snapshots"};
	return NAMES.find(function_name) != NAMES.end();
}

//! Whether a word in front of brackets hands on one of the values in them, up to a time zone
bool KeepsConstants(const string &word) {
	static const case_insensitive_set_t NAMES = {"cast",     "try_cast", "list_value", "coalesce",
	                                             "greatest", "least",    "timezone"};
	return NAMES.find(word) != NAMES.end();
}

//! Whether a word gives the current time, as the name of a function or on its own
bool GivesCurrentTime(const string &word) {
	static const case_insensitive_set_t NAMES = {"now",
	                                             "today",
	                                             "current_date",
	                                             "current_timestamp",
	                                             "get_current_timestamp",
	                                             "transaction_timestamp",
	                                             "localtimestamp",
	                                             "current_localtimestamp"};
	return NAMES.find(word) != NAMES.end();
}

//! Whether a function belongs to those that the text of an interval calls beside a cast
bool BuildsInterval(const string &function_name) {
	static const case_insensitive_set_t NAMES = {
	    "trunc",    "to_millennia", "to_centuries", "to_decades", "to_years",   "to_quarters",     "to_months",
	    "to_weeks", "to_days",      "to_hours",     "to_minutes", "to_seconds", "to_milliseconds", "to_microseconds"};
	return NAMES.find(function_name) != NAMES.end();
}

//! The date that begins at a position of a string, as each string that names a point in time holds one
optional<date_t> DateOfTime(const string &content, idx_t offset = 0) {
	idx_t position;
	date_t date;
	bool special;
	auto result = Date::TryConvertDate(content.c_str() + offset, content.size() - offset, position, date, special);
	// a year has four digits, numbers beside each other can read as the date of an earlier one
	if (result != DateCastResult::SUCCESS || date < Date::FromDate(1000, 1, 1)) {
		return optional<date_t>();
	}
	return date;
}

//! Whether a word is a name in quotes
bool IsQuotedName(const string &word) {
	return StringUtil::StartsWith(word, "\"") || StringUtil::StartsWith(word, "`");
}

//! What stands in the quotes of a name, everything behind the first one where they never close
string QuotedNameContent(const string &word) {
	idx_t position = 0;
	string name;
	return StringUtil::TryParseQuotedString(word, position, name, word.front()) ? name : word.substr(1);
}

//! Whether the arguments of the call whose bracket opens at a word are whole strings, lists of them or a boolean
bool HasWholeArguments(const vector<string> &words, const vector<SimplifiedTokenType> &types, idx_t bracket_idx) {
	static const case_insensitive_set_t PARTS = {",", "[", "]", "list_value", "true", "false"};
	idx_t depth = 0;
	for (idx_t word_idx = bracket_idx; word_idx < words.size(); word_idx++) {
		if (words[word_idx] == "(") {
			depth++;
		} else if (words[word_idx] == ")") {
			depth--;
			if (depth == 0) {
				return true;
			}
		} else if (types[word_idx] != SimplifiedTokenType::SIMPLIFIED_TOKEN_STRING_CONSTANT &&
		           PARTS.find(words[word_idx]) == PARTS.end()) {
			return false;
		}
	}
	return false;
}

//! Whether a function reads the history of a table or of the catalog, as nearly every function of DuckLake does
bool ReadsHistory(const string &function_name) {
	// a query in the form of JSON spells its calls and clauses in another way
	static const case_insensitive_set_t NAMES = {"snapshots", "current_snapshot", "last_committed_snapshot",
	                                             "json_execute_serialized_sql"};
	static const case_insensitive_set_t WITHOUT_HISTORY = {"ducklake_table_info", "ducklake_options",
	                                                       "ducklake_settings"};
	return TakesSnapshotIds(function_name) || NAMES.find(function_name) != NAMES.end() ||
	       (StringUtil::StartsWith(StringUtil::Lower(function_name), "ducklake_") &&
	        WITHOUT_HISTORY.find(function_name) == WITHOUT_HISTORY.end());
}

//! Whether a function runs the query or reads the table that a string gives it
bool TakesText(const string &function_name) {
	return StringUtil::CIEquals(function_name, "query") || StringUtil::CIEquals(function_name, "query_table");
}

//! The snapshots that a move gives other ids and new times
struct MovedSnapshots {
	//! The last id that stays with its snapshot, and the last one the move gives
	idx_t last_kept;
	idx_t last_given;
	//! The dates around the times that the move changes, with some days for the time zones
	date_t after_date;
	date_t before_date;

	//! Whether the move changes times of a day, which is counted from the epoch
	bool ChangesDay(int64_t day) const {
		return day > after_date.days && day < before_date.days;
	}
	//! Whether a time that the move changes begins at a position of a string
	bool HoldsTime(const string &content, idx_t offset = 0) const {
		auto date = DateOfTime(content, offset);
		return date && ChangesDay(date->days);
	}
	//! Whether a number is such a time, counted from the epoch in seconds, milli-, micro- or nanoseconds
	bool IsTime(int64_t number) const {
		static constexpr int64_t PER_DAY[] = {Interval::SECS_PER_DAY, Interval::SECS_PER_DAY * Interval::MSECS_PER_SEC,
		                                      Interval::MICROS_PER_DAY, Interval::NANOS_PER_DAY};
		return std::any_of(std::begin(PER_DAY), std::end(PER_DAY),
		                   [&](int64_t per_day) { return ChangesDay(number / per_day); });
	}
	//! Whether a constant names another snapshot behind the move, as an id or as a time, a length is no id
	bool Changes(const string &content, bool is_length = false) const {
		// a date can also be written like 20240131, 2024.01.31 or 2024_01_31
		auto digits = StringUtil::Replace(StringUtil::Replace(content.substr(0, 10), ".", ""), "_", "").substr(0, 8);
		if (HoldsTime(content) || (digits.size() == 8 && HoldsTime(digits.insert(6, "-").insert(4, "-")))) {
			return true;
		}
		auto version = DuckLakeUtil::TryParseSnapshotId(Value(content));
		if (!version || version->IsNull()) {
			return false;
		}
		auto number = version->GetValue<int64_t>();
		return IsTime(number) ||
		       (!is_length && number > NumericCast<int64_t>(last_kept) && number <= NumericCast<int64_t>(last_given));
	}
};

//! Whether the brackets that open at a word give a time from the clock alone or one that the move does not change
bool KeepsTime(const vector<string> &words, const vector<SimplifiedTokenType> &types, idx_t bracket_idx,
               const MovedSnapshots &moved) {
	// the open brackets, each with whether the current time stands in it or gives it its name
	vector<pair<idx_t, bool>> brackets;
	bool holds_date = false;
	bool is_computed = false;
	for (idx_t word_idx = bracket_idx; word_idx < words.size(); word_idx++) {
		const auto &word = words[word_idx];
		if (types[word_idx] == SimplifiedTokenType::SIMPLIFIED_TOKEN_STRING_CONSTANT) {
			auto content = StringConstantContent(word);
			// a number in quotes is the length of an interval
			bool is_date = DateOfTime(content).has_value();
			if (is_date && moved.Changes(content)) {
				return false;
			}
			holds_date |= is_date;
		} else if (word == "(") {
			brackets.emplace_back(word_idx, GivesCurrentTime(words[word_idx - 1]));
		} else if (word == ")") {
			auto bracket = brackets.back();
			brackets.pop_back();
			// a function can give another time than the one it is handed
			auto name_idx = bracket.first - 1;
			bool is_function = types[name_idx] != SimplifiedTokenType::SIMPLIFIED_TOKEN_OPERATOR &&
			                   !KeepsConstants(words[name_idx]) && !BuildsInterval(words[name_idx]) &&
			                   !StringUtil::CIEquals(words[name_idx], "at");
			if (brackets.empty()) {
				return holds_date ? !is_computed && !is_function : bracket.second;
			}
			if (!bracket.second && is_function) {
				return false;
			}
			brackets.back().second = brackets.back().second || bracket.second;
		} else if (GivesCurrentTime(word)) {
			brackets.back().second = true;
		} else {
			is_computed |= word == "+" || word == "-";
		}
	}
	// a bracket that never closes belongs to a piece of a query that is put together when it runs
	return false;
}

//! Whether a constant of a printed text counts rows or is the length of a type or of an interval, which is no id
bool IsLength(const vector<string> &words, idx_t word_idx) {
	static const case_insensitive_set_t COUNTS = {"limit", "offset"};
	static const case_insensitive_set_t TYPES = {"decimal", "varchar"};
	auto before = [&](idx_t distance) {
		return distance > word_idx ? string() : words[word_idx - distance];
	};
	if (before(1) == "-" && before(2) == "(") {
		// the sign of the number
		word_idx--;
	}
	// such a call hands on its value, and an interval cuts its number to a whole one
	while (before(1) == "(" && (KeepsConstants(before(2)) || StringUtil::CIEquals(before(2), "trunc"))) {
		word_idx -= 2;
	}
	// every expression is printed in brackets of its own
	if (before(1) == "(") {
		return TYPES.find(before(2)) != TYPES.end() || BuildsInterval(before(2));
	}
	if (before(1) == "-" || before(1) == "+") {
		// a number of days beside a time from the clock, which holds no query, no condition and no id
		static const case_insensitive_set_t OTHERS = {"select", "where", "when", "\"if\"", "snapshot_id"};
		bool holds_clock = false;
		idx_t depth = 1;
		for (idx_t distance = 2; depth > 0 && distance <= word_idx; distance++) {
			const auto &word = words[word_idx - distance];
			if (OTHERS.find(word) != OTHERS.end() || (depth == 1 && word == ",")) {
				return false;
			}
			depth += word == ")" ? 1 : 0;
			depth -= word == "(" ? 1 : 0;
			holds_clock |= GivesCurrentTime(word);
		}
		return holds_clock;
	}
	// the scale of a type stands behind its width
	return COUNTS.find(before(1)) != COUNTS.end() || (before(1) == "," && TYPES.find(before(4)) != TYPES.end());
}

//! A text of the catalog, that of a view, of a macro or of a default
struct CatalogText {
	string kind;
	string name;
	string sql;
	bool of_branch;
	//! Whether it holds an id or a time that the move changes
	bool holds_moved = false;
	//! Whether it or a text that it names reads the history, and whether such a text names it
	bool reads_history = false;
	bool serves_history = false;
	//! Every word that can name a view or a macro
	case_insensitive_set_t names;
};

//! The versions of a name, whether one of them reads the history and whether a text that reads it names them
struct NameState {
	bool reads_history = false;
	bool serves_history = false;
};

// no text a user writes holds a query in a string in a string this often
constexpr idx_t MAXIMUM_STRING_DEPTH = 16;

//! Cuts a text into its words without the comments, strings that the parser joins are one word
void SplitCatalogText(const string &catalog_text, vector<string> &words, vector<SimplifiedTokenType> &types) {
	// the parser reads the spaces of unicode as spaces before it cuts a text into tokens
	string text;
	if (!Parser::StripUnicodeSpaces(catalog_text, text)) {
		text = catalog_text;
	}
	for (idx_t offset = 0; offset < text.size();) {
		auto rest = text.substr(offset);
		auto holds_new_line = [&](idx_t begin, idx_t end) {
			return std::any_of(rest.begin() + NumericCast<int64_t>(begin), rest.begin() + NumericCast<int64_t>(end),
			                   StringUtil::CharacterIsNewline);
		};
		bool new_line = false;
		bool block_comment = false;
		offset = text.size();
		auto tokens = Parser::Tokenize(rest);
		for (idx_t token_idx = 0; token_idx < tokens.size(); token_idx++) {
			const auto &token = tokens[token_idx];
			auto end = token_idx + 1 < tokens.size() ? tokens[token_idx + 1].start : rest.size();
			auto word = rest.substr(token.start, end - token.start);
			if (token.type == SimplifiedTokenType::SIMPLIFIED_TOKEN_COMMENT) {
				block_comment |= StringUtil::StartsWith(word, "/*");
				new_line |= holds_new_line(token.start, end);
				continue;
			}
			StringUtil::Trim(word);
			auto tag_size =
			    token.type == SimplifiedTokenType::SIMPLIFIED_TOKEN_STRING_CONSTANT ? DollarTagSize(word) : 0;
			if (tag_size > 0 && (word.size() < 2 * tag_size || !StringUtil::EndsWith(word, word.substr(0, tag_size)))) {
				// a dollar quote that never closes is no string, the words behind its tag are read on
				offset = text.size() - rest.size() + token.start + tag_size;
				break;
			}
			bool is_joined = new_line && !block_comment && StringUtil::StartsWith(word, "'") && !words.empty() &&
			                 types.back() == SimplifiedTokenType::SIMPLIFIED_TOKEN_STRING_CONSTANT &&
			                 words.back().front() != '$';
			new_line = holds_new_line(token.start + word.size(), end);
			block_comment = false;
			if (is_joined) {
				words.back().pop_back();
				words.back() += word.substr(1);
				continue;
			}
			words.push_back(std::move(word));
			types.push_back(token.type);
		}
	}
}

//! Reads what a text says about snapshots, also inside its strings, which can hold a query that a function runs
void ReadCatalogText(const string &content, const MovedSnapshots &moved, CatalogText &text, idx_t depth = 0) {
	// a piece of a query that begins with a time closes the quotes of that time
	bool is_time = depth > 0 && content.find_first_of("'$") == string::npos &&
	               (DateOfTime(content) || Value(content).DefaultTryCastAs(LogicalType::INTERVAL));
	if (depth > 0) {
		text.names.insert(content);
		text.holds_moved |= moved.Changes(content);
		for (idx_t offset = 1; offset < content.size(); offset++) {
			// a pattern or a list can hold a time behind something else, it begins with the first digit of a number
			bool begins_number =
			    StringUtil::CharacterIsDigit(content[offset]) && !StringUtil::CharacterIsDigit(content[offset - 1]);
			text.holds_moved |= begins_number && moved.HoldsTime(content, offset);
		}
	}
	vector<string> words;
	vector<SimplifiedTokenType> types;
	SplitCatalogText(content, words, types);
	for (idx_t word_idx = 0; word_idx < words.size(); word_idx++) {
		const auto &word = words[word_idx];
		bool is_string = types[word_idx] == SimplifiedTokenType::SIMPLIFIED_TOKEN_STRING_CONSTANT;
		bool is_number = types[word_idx] == SimplifiedTokenType::SIMPLIFIED_TOKEN_NUMERIC_CONSTANT;
		if ((is_number || is_string) && depth == 0 && IsLength(words, word_idx)) {
			text.holds_moved |= moved.Changes(is_string ? StringConstantContent(word) : word, true);
			continue;
		}
		if (is_number) {
			// the numbers in a time are no ids, but an interval can be as long as the time since the epoch
			text.holds_moved |= moved.Changes(word, is_time);
			continue;
		}
		bool is_quoted = IsQuotedName(word);
		auto name = is_string ? StringConstantContent(word) : is_quoted ? QuotedNameContent(word) : word;
		if (is_quoted && depth > 0 && !name.empty() && !StringUtil::CharacterIsSpace(name.front()) &&
		    !StringUtil::CharacterIsOperator(name.front())) {
			// a name or a value in JSON
			text.holds_moved |= moved.Changes(name);
		} else if (is_string || (is_quoted && depth > 0)) {
			// a query around a name is cut into pieces that begin with the quote and a blank or a sign behind the name
			if (depth < MAXIMUM_STRING_DEPTH) {
				ReadCatalogText(name, moved, text, depth + 1);
			} else {
				// a string this deep can hold an id
				text.holds_moved = true;
			}
		}
		if (is_string) {
			continue;
		}
		bool is_call = word_idx + 1 < words.size() && words[word_idx + 1] == "(";
		// a string that does not stand in the text as a whole can hold and name everything
		text.reads_history |=
		    StringUtil::CIEquals(name, "snapshot_id") ||
		    (is_call && (ReadsHistory(name) || (TakesText(name) && !HasWholeArguments(words, types, word_idx + 1))));
		text.names.insert(name);
		if (is_call && word_idx + 6 < words.size() && StringUtil::StartsWith(StringUtil::Lower(name), "make_")) {
			// make_date and make_timestamp take a year, a month and a day
			auto date = words[word_idx + 2] + "-" + words[word_idx + 4] + "-" + words[word_idx + 6];
			text.holds_moved |= moved.HoldsTime(date);
		}
	}
}

//! Whether a text reads a table at a snapshot id above the fork or at a version or a time that cannot be judged
bool ReadsMovedVersion(const string &catalog_text, const MovedSnapshots &moved, idx_t depth = 0) {
	vector<string> words;
	vector<SimplifiedTokenType> types;
	SplitCatalogText(catalog_text, words, types);
	auto last_kept = NumericCast<int64_t>(moved.last_kept);
	// the open brackets of a call that takes the ids of snapshots, and those of an expression among its arguments
	idx_t call_depth = 0;
	idx_t expression_depth = 0;
	// what stands right behind the bracket of such a call is the name of a table or of a catalog
	idx_t name_idx = 0;
	// what an argument of such a call holds, inside of a string an expression can stand without brackets
	bool holds_date = false;
	bool is_computed = false;
	for (idx_t word_idx = 0; word_idx < words.size(); word_idx++) {
		const auto &word = words[word_idx];
		bool is_string = types[word_idx] == SimplifiedTokenType::SIMPLIFIED_TOKEN_STRING_CONSTANT;
		if (word == "(" && call_depth > 0) {
			if (expression_depth > 0 || word_idx <= name_idx + 1 || KeepsTime(words, types, word_idx, moved)) {
				expression_depth++;
			} else if (KeepsConstants(words[word_idx - 1])) {
				// each of its values is judged for itself
				call_depth++;
			} else {
				// an id or a time that is computed
				return true;
			}
		} else if (word == "(" && word_idx > 0 && TakesSnapshotIds(words[word_idx - 1])) {
			call_depth++;
			name_idx = word_idx + 1;
		} else if (word == ")" && expression_depth > 0) {
			expression_depth--;
		} else if (word == ")" && call_depth > 0) {
			call_depth--;
		}
		bool in_argument = call_depth > 0 && word != ",";
		holds_date = in_argument && (holds_date || (is_string && DateOfTime(StringConstantContent(word))));
		is_computed = in_argument && (is_computed || word == "+" || word == "-");
		if (holds_date && is_computed) {
			return true;
		}
		if (is_string || (depth > 0 && IsQuotedName(word))) {
			// a string can hold a query that a function runs
			auto content = is_string ? StringConstantContent(word) : QuotedNameContent(word);
			// a content without an opening bracket holds no clause and no call, however it is cut into strings
			if (content.find('(') == string::npos) {
				continue;
			}
			if (depth >= MAXIMUM_STRING_DEPTH || ReadsMovedVersion(content, moved, depth + 1)) {
				return true;
			}
			continue;
		}
		if (word_idx + 3 >= words.size() || !StringUtil::CIEquals(words[word_idx], "at") ||
		    words[word_idx + 1] != "(" || words[word_idx + 3] != "=>") {
			continue;
		}
		if (StringUtil::CIEquals(words[word_idx + 2], "timestamp") && !KeepsTime(words, types, word_idx + 1, moved)) {
			return true;
		}
		if (!StringUtil::CIEquals(words[word_idx + 2], "version")) {
			continue;
		}
		// a clause that ends behind its arrow is a piece of a query that is put together when it runs
		if (word_idx + 5 >= words.size() || words[word_idx + 5] != ")") {
			return true;
		}
		const auto &version = words[word_idx + 4];
		if (types[word_idx + 4] == SimplifiedTokenType::SIMPLIFIED_TOKEN_NUMERIC_CONSTANT) {
			// the binder reads a number with a fraction or an exponent as another type than an integer
			auto snapshot_id = std::all_of(version.begin(), version.end(), StringUtil::CharacterIsDigit)
			                       ? DuckLakeUtil::TryParseSnapshotId(Value(version))
			                       : optional<Value>();
			if (!snapshot_id || snapshot_id->IsNull() || snapshot_id->GetValue<int64_t>() > last_kept) {
				return true;
			}
			continue;
		}
		// a dollar string among the words is a closed one, a prefixed or an unclosed string is not judged
		if (types[word_idx + 4] != SimplifiedTokenType::SIMPLIFIED_TOKEN_STRING_CONSTANT ||
		    (version.front() != '$' && (version.size() < 2 || version.front() != '\'' || version.back() != '\''))) {
			return true;
		}
		// a string that is no number names a tag or a branch, a tag moves with its snapshot
		auto snapshot_id = DuckLakeUtil::TryParseSnapshotId(Value(StringConstantContent(version)));
		if (snapshot_id && !snapshot_id->IsNull() && snapshot_id->GetValue<int64_t>() > last_kept) {
			return true;
		}
	}
	return false;
}

//! Reads the texts of a branch and finds those that read the history or that a text that reads it names
void ReadBranchTexts(vector<CatalogText> &texts, const MovedSnapshots &moved) {
	bool holds_moved = false;
	for (auto &text : texts) {
		if (text.of_branch) {
			ReadCatalogText(text.sql, moved, text);
			holds_moved |= text.holds_moved;
		}
	}
	if (!holds_moved) {
		return;
	}
	case_insensitive_map_t<NameState> states;
	vector<pair<reference<CatalogText>, reference<NameState>>> versions;
	for (auto &text : texts) {
		if (!text.of_branch) {
			ReadCatalogText(text.sql, moved, text);
			// it can take a version or a time from the text that names it
			text.reads_history |= ReadsMovedVersion(text.sql, moved);
		}
		if (text.kind == "parameter default of macro") {
			// it is an argument of its macro
			text.names.insert(text.name);
		}
		// the default of a column holds no query and no other text names it
		if (text.kind != "default of column") {
			versions.emplace_back(text, states[text.name]);
		}
	}
	// a name counts in every schema and wherever it stands
	vector<pair<reference<CatalogText>, reference<NameState>>> mentions;
	for (auto &text : texts) {
		for (auto &name : text.names) {
			auto entry = states.find(name);
			if (entry != states.end()) {
				mentions.emplace_back(text, entry->second);
			}
		}
	}
	bool changed = true;
	auto pass_on = [&](bool from, bool &to) {
		changed |= from && !to;
		to |= from;
	};
	while (changed) {
		changed = false;
		for (auto &version : versions) {
			pass_on(version.first.get().reads_history, version.second.get().reads_history);
			pass_on(version.second.get().serves_history, version.first.get().serves_history);
		}
		for (auto &mention : mentions) {
			auto &text = mention.first.get();
			auto &named = mention.second.get();
			pass_on(named.reads_history, text.reads_history);
			pass_on(text.reads_history || text.serves_history, named.serves_history);
		}
	}
}

} // namespace

//! Whether other transactions deleted from or compacted the table
static void GetOtherFileChanges(TableIndex table_id, const SnapshotChangeInformation &other_changes, bool &deleted,
                                bool &compacted) {
	deleted |= other_changes.tables_deleted_from.find(table_id) != other_changes.tables_deleted_from.end();
	compacted |= other_changes.tables_merge_adjacent.find(table_id) != other_changes.tables_merge_adjacent.end() ||
	             other_changes.tables_rewrite_delete.find(table_id) != other_changes.tables_rewrite_delete.end();
}

//! Whether other transactions deleted from or compacted one of the tables
static void GetOtherFileChanges(const set<TableIndex> &tables, const SnapshotChangeInformation &other_changes,
                                bool &deleted, bool &compacted) {
	for (auto &table_id : tables) {
		GetOtherFileChanges(table_id, other_changes, deleted, compacted);
	}
}

void DuckLakeTransactionState::PlanBranchMerge(DuckLakeBranchMerge &merge, const DuckLakeSnapshot &target_head,
                                               const std::function<DuckLakeInlinedTables()> &list_inlined_tables,
                                               const std::function<unique_ptr<QueryResult>(string)> &executor,
                                               const describe_macro_call_t &describe_macro_call) {
	auto &source = merge.source;
	auto target = merge.branch.parent_id.GetIndex();
	auto target_rows = DuckLakeBranchChain::OfBranch(target);
	auto fork = merge.branch.parent_branch_snapshot.GetIndex();
	auto &name = merge.branch.name;
	if (target_head.snapshot_id < fork) {
		ThrowMergeForkMissing(merge);
	}
	auto read = [&](const string &query, const string &content) {
		auto result = executor(query);
		result->ThrowIfError(StringUtil::Format("Failed to read %s for a merge from DuckLake: ", content));
		return result;
	};
	merge.snapshot_offset = target_head.snapshot_id - fork;
	merge.schema_version_offset = 0;
	auto own_rows = read(DuckLakeMetadataManager::BranchChangesQuery(source, fork, merge.head),
	                     "the snapshot changes of the branch");
	merge.snapshots = DuckLakeMetadataManager::ReadMergedSnapshots(*own_rows, merge.snapshot_offset);
	if (merge.head != fork && (merge.snapshots.empty() || merge.snapshots[0].source_snapshot != fork + 1)) {
		// the first changes row of a merge takes the key a commit of its target would take next, which orders the two
		throw InvalidInputException("Cannot %s branch \"%s\", its changes do not begin at snapshot %d, the one "
		                            "behind the snapshot it continues from",
		                            merge.Verb(), name, fork + 1);
	}
	auto own_committed = merge.head - fork;
	if (merge.snapshots.size() != own_committed) {
		// the count of one link: a snapshot of it without its changes row cannot be compared with the target
		throw InvalidInputException("Cannot %s branch \"%s\", it holds no changes row for %d of its %d snapshots "
		                            "since snapshot %d, which it continues from, so what they changed cannot be "
		                            "compared with %s",
		                            merge.Verb(), name, own_committed - merge.snapshots.size(), own_committed, fork,
		                            merge.Target());
	}
	vector<MergeSideSnapshot> own;
	for (auto &snapshot : merge.snapshots) {
		MergeSideSnapshot side;
		side.snapshot_id = snapshot.source_snapshot;
		side.changes = SnapshotChangeInformation::ParseChangesMade(snapshot.changes_made);
		own.push_back(std::move(side));
	}
	bool wrote_texts = false;
	for (const auto &side : own) {
		const auto &changes = side.changes;
		wrote_texts |= !changes.created_tables.empty() || !changes.created_scalar_macros.empty() ||
		               !changes.created_table_macros.empty() || !changes.altered_tables.empty() ||
		               !changes.altered_views.empty();
	}
	// no statement of the move changes an id or a time inside the query of a view, a macro or a default
	auto check_texts = [&](const string &refusal, idx_t last_kept, const char *moved_reads) {
		if (!wrote_texts) {
			return;
		}
		// the date of a time can be two days off between two time zones
		static constexpr int32_t TIME_ZONE_DAYS = 3;
		MovedSnapshots moved;
		moved.last_kept = last_kept;
		moved.last_given = merge.head + merge.snapshot_offset;
		moved.after_date = date_t::epoch();
		moved.before_date = Timestamp::GetDate(Timestamp::GetCurrentTimestamp()) + TIME_ZONE_DAYS;
		vector<CatalogText> texts;
		auto text_rows = read(DuckLakeMetadataManager::MergedVersionTextsQuery(merge),
		                      "the views, macros and defaults of the branch");
		for (auto &row : *text_rows) {
			CatalogText text;
			text.kind = row.GetValue<string>(0);
			text.name = row.GetValue<string>(1);
			text.sql = row.GetValue<string>(2);
			text.of_branch = row.GetValue<bool>(3);
			if (text.kind != "time of the fork") {
				texts.push_back(std::move(text));
			} else if (auto fork_date = DateOfTime(text.sql)) {
				moved.after_date = *fork_date - TIME_ZONE_DAYS;
			}
		}
		ReadBranchTexts(texts, moved);
		for (auto &text : texts) {
			// a text of main keeps its ids, and its times mean there what they meant before
			bool is_moved = text.holds_moved && (text.reads_history || text.serves_history);
			if (!text.of_branch || (!is_moved && !ReadsMovedVersion(text.sql, moved))) {
				continue;
			}
			// a rebase takes no branch that continues from commits a reset kept
			auto reset = merge.rebase ? "" : ", or reset the branch to a snapshot before them";
			throw NotImplementedException(
			    refusal + StringUtil::Format("the %s \"%s\" of the branch reads a table at %s the %s cannot judge: "
			                                 "drop or replace it and expire the snapshots of the branch that show it%s",
			                                 text.kind, text.name, moved_reads, merge.Verb(), reset));
		}
	};
	if (merge.snapshot_offset == 0) {
		// without a commit of main since the fork the snapshots keep their ids and get new times
		check_texts(StringUtil::Format("Cannot %s branch \"%s\" yet, ", merge.Verb(), name), merge.head,
		            "a time or a version");
	}
	if (source.Segments().size() > 1) {
		// a reader leaves out what lies above the cap of a row without a name and takes the nearest delete file
		map<idx_t, idx_t> next_file_ids;
		for (auto &kept : source.Segments()) {
			if (!kept.last_snapshot.IsValid()) {
				continue;
			}
			// a cap without its snapshot row leaves the id at zero, every file of the row then counts as written later
			auto &next_file_id = next_file_ids[kept.branch_id];
			auto cap_record =
			    read(DuckLakeMetadataManager::SnapshotRecordQuery(kept.branch_id, kept.last_snapshot.GetIndex()),
			         "the snapshot a reset kept");
			for (auto &row : *cap_record) {
				next_file_id = row.GetValue<idx_t>(1);
			}
		}
		bool deleted_twice = false;
		auto unmerged = read(DuckLakeMetadataManager::UnmergedKeptFilesQuery(source, next_file_ids),
		                     "the files of the commits a reset kept");
		for (auto &row : *unmerged) {
			if (row.GetValue<idx_t>(1) == 0) {
				continue;
			}
			if (row.GetValue<string>(0) == "undone") {
				throw NotImplementedException("Cannot merge branch \"%s\" yet, a file of the commits its reset kept "
				                              "holds rows or deletions of the commits the reset undid",
				                              name);
			}
			deleted_twice = true;
		}
		for (auto &table : list_inlined_tables().deletion_tables) {
			if (deleted_twice) {
				break;
			}
			// a delete file carries the inlined deletions its writer inherited, the merge would move both
			auto doubled = read(DuckLakeMetadataManager::KeptDeletionsUnderDeleteFilesQuery(table, source),
			                    "the inlined deletions of the commits a reset kept");
			for (auto &row : *doubled) {
				deleted_twice = deleted_twice || row.GetValue<idx_t>(0) > 0;
			}
		}
		if (deleted_twice) {
			throw NotImplementedException("Cannot merge branch \"%s\" yet, it deleted from a data file before and "
			                              "behind the snapshot it was reset to",
			                              name);
		}
	}
	// a call with answers collects every conflict as the list does, the tables that take main are left out
	bool answered = !merge.answers.empty();
	bool collect = merge.collect_conflicts || answered;
	auto left_out = merge.LeftOutTables();
	// the rows of a table that takes both are replayed, the rules that set them against rows of main are passed
	auto passed = merge.TablesWithAnswer(DuckLakeMergeAnswer::BOTH);
	// an attempt of a commit holds answers that its call checked against the same head of the branch
	bool check_answers = answered && !merge.commit_attempt;
	if (check_answers && (merge.snapshot_offset == 0 || merge.snapshots.empty())) {
		// nothing conflicts, so no answer names a conflict
		CheckMergeAnswers(merge, MergedTableChanges(), {});
	}
	if (merge.snapshot_offset == 0) {
		return;
	}
	string refusal = StringUtil::Format("Cannot %s branch \"%s\" yet, %s has committed since snapshot %d, which "
	                                    "the branch continues from, and ",
	                                    merge.Verb(), name, merge.Target(), fork);
	idx_t fork_next_file_id = 0;
	bool fork_found = false;
	auto fork_record = read(DuckLakeMetadataManager::SnapshotRecordQuery(target, fork), "the snapshot of the fork");
	for (auto &row : *fork_record) {
		merge.fork_schema_version = row.GetValue<idx_t>(0);
		merge.schema_version_offset = target_head.schema_version - merge.fork_schema_version;
		fork_next_file_id = row.GetValue<idx_t>(1);
		fork_found = true;
	}
	if (!fork_found) {
		throw InvalidInputException("Corrupt DuckLake - snapshot %d, which branch \"%s\" continues from, is gone", fork,
		                            name);
	}
	check_texts(refusal, fork, "a version above that snapshot or at one");
	auto inlined_tables = list_inlined_tables();
	set<string> deletion_tables;
	for (auto &table : inlined_tables.deletion_tables) {
		deletion_tables.insert(table.GetIdentifierName());
	}
	auto deletion_table_exists = [&](TableIndex table_id) {
		auto table = DuckLakeMetadataManager::InlinedFileDeletionTableName(table_id);
		return deletion_tables.find(table.GetIdentifierName()) != deletion_tables.end();
	};
	// a file that holds snapshot ids is written again with the ids its snapshots get behind the move
	auto count_rewritten_file = [&](idx_t begin_snapshot) {
		for (auto &snapshot : merge.snapshots) {
			if (snapshot.source_snapshot >= begin_snapshot) {
				snapshot.rewritten_files++;
				break;
			}
		}
	};
	auto data_files = read(DuckLakeMetadataManager::MergedDatedDataFilesQuery(source), "the data files of the branch");
	merge.data_files = DuckLakeMetadataManager::ReadMergedDatedDataFiles(*data_files);
	auto variant_columns =
	    read(DuckLakeMetadataManager::MergedVariantColumnsQuery(source), "the variant columns of the branch");
	map<idx_t, set<idx_t>> file_variant_columns;
	for (auto &row : *variant_columns) {
		file_variant_columns[row.GetValue<idx_t>(0)].insert(row.GetValue<idx_t>(1));
	}
	if (!left_out.empty()) {
		// a table that takes main keeps none of the files the branch wrote for it, so none is written again
		LeaveOutFiles(merge.data_files, left_out);
	}
	set<DataFileIndex> moved_data_files;
	for (auto &file : merge.data_files) {
		file.variant_columns = file_variant_columns[file.data_file_id.index];
		moved_data_files.insert(file.data_file_id);
		count_rewritten_file(file.begin_snapshot);
	}
	merge.delete_files = ReadMergedDeleteFiles(merge, deletion_table_exists, executor);
	if (!left_out.empty()) {
		LeaveOutFiles(merge.delete_files, left_out);
	}
	CheckMergedDeleteFileTables(merge, merge.delete_files);
	for (auto &file : merge.delete_files) {
		// a delete file names its data file inside
		file.data_file_moved = moved_data_files.find(file.data_file_id) != moved_data_files.end();
		if (file.HoldsSnapshots() || file.data_file_moved) {
			count_rewritten_file(file.begin_snapshot);
		}
	}
	if (own.empty()) {
		return;
	}
	// what the target committed since the fork, as the commits a transaction that began at the fork meets
	vector<MergeSideSnapshot> others;
	auto other_rows = read(DuckLakeMetadataManager::BranchChangesQuery(target_rows, fork, target_head.snapshot_id),
	                       "the snapshot changes of " + merge.Target());
	for (auto &snapshot : DuckLakeMetadataManager::ReadMergedSnapshots(*other_rows, 0)) {
		MergeSideSnapshot side;
		side.snapshot_id = snapshot.source_snapshot;
		side.changes_made = snapshot.changes_made;
		side.changes = SnapshotChangeInformation::ParseChangesMade(snapshot.changes_made);
		others.push_back(std::move(side));
	}
	auto committed = target_head.snapshot_id - fork;
	if (others.size() != committed) {
		// a snapshot of the target without its changes row cannot be compared with the branch
		throw InvalidInputException("Cannot %s branch \"%s\", %s holds no changes row for %d of its %d snapshots "
		                            "since snapshot %d, which the branch continues from, so what they changed cannot "
		                            "be compared with the branch",
		                            merge.Verb(), name, merge.Target(), committed - others.size(), committed, fork);
	}
	// a row counts for the snapshot of its side that wrote it, neither side is empty here
	auto side_snapshot = [&](idx_t branch_id, idx_t snapshot_id) -> MergeSideSnapshot & {
		return *FindSideSnapshot(source.Contains(branch_id, snapshot_id) ? own : others, snapshot_id);
	};
	auto table_rows =
	    read(DuckLakeMetadataManager::MergedVersionRowsQuery("ducklake_table", "table_id", source, target, fork),
	         "the table rows of both branches");
	for (auto &row : *table_rows) {
		side_snapshot(row.GetValue<idx_t>(2), row.GetValue<idx_t>(1))
		    .renamed_tables.insert(TableIndex(row.GetValue<idx_t>(0)));
	}
	auto view_rows =
	    read(DuckLakeMetadataManager::MergedVersionRowsQuery("ducklake_view", "view_id", source, target, fork),
	         "the view rows of both branches");
	for (auto &row : *view_rows) {
		side_snapshot(row.GetValue<idx_t>(2), row.GetValue<idx_t>(1))
		    .renamed_views.insert(TableIndex(row.GetValue<idx_t>(0)));
	}
	auto not_null_columns =
	    read(DuckLakeMetadataManager::MergedNotNullColumnsQuery(source), "the columns of the branch");
	for (auto &row : *not_null_columns) {
		side_snapshot(source.BranchId(), row.GetValue<idx_t>(1))
		    .tables_set_not_null.insert(TableIndex(row.GetValue<idx_t>(0)));
	}
	auto inlined_row_ends =
	    read(DuckLakeMetadataManager::MergedInlinedRowEndsQuery(source), "the inlined row ends of the branch");
	for (auto &row : *inlined_row_ends) {
		// main reads no row that was born on the branch, so it can neither end nor flush one
		if (row.GetValue<idx_t>(2) != source.BranchId()) {
			side_snapshot(source.BranchId(), row.GetValue<idx_t>(1))
			    .tables_deleted_inlined_rows.insert(TableIndex(row.GetValue<idx_t>(0)));
		}
	}
	// the data files each side deleted from or ended, the inlined deletions of the target apart as a commit reads them
	set<TableIndex> own_deleted_tables;
	SnapshotChangeInformation all_others;
	bool schemas_dropped = false;
	set<TableIndex> own_altered_tables;
	set<TableIndex> own_dropped_tables;
	set<MacroIndex> own_dropped_macros;
	set<MacroIndex> other_dropped_macros;
	for (auto &snapshot : own) {
		auto &changes = snapshot.changes;
		own_altered_tables.insert(changes.altered_tables.begin(), changes.altered_tables.end());
		own_dropped_tables.insert(changes.dropped_tables.begin(), changes.dropped_tables.end());
		if (describe_macro_call) {
			own_dropped_macros.insert(changes.dropped_scalar_macros.begin(), changes.dropped_scalar_macros.end());
		}
		own_deleted_tables.insert(changes.tables_deleted_from.begin(), changes.tables_deleted_from.end());
		own_deleted_tables.insert(changes.tables_deleted_inlined.begin(), changes.tables_deleted_inlined.end());
		schemas_dropped = schemas_dropped || !changes.dropped_schemas.empty();
	}
	for (auto &snapshot : others) {
		auto &changes = snapshot.changes;
		all_others.tables_deleted_from.insert(changes.tables_deleted_from.begin(), changes.tables_deleted_from.end());
		all_others.tables_deleted_inlined.insert(changes.tables_deleted_inlined.begin(),
		                                         changes.tables_deleted_inlined.end());
		all_others.tables_merge_adjacent.insert(changes.tables_merge_adjacent.begin(),
		                                        changes.tables_merge_adjacent.end());
		all_others.tables_rewrite_delete.insert(changes.tables_rewrite_delete.begin(),
		                                        changes.tables_rewrite_delete.end());
		all_others.altered_tables.insert(changes.altered_tables.begin(), changes.altered_tables.end());
		if (describe_macro_call) {
			other_dropped_macros.insert(changes.dropped_scalar_macros.begin(), changes.dropped_scalar_macros.end());
		}
		schemas_dropped = schemas_dropped || !changes.dropped_schemas.empty();
	}
	auto own_file_rows = read(DuckLakeMetadataManager::MergedFileChangesQuery(source, fork, 0),
	                          "the data files the branch deleted from");
	for (auto &row : *own_file_rows) {
		auto &snapshot = side_snapshot(source.BranchId(), row.GetValue<idx_t>(1));
		auto &dropped_tables = snapshot.changes.dropped_tables;
		TableIndex table_id(row.GetValue<idx_t>(2));
		// the drop of a table ends its files without a delete from them, an end names no delete file
		bool ended = row.IsNull(3);
		if (!ended || dropped_tables.find(table_id) == dropped_tables.end()) {
			snapshot.files.emplace(DataFileIndex(row.GetValue<idx_t>(0)), table_id);
		}
	}
	map<idx_t, idx_t> other_files;
	// the newest delete file of main on each of them
	map<idx_t, idx_t> other_delete_files;
	auto other_file_rows = read(DuckLakeMetadataManager::MergedFileChangesQuery(target_rows, fork, fork_next_file_id),
	                            "the data files " + merge.Target() + " deleted from");
	for (auto &row : *other_file_rows) {
		auto snapshot_id = row.GetValue<idx_t>(1);
		auto entry = other_files.insert(make_pair(row.GetValue<idx_t>(0), snapshot_id)).first;
		// the oldest commit above the fork that deleted from a file is the one a snapshot meets
		if (snapshot_id > fork && (entry->second <= fork || snapshot_id < entry->second)) {
			entry->second = snapshot_id;
		}
		if (!row.IsNull(3)) {
			auto &delete_file = other_delete_files[row.GetValue<idx_t>(0)];
			delete_file = MaxValue(delete_file, row.GetValue<idx_t>(3));
		}
	}
	// the next file id each snapshot of main above the fork recorded, read for a delete file that was dated back
	vector<pair<idx_t, idx_t>> other_file_ids;
	bool other_file_ids_read = false;
	// the oldest commit of main that lists a deletion from the table, up to the snapshot that bounds a delete file
	auto first_listed_deletion = [&](TableIndex table_id, idx_t delete_file_id) {
		if (!other_file_ids_read) {
			auto records = read(DuckLakeMetadataManager::SnapshotFileIdsQuery(target, fork), "the snapshots of main");
			for (auto &row : *records) {
				other_file_ids.emplace_back(row.GetValue<idx_t>(0), row.GetValue<idx_t>(1));
			}
			other_file_ids_read = true;
		}
		// the bound is the first snapshot main keeps whose record lies above the id of the delete file
		idx_t written = target_head.snapshot_id;
		for (const auto &record : other_file_ids) {
			if (record.second > delete_file_id) {
				written = record.first;
				break;
			}
		}
		for (const auto &other : others) {
			if (other.snapshot_id > written) {
				break;
			}
			const auto &inlined = other.changes.tables_deleted_inlined;
			bool deleted = inlined.find(table_id) != inlined.end();
			bool compacted = false;
			GetOtherFileChanges(table_id, other.changes, deleted, compacted);
			if (deleted) {
				return optional_idx(other.snapshot_id);
			}
		}
		return optional_idx();
	};
	map<idx_t, idx_t> other_inlined_files;
	// the inlined deletions each side made since the fork on the data files of a table, read once
	set<TableIndex> own_inlined_tables;
	auto read_own_inlined_files = [&](TableIndex table_id) {
		if (!deletion_table_exists(table_id) || !own_inlined_tables.insert(table_id).second) {
			return;
		}
		auto table = DuckLakeMetadataManager::InlinedFileDeletionTableName(table_id);
		auto own_inlined_rows = read(DuckLakeMetadataManager::MergedInlinedFileChangesQuery(table, source, fork),
		                             "the inlined deletions of the branch");
		for (auto &row : *own_inlined_rows) {
			side_snapshot(source.BranchId(), row.GetValue<idx_t>(1))
			    .files.emplace(DataFileIndex(row.GetValue<idx_t>(0)), table_id);
		}
	};
	set<TableIndex> other_inlined_tables;
	auto read_other_inlined_files = [&](TableIndex table_id) {
		if (!deletion_table_exists(table_id) || !other_inlined_tables.insert(table_id).second) {
			return;
		}
		auto table = DuckLakeMetadataManager::InlinedFileDeletionTableName(table_id);
		auto other_inlined_rows = read(DuckLakeMetadataManager::MergedInlinedFileChangesQuery(table, target_rows, fork),
		                               "the inlined deletions of " + merge.Target());
		for (auto &row : *other_inlined_rows) {
			// the rows come newest first, the oldest deletion of the target on a file is the one a snapshot meets
			other_inlined_files[row.GetValue<idx_t>(0)] = row.GetValue<idx_t>(1);
		}
	};
	for (auto &table_id : own_deleted_tables) {
		read_own_inlined_files(table_id);
		if (all_others.tables_deleted_inlined.find(table_id) != all_others.tables_deleted_inlined.end()) {
			read_other_inlined_files(table_id);
		}
	}
	// only a compaction of main removes the row of a data file the branch deleted from
	bool ignored_deleted = false;
	bool compacted_by_others = false;
	GetOtherFileChanges(own_deleted_tables, all_others, ignored_deleted, compacted_by_others);
	set<DataFileIndex> own_files;
	for (auto &snapshot : own) {
		for (auto &file : snapshot.files) {
			own_files.insert(file.first);
		}
	}
	// the data files among the given ones that have no row any more
	auto files_without_row = [&](set<DataFileIndex> files) {
		auto existing_files =
		    read(DuckLakeMetadataManager::GetExistingDataFilesSql(files), "the data files of " + merge.Target());
		for (auto &row : *existing_files) {
			files.erase(DataFileIndex(row.GetValue<idx_t>(0)));
		}
		return files;
	};
	set<DataFileIndex> compacted_files;
	bool compacted_files_read = compacted_by_others && !own_files.empty();
	if (compacted_files_read) {
		// a compaction removes the files it merged from the metadata
		compacted_files = files_without_row(own_files);
	}
	map<SchemaIndex, string> schema_keys;
	if (schemas_dropped || !own_dropped_tables.empty() || !own_dropped_macros.empty() ||
	    !other_dropped_macros.empty()) {
		auto schema_rows = read(DuckLakeMetadataManager::SchemaPathsQuery(), "the schemas");
		schema_keys = DuckLakeMetadataManager::ReadSchemaKeys(*schema_rows);
	}
	if (!own_dropped_tables.empty()) {
		// a dropped table is replaced if another table or view of the branch got a name that it had since the fork
		auto name_rows =
		    read(DuckLakeMetadataManager::MergedTableNamesQuery(source, merge.target_chain, fork, own_dropped_tables),
		         "the names of the tables of the branch");
		map<TableIndex, case_insensitive_set_t> dropped_paths;
		set<TableIndex> replaced_tables;
		for (auto &row : *name_rows) {
			if (row.IsNull(1) || row.IsNull(2)) {
				// a row that was written by hand can lack its schema or its name
				continue;
			}
			TableIndex table_id(row.GetValue<idx_t>(0));
			auto path = schema_keys[SchemaIndex(row.GetValue<idx_t>(1))] + "." +
			            SQLQuotedIdentifier::ToString(row.GetValue<Identifier>(2));
			if (row.GetValue<idx_t>(3) <= fork) {
				// the last of these rows holds the name at the fork
				dropped_paths[table_id] = {path};
				continue;
			}
			for (auto &dropped : dropped_paths) {
				if (dropped.first != table_id && dropped.second.find(path) != dropped.second.end()) {
					replaced_tables.insert(dropped.first);
				}
			}
			auto renamed = dropped_paths.find(table_id);
			if (renamed != dropped_paths.end()) {
				renamed->second.insert(path);
			}
		}
		for (auto &snapshot : own) {
			for (auto &table_id : snapshot.changes.dropped_tables) {
				if (replaced_tables.find(table_id) != replaced_tables.end()) {
					snapshot.replaced_tables.insert(table_id);
				}
			}
		}
	}
	auto find_lost_macros = [&](vector<MergeSideSnapshot> &side, const DuckLakeBranchChain &rows,
	                            const set<MacroIndex> &dropped_macros) {
		if (dropped_macros.empty()) {
			return;
		}
		auto macro_rows =
		    read(DuckLakeMetadataManager::MergedScalarMacrosQuery(rows, fork, dropped_macros), "the dropped macros");
		// the rows above the fork come first, the newest macro under a path and name stands for the one of the fork
		case_insensitive_map_t<MacroIndex> newest_macros;
		for (auto &row : *macro_rows) {
			auto name = row.GetValue<Identifier>(2);
			auto path = schema_keys[SchemaIndex(row.GetValue<idx_t>(1))] + "." + SQLQuotedIdentifier::ToString(name);
			auto newest_macro = newest_macros.emplace(path, MacroIndex(row.GetValue<idx_t>(0))).first->second;
			if (row.GetValue<idx_t>(3) > fork) {
				continue;
			}
			for (auto &snapshot : side) {
				auto &dropped = snapshot.changes.dropped_scalar_macros;
				if (dropped.find(newest_macro) != dropped.end()) {
					snapshot.lost_macros.insert(name);
				}
			}
		}
	};
	find_lost_macros(own, source, own_dropped_macros);
	find_lost_macros(others, target_rows, other_dropped_macros);
	// a drop of a macro is refused while a table calls it, the side that dropped it asked its own tables alone
	auto check_macro_calls = [&](const MergeSideSnapshot &dropping, const MergeSideSnapshot &calling, bool of_branch) {
		if (dropping.lost_macros.empty()) {
			return;
		}
		auto table_ids = calling.changes.altered_tables;
		table_ids.insert(calling.renamed_tables.begin(), calling.renamed_tables.end());
		for (auto &table_id : table_ids) {
			if (!of_branch && own_altered_tables.find(table_id) != own_altered_tables.end()) {
				// the branch can have taken the call out of the table
				continue;
			}
			auto macro_call = describe_macro_call(table_id, dropping.lost_macros, of_branch);
			if (!macro_call.empty()) {
				throw TransactionException(macro_call);
			}
		}
	};
	// the text of a rule a commit raised, without the words every conflict of a commit begins with
	auto rule_text = [&](const ErrorData &error) {
		auto message = error.RawMessage();
		string prefix = "Transaction conflict - ";
		if (StringUtil::StartsWith(message, prefix)) {
			message = message.substr(prefix.size());
		}
		return message;
	};
	auto describe = [&](idx_t other_snapshot, const string &rule) {
		return StringUtil::Format("snapshot %d of %s - %s", other_snapshot, merge.Target(), rule);
	};
	auto keep_conflict = [&](DuckLakeMergeConflict kept, idx_t source_snapshot, idx_t other_snapshot) {
		kept.first_source_snapshot = source_snapshot;
		kept.main_snapshot = other_snapshot;
		kept.source_snapshots.push_back(source_snapshot);
		kept.snapshots = 1;
		merge.conflicts.push_back(std::move(kept));
	};
	// a commit of the target with the key of an older one meets a snapshot as the older one does
	vector<const_reference<MergeSideSnapshot>> distinct_others;
	set<string> other_keys;
	for (const auto &other : others) {
		if (other_keys.insert(MergeSideKey(other)).second) {
			distinct_others.push_back(other);
		}
	}
	bool conflicts = false;
	// what is kept of a snapshot: each rule for a table once, and the first conflict of its other changes
	set<pair<TableIndex, idx_t>> kept_table_rules;
	TransactionChangeInformation rest;
	MergedTableChanges table_changes;
	// a snapshot without the rows of the tables with an answer, whose rules on rows are none of its conflicts
	TransactionChangeInformation replayed;
	vector<TableConflict> table_conflicts;
	set<TableIndex> conflict_tables;
	set<TableIndex> answered_tables = left_out;
	answered_tables.insert(passed.begin(), passed.end());
	// the commit of main that dropped a table with the answer both
	map<TableIndex, idx_t> passed_drops;
	for (idx_t i = 0; i < own.size(); i++) {
		auto &snapshot = own[i];
		auto &conflict = merge.snapshots[i].conflict;
		auto &conflict_table = merge.snapshots[i].conflict_table;
		idx_t conflict_snapshot = DConstants::INVALID_INDEX;
		auto changes = MergedSnapshotChanges(snapshot);
		bool rest_kept = false;
		if (collect) {
			kept_table_rules.clear();
			rest = WithoutTableRules(changes);
			table_changes.AddSnapshot(snapshot, changes, rest);
		}
		if (answered) {
			replayed = WithoutRowChanges(changes, answered_tables);
		}
		auto &checked = answered ? replayed : changes;
		for (const MergeSideSnapshot &other : distinct_others) {
			DuckLakeConflictChecks checks;
			checks.schemas = [&]() {
				CheckMergedSchemaConflicts(snapshot.changes, other.changes, schema_keys);
			};
			checks.files = []() {
			};
			checks.renames = [&]() {
				CheckRenameConflicts("table", snapshot.renamed_tables, changes.dropped_tables,
				                     other.changes.dropped_tables, other.changes.altered_tables, other.renamed_tables);
				// the drop of the branch ends no column, key or comment that main wrote since the fork
				ConflictCheck(changes.dropped_tables, "drop table", {{other.changes.altered_tables, "altered it"}});
				// the table or view in the place of a replaced one lacks what main wrote to it since the fork
				ConflictCheck(snapshot.replaced_tables, "drop table",
				              {{other.changes.inserted_tables, "inserted into it"},
				               {other.changes.tables_inserted_inlined, "inserted into it"},
				               {other.changes.tables_deleted_from, "deleted from it"},
				               {other.changes.tables_deleted_inlined, "deleted inlined data from it"}});
				CheckRenameConflicts("view", snapshot.renamed_views, changes.dropped_views, other.changes.dropped_views,
				                     other.changes.altered_views, other.renamed_views);
				// the drop of the branch ends no comment that main wrote since the fork
				ConflictCheck(changes.dropped_views, "drop view", {{other.changes.altered_views, "altered it"}});
				// a comment of the branch names the view by the name it had at the fork
				ConflictCheck(changes.altered_views, "alter view", {{other.renamed_views, "renamed it"}});
				check_macro_calls(snapshot, other, false);
				check_macro_calls(other, snapshot, true);
			};
			checks.tables_deleted_inlined_rows = snapshot.tables_deleted_inlined_rows;
			// a flush of main rehomes the ends a branch made on rows of main and moves nothing else of a branch
			checks.flush_meets_every_inlined_delete = false;
			// a merge replays the flush of versions its branch bore alone, a rebase keeps the conflict
			checks.flush_meets_inlined_writers = merge.rebase;
			// a branch merges files it added itself, which lie above every branch the target created since the fork
			checks.branches_read_merged_files = false;
			if (collect) {
				// commits of main come oldest first, so a rule is kept with the first commit that shows it
				table_conflicts = CollectTableConflicts(changes, other.changes);
				for (const auto &found : table_conflicts) {
					if (answered) {
						conflict_tables.insert(found.table_id);
					}
					if (!found.rule.get().takes_both && passed.find(found.table_id) != passed.end()) {
						passed_drops.emplace(found.table_id, other.snapshot_id);
					}
					if (merge.collect_conflicts && kept_table_rules.emplace(found.table_id, found.rule_order).second) {
						keep_conflict(TableMergeConflict(found), snapshot.snapshot_id, other.snapshot_id);
					}
				}
			}
			if (merge.collect_conflicts && !rest_kept) {
				try {
					CheckChangeConflicts(rest, other.changes, checks);
				} catch (TransactionException &ex) {
					DuckLakeMergeConflict kept;
					kept.rule = rule_text(ErrorData(ex));
					keep_conflict(std::move(kept), snapshot.snapshot_id, other.snapshot_id);
					rest_kept = true;
				}
			}
			if (!conflict.empty()) {
				// the walk goes on only to keep the conflicts with the later commits
				continue;
			}
			try {
				CheckChangeConflicts(checked, other.changes, checks);
			} catch (TransactionException &ex) {
				auto rule = rule_text(ErrorData(ex));
				conflict = describe(other.snapshot_id, rule);
				conflict_snapshot = other.snapshot_id;
				if (!collect) {
					break;
				}
				if (answered) {
					conflict_table = ConflictTable(table_conflicts, rule);
				}
			}
		}
		// the files meet everything the target committed since the fork, as the files of a commit do
		for (auto &entry : snapshot.files) {
			auto &file = entry.first;
			auto &table_id = entry.second;
			auto other_file = other_files.find(file.index);
			auto other_inlined_file = other_inlined_files.find(file.index);
			// a change of the file counts where the target lists a deletion or a compaction of its table
			bool deleted = false;
			bool compacted = false;
			GetOtherFileChanges(table_id, all_others, deleted, compacted);
			// a flush writes the deletions of inlined rows to a delete file without listing a delete
			deleted |= all_others.tables_deleted_inlined.find(table_id) != all_others.tables_deleted_inlined.end();
			string conflict_action;
			idx_t other_snapshot = target_head.snapshot_id;
			optional_idx other_change;
			if (other_file != other_files.end() && (deleted || compacted)) {
				other_change = other_file->second;
				if (other_file->second <= fork) {
					// a delete file that was dated back holds a deletion behind the fork only where main listed one
					other_change = first_listed_deletion(table_id, other_delete_files[file.index]);
				}
			}
			if (other_change.IsValid()) {
				conflict_action = deleted ? "deleted from it" : "compacted it";
				other_snapshot = other_change.GetIndex();
			} else if (compacted_files.find(file) != compacted_files.end()) {
				conflict_action = "compacted it";
			} else if (other_inlined_file != other_inlined_files.end()) {
				conflict_action = "deleted from it";
				other_snapshot = other_inlined_file->second;
			} else {
				continue;
			}
			if (other_inlined_file != other_inlined_files.end() && other_inlined_file->second < other_snapshot) {
				// an inlined deletion of the target on the file is the older of the two
				conflict_action = "deleted from it";
				other_snapshot = other_inlined_file->second;
			}
			if (merge.collect_conflicts) {
				DuckLakeMergeConflict kept;
				kept.unit = DuckLakeMergeConflictUnit::DATA_FILE;
				kept.table_id = table_id;
				kept.data_file_id = file;
				kept.rule = ConflictText(file, "delete from file", conflict_action.c_str());
				keep_conflict(std::move(kept), snapshot.snapshot_id, other_snapshot);
			}
			if (answered) {
				conflict_tables.insert(table_id);
				if (answered_tables.find(table_id) != answered_tables.end()) {
					// main takes the conflict of a data file with its table, both is refused by its test below
					continue;
				}
			}
			if (other_snapshot >= conflict_snapshot) {
				// an older commit of the target is the one the snapshot meets first
				continue;
			}
			conflict_snapshot = other_snapshot;
			conflict = describe(other_snapshot, ConflictText(file, "delete from file", conflict_action.c_str()));
			if (answered) {
				conflict_table = table_id;
			}
		}
		conflicts = conflicts || !conflict.empty();
	}
	if (merge.collect_conflicts) {
		GroupMergeConflicts(merge.conflicts);
	} else if (conflicts && !answered) {
		return;
	}
	if (collect) {
		// the list names a dropped table by its last name, a merge with answers writes no stats row for one
		for (auto &other : others) {
			for (auto &table_id : other.changes.dropped_tables) {
				merge.dropped_tables.emplace(table_id, other.snapshot_id);
			}
		}
	}
	for (auto &snapshot : own) {
		auto &changes = snapshot.changes;
		// a rebase refuses a flush and a rewrite of its branch, both refuse a compaction of an older version
		string obstacle;
		if (merge.rebase && !changes.tables_flushed_inlined.empty()) {
			obstacle = "flushed inlined data";
		} else if (!changes.tables_compacted.empty()) {
			obstacle = "lists a compaction of an older version";
		} else if (merge.rebase && !changes.tables_rewrite_delete.empty()) {
			obstacle = "rewrote data files";
		}
		if (!obstacle.empty()) {
			throw NotImplementedException(
			    refusal + StringUtil::Format("snapshot %d of the branch %s", snapshot.snapshot_id, obstacle));
		}
	}
	// the data files of main the branch ended that hold a row main added behind the fork, with the snapshot of the end
	map<DataFileIndex, idx_t> later_row_ends;
	bool later_row_ends_read = false;
	// the test of the answer both for a table, on the rows of both sides whatever their lists say
	auto both_obstacle = [&](TableIndex table_id) {
		MergeBothObstacle obstacle;
		if (all_others.altered_tables.find(table_id) != all_others.altered_tables.end()) {
			auto columns = read(DuckLakeMetadataManager::TargetNotNullColumnsQuery(table_id, source, target_rows, fork,
			                                                                       target_head.snapshot_id),
			                    "the columns main set NOT NULL");
			for (auto &row : *columns) {
				// without a count of the NULLs every file may hold one
				idx_t file_column = StoredStatsShowNulls(DuckLakeTypes::FromString(row.GetValue<string>(1))) ? 3 : 2;
				if (row.IsNull(file_column)) {
					continue;
				}
				obstacle.kind = MergeBothObstacle::Kind::NULL_VALUE;
				obstacle.column_name = row.GetValue<string>(0);
				obstacle.data_file_id = DataFileIndex(row.GetValue<idx_t>(file_column));
				return obstacle;
			}
		}
		read_own_inlined_files(table_id);
		// the data files of the table that the branch deleted from or ended, each with its first snapshot
		map<DataFileIndex, idx_t> files;
		set<DataFileIndex> file_ids;
		for (const auto &snapshot : own) {
			for (const auto &file : snapshot.files) {
				if (file.second == table_id && file_ids.insert(file.first).second) {
					files.emplace(file.first, snapshot.snapshot_id);
				}
			}
		}
		if (files.empty()) {
			return obstacle;
		}
		read_other_inlined_files(table_id);
		// the read of the compacted files holds the files the lists of the branch name
		bool rows_read =
		    compacted_files_read && std::includes(own_files.begin(), own_files.end(), file_ids.begin(), file_ids.end());
		auto missing_files = rows_read ? compacted_files : files_without_row(file_ids);
		for (const auto &file : files) {
			if (other_files.find(file.first.index) != other_files.end()) {
				obstacle.kind = MergeBothObstacle::Kind::FILE_CHANGE;
			} else if (other_inlined_files.find(file.first.index) != other_inlined_files.end()) {
				obstacle.kind = MergeBothObstacle::Kind::INLINED_DELETION;
			} else if (missing_files.find(file.first) != missing_files.end()) {
				obstacle.kind = MergeBothObstacle::Kind::NO_ROW;
			} else {
				continue;
			}
			obstacle.data_file_id = file.first;
			obstacle.source_snapshot = file.second;
			return obstacle;
		}
		if (!later_row_ends_read) {
			later_row_ends_read = true;
			auto ends =
			    read(DuckLakeMetadataManager::EndedLaterRowFilesQuery(source, fork), "the data files the branch ended");
			for (auto &row : *ends) {
				later_row_ends.emplace(DataFileIndex(row.GetValue<idx_t>(0)), row.GetValue<idx_t>(1));
			}
		}
		for (const auto &file : files) {
			auto end = later_row_ends.find(file.first);
			if (end != later_row_ends.end()) {
				// an end takes the whole file, the branch never read the rows main added to it behind the fork
				obstacle.kind = MergeBothObstacle::Kind::LATER_ROWS;
				obstacle.data_file_id = file.first;
				obstacle.source_snapshot = end->second;
				break;
			}
		}
		return obstacle;
	};
	// a file of the branch keeps the bounds of a column main retyped where their text holds at the new type
	auto note_altered_table = [&](TableIndex table_id) {
		if (all_others.altered_tables.find(table_id) == all_others.altered_tables.end()) {
			return;
		}
		auto &lost_bounds = merge.target_altered_tables[table_id];
		auto columns = read(
		    DuckLakeMetadataManager::TargetRetypedColumnsQuery(table_id, target_rows, fork, target_head.snapshot_id),
		    "the columns main retyped");
		for (auto &row : *columns) {
			if (!DuckLakeColumnStats::BoundsSurviveTypePromotion(DuckLakeTypes::FromString(row.GetValue<string>(1)),
			                                                     DuckLakeTypes::FromString(row.GetValue<string>(2)))) {
				lost_bounds.insert(FieldIndex(row.GetValue<idx_t>(0)));
			}
		}
	};
	if (answered) {
		if (check_answers) {
			CheckMergeAnswers(merge, table_changes, conflict_tables);
		}
		// a table takes both in the call and in every attempt of its commit, main may have committed between them
		for (auto &table_id : passed) {
			auto dropped = passed_drops.find(table_id);
			if (dropped != passed_drops.end()) {
				ThrowCannotTakeBoth(merge, table_id,
				                    StringUtil::Format("snapshot %d of main dropped it", dropped->second), false);
			}
			auto obstacle = both_obstacle(table_id);
			if (obstacle.kind == MergeBothObstacle::Kind::NONE) {
				note_altered_table(table_id);
				continue;
			}
			bool ended = false;
			if (obstacle.kind == MergeBothObstacle::Kind::FILE_CHANGE) {
				// the end events of main tell the end of the file from a delete file on it
				auto ends =
				    read(DuckLakeMetadataManager::EndedDataFilesQuery(target_rows, fork), "the data files main ended");
				for (auto &row : *ends) {
					ended = ended || row.GetValue<idx_t>(0) == obstacle.data_file_id.index;
				}
			}
			// main keeps its NOT NULL column until the user drops the constraint
			bool yet = obstacle.kind != MergeBothObstacle::Kind::NULL_VALUE;
			ThrowCannotTakeBoth(merge, table_id, BothObstacleText(obstacle, fork, ended), yet);
		}
		for (auto &snapshot : merge.snapshots) {
			// the list of a snapshot as it is replayed, and the tables of it that have an answer
			snapshot.changes_made = SnapshotChangeInformation::WithoutRowChanges(snapshot.changes_made, left_out);
			const auto &changed = table_changes.tables.at(snapshot.source_snapshot);
			std::set_intersection(changed.begin(), changed.end(), left_out.begin(), left_out.end(),
			                      std::inserter(snapshot.resolved_main, snapshot.resolved_main.end()));
			std::set_intersection(changed.begin(), changed.end(), passed.begin(), passed.end(),
			                      std::inserter(snapshot.resolved_both, snapshot.resolved_both.end()));
		}
		return;
	}
	// only a conflict with a table has answers, a plan that lists nothing keeps none
	bool table_conflict =
	    std::any_of(merge.conflicts.begin(), merge.conflicts.end(),
	                [](const DuckLakeMergeConflict &kept) { return kept.unit != DuckLakeMergeConflictUnit::OTHER; });
	if (!table_conflict) {
		return;
	}
	// the files the branch added are counted by their add events, no file is read
	auto file_events =
	    read(DuckLakeMetadataManager::MergedDataFilesQuery(source), "the data file events of the branch");
	for (auto &row : *file_events) {
		if (!row.GetValue<bool>(2)) {
			table_changes.data_files[TableIndex(row.GetValue<idx_t>(0))]++;
		}
	}
	for (auto &file : merge.delete_files) {
		table_changes.delete_files[file.table_id]++;
	}
	// the test is made once for each table with a rule that can take both
	set<TableIndex> tested_tables;
	set<TableIndex> both_tables;
	for (auto &kept : merge.conflicts) {
		if (kept.takes_both && tested_tables.insert(kept.table_id).second &&
		    both_obstacle(kept.table_id).kind == MergeBothObstacle::Kind::NONE) {
			both_tables.insert(kept.table_id);
		}
	}
	AnswerMergeConflicts(merge.conflicts, table_changes, both_tables);
}

//! Whether one of the inlined data tables holds a row of the segment
static bool HoldsInlinedRows(const vector<Identifier> &payloads, const DuckLakeBranchSegment &rows,
                             const std::function<unique_ptr<QueryResult>(string)> &executor) {
	for (auto &query : DuckLakeMetadataManager::BranchInlinedRowsQueries(payloads, rows)) {
		auto held = executor(query);
		held->ThrowIfError("Failed to read the inlined rows of a merged branch from DuckLake: ");
		for (auto &row : *held) {
			if (row.GetValue<bool>(0)) {
				return true;
			}
		}
	}
	return false;
}

void DuckLakeTransactionState::ReadMergedInlinedTables(DuckLakeBranchMerge &merge,
                                                       const DuckLakeInlinedTables &inlined_tables,
                                                       const std::function<bool(const Identifier &)> &table_exists,
                                                       const std::function<unique_ptr<QueryResult>(string)> &executor) {
	auto source = merge.branch.branch_id;
	auto fork = merge.branch.parent_branch_snapshot.GetIndex();
	auto &name = merge.branch.name;
	merge.inlined_tables.clear();
	for (auto &rows : merge.source.Segments()) {
		if (HoldsInlinedRows(inlined_tables.payloads, rows, executor)) {
			throw NotImplementedException("Cannot %s branch \"%s\" yet, an inlined data table of main holds rows of "
			                              "the branch",
			                              merge.Verb(), name);
		}
		if (rows.branch_id != source &&
		    HoldsInlinedRows(inlined_tables.BranchPayloads(rows.branch_id), rows, executor)) {
			// the rows of one row of the branch move, the row that holds its name
			throw NotImplementedException(
			    "Cannot merge branch \"%s\" yet, the commits its reset kept hold inlined rows", name);
		}
	}
	// a registration that stands twice names its table once
	const auto registered = inlined_tables.BranchPayloads(source);
	set<Identifier> table_names(registered.begin(), registered.end());
	for (const auto &table_name : table_names) {
		DuckLakeMergedInlinedTable table;
		table.table_name = table_name;
		optional_idx registrar;
		// the listing checked that the name carries its table, its schema version and its branch
		table.table_id = TableIndex(DuckLakeMetadataManager::ParseInlinedTableName(table_name.GetIdentifierName(),
		                                                                           table.schema_version, registrar)
		                                .GetIndex());
		if (!table_exists(table_name)) {
			throw InvalidInputException("Cannot %s branch \"%s\", its inlined data table %s is registered and "
			                            "does not exist",
			                            merge.Verb(), name, table_name.GetIdentifierName());
		}
		auto probe = executor(DuckLakeMetadataManager::MergedInlinedTableProbe(table_name, source, fork));
		probe->ThrowIfError("Failed to read an inlined data table of a merged branch from DuckLake: ");
		for (auto &row : *probe) {
			if (row.GetValue<bool>(1)) {
				throw InvalidInputException("Cannot %s branch \"%s\", its inlined data table %s holds a row that "
				                            "is not a row of the branch above its fork",
				                            merge.Verb(), name, table_name.GetIdentifierName());
			}
			table.holds_rows = row.GetValue<bool>(0);
		}
		if (table.holds_rows && !merge.rebase && !merge.LandsOnCommit()) {
			// a merge into another branch moves no inlined rows
			throw NotImplementedException("Cannot %s branch \"%s\" yet, it holds inlined rows", merge.Verb(), name);
		}
		merge.inlined_tables.push_back(std::move(table));
	}
}

void DuckLakeTransactionState::CheckMergedInlinedColumns(
    DuckLakeBranchMerge &merge, const DuckLakeBranchChain &chain, const DuckLakeSnapshot &target_snapshot,
    bool row_visibility, const std::function<unique_ptr<QueryResult>(DuckLakeSnapshot, string)> &executor) {
	auto head_snapshot = target_snapshot;
	head_snapshot.snapshot_id = merge.head;
	head_snapshot.schema_version = merge.schema_version;
	auto read = [&](const DuckLakeSnapshot &snapshot, string query) {
		auto rows = executor(snapshot, std::move(query));
		rows->ThrowIfError("Failed to read the columns of a table for a merge from DuckLake: ");
		return rows;
	};
	// the columns of a table by id, name, type and parent, a nested column counts with every field
	auto read_columns = [&](TableIndex table_id, const DuckLakeBranchChain &read_chain,
	                        const DuckLakeSnapshot &snapshot, optional_ptr<vector<Identifier>> top_level_columns) {
		set<string> columns;
		auto rows =
		    read(snapshot, DuckLakeMetadataManager::GetTableColumnSchemaSql(table_id, row_visibility, read_chain));
		for (const auto &row : *rows) {
			columns.insert(StringUtil::Format("%d %s %s %s", row.GetValue<idx_t>(0), row.GetValue<string>(1),
			                                  row.GetValue<string>(2), row.IsNull(3) ? "" : row.GetValue<string>(3)));
			if (top_level_columns && row.IsNull(3)) {
				top_level_columns->push_back(row.GetValue<Identifier>(1));
			}
		}
		return columns;
	};
	map<TableIndex, set<string>> target_columns;
	for (auto &table : merge.inlined_tables) {
		if (!table.holds_rows) {
			continue;
		}
		auto table_id = table.table_id;
		auto target = target_columns.find(table_id);
		if (target == target_columns.end()) {
			// the table of main that takes the rows is current, so its columns are those main reads
			auto columns = read_columns(table_id, DuckLakeBranchChain::Main(), target_snapshot, nullptr);
			target = target_columns.emplace(table_id, std::move(columns)).first;
		}
		// the table was bound at the columns an attach of the branch at its head reads it with
		auto bound_snapshot = head_snapshot;
		auto bound =
		    read(head_snapshot,
		         DuckLakeMetadataManager::VersionSnapshotSql(chain, table_id, table.schema_version, head_snapshot));
		for (const auto &row : *bound) {
			bound_snapshot.snapshot_id = row.GetValue<idx_t>(0);
		}
		if (read_columns(table_id, chain, bound_snapshot, table.columns) != target->second) {
			throw NotImplementedException("Cannot merge branch \"%s\" yet, its inlined rows of table %d do not have "
			                              "the columns main reads the table with",
			                              merge.branch.name, table_id.index);
		}
	}
}

void DuckLakeTransactionState::ThrowMergeConflict(const DuckLakeBranchMerge &merge) {
	for (auto &snapshot : merge.snapshots) {
		if (snapshot.conflict.empty()) {
			continue;
		}
		string tail;
		if (merge.commit_attempt) {
			// the call left no conflict without an answer, so this one came behind it
			if (snapshot.conflict_table.IsValid()) {
				tail = StringUtil::Format(". Table %d had no conflict at the call", snapshot.conflict_table.index);
			}
			tail += ". Run the dry run again, in a new transaction";
		}
		throw TransactionException("Transaction conflict - attempting to %s branch \"%s\" - but its snapshot %d "
		                           "meets %s%s",
		                           merge.Verb(), merge.branch.name, snapshot.source_snapshot, snapshot.conflict, tail);
	}
}

void DuckLakeTransactionState::ThrowMergeForkMissing(const DuckLakeBranchMerge &merge) {
	throw InvalidInputException("Corrupt DuckLake - branch \"%s\" continues from snapshot %d, which %s does not hold",
	                            merge.branch.name, merge.branch.parent_branch_snapshot.GetIndex(), merge.Target());
}

void DuckLakeTransactionState::CheckBranchForksExist(const DuckLakeCommitContext &context) const {
	if (new_branches.empty()) {
		return;
	}
	vector<pair<idx_t, idx_t>> forks;
	for (auto &branch : new_branches) {
		forks.emplace_back(branch.parent_id.GetIndex(), branch.parent_branch_snapshot.GetIndex());
	}
	auto existing = ExistingSnapshots(context.conflict_query_executor, forks);
	for (auto &branch : new_branches) {
		auto fork = make_pair(branch.parent_id.GetIndex(), branch.parent_branch_snapshot.GetIndex());
		if (existing.find(fork) == existing.end()) {
			bool reset = ResetsBranch(branch.name);
			if (reset) {
				// the snapshot of a reset also leaves with its branch, the rows of now tell that from an expiry
				RecheckBranchConflicts(context);
			}
			throw TransactionException("Transaction conflict - attempting to %s branch %s %s snapshot %d"
			                           " - but another transaction has expired the snapshot",
			                           reset ? "reset" : "create", branch.name, reset ? "to" : "at", fork.second);
		}
	}
}

map<idx_t, unique_ptr<DuckLakeSnapshot>>
DuckLakeTransactionState::ParentHeads(const DuckLakeCommitContext &context) const {
	map<idx_t, unique_ptr<DuckLakeSnapshot>> heads;
	for (auto &branch : new_branches) {
		auto parent_id = branch.parent_id.GetIndex();
		// no head is read of a parent this commit drops or resets, nor for a reset whose parent held no name
		if (parent_id != 0 && !DuckLakeBranchChain::FindBranch(dropped_branches, parent_id) &&
		    (!ResetsBranch(branch.name) || branch.parent_named)) {
			heads.emplace(parent_id, nullptr);
		}
	}
	for (auto &branch : merged_branches) {
		// a merge into a branch other than main is planned at the head of that branch
		auto parent_id = branch.parent_id.GetIndex();
		if (parent_id != 0) {
			heads.emplace(parent_id, nullptr);
		}
	}
	for (auto &head : heads) {
		auto result = context.conflict_query_executor(DuckLakeMetadataManager::NewestOwnSnapshotRowQuery(head.first));
		head.second = DuckLakeMetadataManager::ParseSnapshot(*result);
	}
	return heads;
}

map<idx_t, DuckLakeSnapshot>
DuckLakeTransactionState::ParentRecords(const vector<DuckLakeBranchInfo> &branches,
                                        const map<idx_t, unique_ptr<DuckLakeSnapshot>> &heads) const {
	map<idx_t, DuckLakeSnapshot> records;
	if (new_branches.empty()) {
		// a head read for a merge takes no record here
		return records;
	}
	for (auto &head : heads) {
		auto branch_id = head.first;
		auto parent = DuckLakeBranchChain::FindBranch(branches, branch_id);
		if (!parent || parent->name.empty()) {
			// nothing commits on a row that is gone or holds no name, so it takes no snapshot
			continue;
		}
		if (!head.second) {
			// LCOV_EXCL_START
			auto child = std::find_if(new_branches.begin(), new_branches.end(), [&](const DuckLakeBranchInfo &branch) {
				return branch.parent_id.GetIndex() == branch_id;
			});
			throw InvalidInputException("Corrupt DuckLake - branch %llu holds no snapshot, but a new branch continues "
			                            "from its snapshot %llu",
			                            branch_id, child->parent_branch_snapshot.GetIndex());
			// LCOV_EXCL_STOP
		}
		// a commit that takes no id of its branch stores the counters of the snapshot it continues
		auto record = *head.second;
		record.snapshot_id++;
		records.emplace(branch_id, record);
	}
	return records;
}

idx_t DuckLakeTransactionState::AllocateBranchIds(const DuckLakeCommitContext &context,
                                                  const vector<DuckLakeBranchInfo> &branches) const {
	// an id is one above the highest id a branch holds or a dropped branch held
	idx_t highest_id = 0;
	for (auto &branch : branches) {
		highest_id = MaxValue(highest_id, branch.branch_id);
	}
	// the changes rows a drop leaves hold the id of its branch
	auto changes_branches =
	    context.conflict_query_executor("SELECT MAX(branch_id) FROM {METADATA_CATALOG}.ducklake_snapshot_changes;");
	for (auto &row : *changes_branches) {
		if (!row.IsNull(0)) {
			highest_id = MaxValue(highest_id, row.GetValue<idx_t>(0));
		}
	}
	return highest_id + 1;
}

map<idx_t, idx_t> DuckLakeTransactionState::DroppedBranchKeys(const DuckLakeCommitContext &context,
                                                              const vector<DuckLakeBranchInfo> &branches,
                                                              const set<idx_t> &deleted_ids,
                                                              bool &deleted_holds_snapshot) const {
	map<idx_t, idx_t> keys;
	deleted_holds_snapshot = false;
	for (auto &dropped : dropped_branches) {
		// the newest snapshot the branch holds, or else the snapshot it continues from
		auto head = DuckLakeBranchChain::FindBranch(branches, dropped.branch_id)->parent_branch_snapshot;
		auto result =
		    context.conflict_query_executor(DuckLakeMetadataManager::NewestOwnSnapshotQuery(dropped.branch_id));
		bool branch_holds_snapshot = false;
		for (auto &row : *result) {
			if (!row.IsNull(0)) {
				head = row.GetValue<idx_t>(0);
				branch_holds_snapshot = true;
			}
		}
		if (branch_holds_snapshot && deleted_ids.find(dropped.branch_id) != deleted_ids.end()) {
			// a retired branch keeps its files
			deleted_holds_snapshot = true;
		}
		auto reset_head = reset_branch_heads.find(dropped.branch_id);
		if (branch_holds_snapshot && reset_head != reset_branch_heads.end() && head.GetIndex() != reset_head->second) {
			// a reset removes the commits its call read and no commit that landed behind them
			auto conflict = StringUtil::Format("committed snapshot %d on it", head.GetIndex());
			ThrowNameConflict(dropped.name, "reset branch", conflict.c_str());
		}
		// a branch row without either takes the first key
		keys[dropped.branch_id] = head.IsValid() ? head.GetIndex() + 1 : 0;
	}
	return keys;
}

string DuckLakeTransactionState::WriteDroppedBranchContents(const DuckLakeCommitContext &context) const {
	// what a branch committed leaves with its row, a retired row keeps it, a swept row can hold snapshots of its own
	bool sweeps_nameless_row = false;
	vector<idx_t> branch_ids;
	// the dropped rows lead in the order of their calls, the swept rows follow
	for (auto &branch : dropped_branches) {
		if (deleted_branches.find(branch.branch_id) != deleted_branches.end()) {
			branch_ids.push_back(branch.branch_id);
		}
	}
	for (auto &branch_id : deleted_branches) {
		if (!DuckLakeBranchChain::FindBranch(dropped_branches, branch_id)) {
			branch_ids.push_back(branch_id);
			sweeps_nameless_row = true;
		}
	}
	if (branch_ids.empty() || (!sweeps_nameless_row && !deleted_branch_holds_snapshot)) {
		// a branch without a snapshot of its own committed nothing
		return string();
	}
	// every attempt lists again, a commit of a dropped branch since the last listing takes the key of the drop
	auto result = DropBranchFilesSql(context.list_branch_files(branch_ids, merged_kept_commits), context);
	result += context.drop_branch_child_rows(branch_ids, merged_kept_commits);
	return result;
}

string DuckLakeTransactionState::DropBranchFilesSql(const DuckLakeBranchFiles &files,
                                                    const DuckLakeCommitContext &context) const {
	set<TableIndex> tables;
	for (auto &file : files.data_files) {
		tables.insert(file.table_id);
	}
	for (auto &file : files.delete_files) {
		tables.insert(file.table_id);
	}
	unordered_map<idx_t, string> table_paths;
	DuckLakeMetadataManager::GetPathsForTables(tables, vector<DuckLakeTableInfo>(), context.get_table_path,
	                                           context.query_metadata, data_path, separator, table_paths);
	auto resolved_paths = [&](const vector<DuckLakeBranchFile> &listed) {
		vector<DuckLakePath> result;
		result.reserve(listed.size());
		for (auto &file : listed) {
			auto path =
			    DuckLakeMetadataManager::FromRelativePath(file.path, table_paths[file.table_id.index], separator);
			result.push_back(DuckLakeMetadataManager::GetRelativePath(path, data_path, separator));
		}
		return result;
	};
	return DuckLakeMetadataManager::DropBranchFiles(files, resolved_paths(files.data_files),
	                                                resolved_paths(files.delete_files));
}

string DuckLakeTransactionState::LeftOutTablesSql(const DuckLakeBranchMerge &merge,
                                                  const DuckLakeCommitContext &context) const {
	auto left_out = merge.LeftOutTables();
	if (left_out.empty()) {
		return string();
	}
	vector<idx_t> branch_rows;
	for (const auto &rows : merge.source.Segments()) {
		if (rows.last_snapshot.IsValid()) {
			branch_rows.push_back(rows.branch_id);
		}
	}
	// the files of the commits a reset undid go with the row that holds them
	set<DataFileIndex> undone_files;
	if (!branch_rows.empty()) {
		auto undone = context.list_branch_files(branch_rows, merged_kept_commits);
		for (auto listed : {&undone.data_files, &undone.delete_files}) {
			for (const auto &file : *listed) {
				undone_files.insert(file.id);
			}
		}
	}
	// the files the branch added to these tables go as the files of a dropped branch go
	branch_rows.push_back(merge.branch.branch_id);
	auto files = context.list_branch_files(branch_rows, {});
	auto passed_over = [&](const DuckLakeBranchFile &file) {
		return left_out.find(file.table_id) == left_out.end() || undone_files.find(file.id) != undone_files.end();
	};
	for (auto listed : {&files.data_files, &files.delete_files}) {
		listed->erase(std::remove_if(listed->begin(), listed->end(), passed_over), listed->end());
	}
	return DuckLakeMetadataManager::LeaveOutBranchTablesSql(merge.branch.branch_id, left_out) +
	       DropBranchFilesSql(files, context);
}

namespace {

template <class T>
void AddChangeInfo(DuckLakeCommitState &commit_state, vector<string> &changes_made, const set<T> &changes,
                   const string &change_type) {
	for (auto &entry : changes) {
		changes_made.push_back(change_type + ":" + to_string(commit_state.GetTableId(entry).index));
	}
}

void AddCreatedChangeInfo(vector<string> &changes_made,
                          const case_insensitive_map_t<reference_set_t<CatalogEntry>> &created_entries,
                          const string &change_type) {
	for (auto &entry : created_entries) {
		for (auto &created_entry : entry.second) {
			auto &catalog_entry = created_entry.get();
			auto entry_type = catalog_entry.type == CatalogType::VIEW_ENTRY ? "created_view" : change_type;
			changes_made.push_back(entry_type + ":" + entry.first + "." +
			                       SQLQuotedIdentifier::ToString(catalog_entry.name));
		}
	}
}

} // namespace

string DuckLakeTransactionState::WriteSnapshotChanges(DuckLakeCommitState &commit_state,
                                                      TransactionChangeInformation &changes,
                                                      const DuckLakeCommitContext &context) const {
	// re-add all inserted tables - transaction-local table identifiers should have been converted at this stage
	AddDataChanges(changes, commit_state);
	vector<string> changes_made;
	for (auto &entry : changes.dropped_schemas) {
		changes_made.push_back("dropped_schema:" + to_string(entry.first.index));
	}
	AddChangeInfo(commit_state, changes_made, changes.dropped_tables, "dropped_table");
	AddChangeInfo(commit_state, changes_made, changes.dropped_views, "dropped_view");
	for (auto &created_schema : changes.created_schemas) {
		changes_made.push_back("created_schema:" + created_schema.first);
	}
	AddCreatedChangeInfo(changes_made, changes.created_tables, "created_table");
	AddCreatedChangeInfo(changes_made, changes.created_scalar_macros, "created_scalar_macro");
	AddCreatedChangeInfo(changes_made, changes.created_table_macros, "created_table_macro");
	for (auto &entry : changes.dropped_scalar_macros) {
		changes_made.push_back("dropped_scalar_macro:" + to_string(entry.index));
	}
	for (auto &entry : changes.dropped_table_macros) {
		changes_made.push_back("dropped_table_macro:" + to_string(entry.index));
	}
	AddChangeInfo(commit_state, changes_made, changes.tables_inserted_into, "inserted_into_table");
	AddChangeInfo(commit_state, changes_made, changes.tables_deleted_from, "deleted_from_table");
	if (context.commit_chain.OnBranch()) {
		// a merge and a rebase check the deletes a branch tried against the inserts of the branch it continues from
		set<TableIndex> delete_attempted;
		for (auto &table_id : changes.tables_delete_attempted) {
			// a delete that ended inlined rows of the table is listed as an inlined delete
			if (changes.tables_deleted_from.find(table_id) == changes.tables_deleted_from.end() &&
			    changes.tables_deleted_inlined.find(table_id) == changes.tables_deleted_inlined.end()) {
				delete_attempted.insert(table_id);
			}
		}
		AddChangeInfo(commit_state, changes_made, delete_attempted, "delete_attempted_on_table");
	}
	AddChangeInfo(commit_state, changes_made, changes.altered_tables, "altered_table");
	AddChangeInfo(commit_state, changes_made, changes.altered_views, "altered_view");
	AddChangeInfo(commit_state, changes_made, changes.tables_inserted_inlined, "inlined_insert");
	AddChangeInfo(commit_state, changes_made, changes.tables_deleted_inlined, "inlined_delete");
	AddChangeInfo(commit_state, changes_made, changes.tables_flushed_inlined, "inline_flush");
	bool has_compaction = !changes.tables_merge_adjacent.empty() || !changes.tables_rewrite_delete.empty();
	if (has_compaction && !changes_made.empty()) {
		throw InvalidInputException("Transactions can either make changes OR perform compaction - not both");
	}
	AddChangeInfo(commit_state, changes_made, changes.tables_merge_adjacent, "merge_adjacent");
	AddChangeInfo(commit_state, changes_made, changes.tables_rewrite_delete, "rewrite_delete");
	for (auto &name : changes.created_snapshot_tags) {
		changes_made.push_back("created_tag:" + SQLQuotedIdentifier::ToString(name));
	}
	for (auto &name : changes.dropped_snapshot_tags) {
		changes_made.push_back("dropped_tag:" + SQLQuotedIdentifier::ToString(name));
	}
	for (auto &name : changes.created_branches) {
		changes_made.push_back("created_branch:" + SQLQuotedIdentifier::ToString(name));
	}
	for (auto &name : changes.dropped_branches) {
		changes_made.push_back("dropped_branch:" + SQLQuotedIdentifier::ToString(name));
	}
	for (auto &name : changes.merged_branches) {
		changes_made.push_back("merged_branch:" + SQLQuotedIdentifier::ToString(name));
	}
	AddChangeInfo(commit_state, changes_made, changes.tables_resolved_main, "resolved_main");
	AddChangeInfo(commit_state, changes_made, changes.tables_resolved_both, "resolved_both");
	for (auto &snapshot_id : changes.expired_snapshots) {
		changes_made.push_back("expired_snapshot:" + to_string(snapshot_id));
	}
	for (auto &commit : picked_commits) {
		for (auto id = commit.snapshot.snapshot_id; commit.revert && id <= commit.Last().snapshot.snapshot_id; id++) {
			changes_made.push_back("reverted_snapshot:" + to_string(id));
		}
	}
	SnapshotChangeInfo change_info;
	change_info.changes_made = StringUtil::Join(changes_made, ",");
	return DuckLakeMetadataManager::WriteSnapshotChangesSql(change_info, commit_info, context.SupportsBranching());
}

string DuckLakeTransactionState::WriteParentRecordSnapshots(const DuckLakeSnapshot &commit_snapshot) const {
	string result;
	for (auto record : parent_records) {
		if (keeps_merged_branch) {
			// the record takes the next ids of the commit, as the snapshots that land below it do
			record.second.next_catalog_id = commit_snapshot.next_catalog_id;
			record.second.next_file_id = commit_snapshot.next_file_id;
		}
		result +=
		    DuckLakeMetadataManager::FillSnapshotIds(record.second, DuckLakeMetadataManager::InsertSnapshotSql(true));
	}
	return result;
}

string DuckLakeTransactionState::WriteParentRecordChanges() const {
	string result;
	for (auto &record : parent_records) {
		vector<string> changes_made;
		for (auto &branch : created_branches) {
			if (branch.parent_id.GetIndex() == record.first) {
				changes_made.push_back("created_branch:" + SQLQuotedIdentifier::ToString(branch.name));
			}
		}
		SnapshotChangeInfo change_info;
		change_info.changes_made = StringUtil::Join(changes_made, ",");
		result += DuckLakeMetadataManager::FillSnapshotIds(
		    record.second, DuckLakeMetadataManager::WriteSnapshotChangesSql(change_info, commit_info, true));
	}
	return result;
}

//! Replaces a field queued by this transaction, which keeps the children queued for it
static void ReplaceQueuedField(DuckLakeColumnInfo &field, const DuckLakeColumnInfo &replacement) {
	auto children = std::move(field.children);
	field = replacement;
	field.children = std::move(children);
}

static bool UpdateNestedField(vector<DuckLakeColumnInfo> &fields, FieldIndex parent_id, FieldIndex field_id,
                              optional_ptr<const DuckLakeColumnInfo> replacement,
                              optional_ptr<DuckLakeNewColumn> removed) {
	for (idx_t i = 0; i < fields.size(); i++) {
		if (fields[i].id == field_id) {
			if (replacement) {
				ReplaceQueuedField(fields[i], *replacement);
			} else {
				if (removed) {
					removed->column_info = std::move(fields[i]);
					removed->parent_idx = parent_id.IsValid() ? optional_idx(parent_id.index) : optional_idx();
				}
				fields.erase(fields.begin() + i);
			}
			return true;
		}
		if (UpdateNestedField(fields[i].children, fields[i].id, field_id, replacement, removed)) {
			return true;
		}
	}
	return false;
}

//! Replaces or removes a field nested in a column that the transaction adds, since it is written with that column
static bool UpdateNestedAddedField(NewTableInfo &result, const unordered_map<idx_t, idx_t> &txn_added_fields,
                                   FieldIndex field_id, optional_ptr<const DuckLakeColumnInfo> replacement,
                                   optional_ptr<DuckLakeNewColumn> removed = nullptr) {
	for (auto &entry : txn_added_fields) {
		auto &column = result.new_columns[entry.second];
		if (UpdateNestedField(column.column_info.children, column.column_info.id, field_id, replacement, removed)) {
			if (removed) {
				removed->table_id = column.table_id;
			}
			return true;
		}
	}
	return false;
}

//! Finds a field of a column list by its id
static optional_ptr<const DuckLakeColumnInfo> FindNestedField(const vector<DuckLakeColumnInfo> &fields,
                                                              FieldIndex field_id) {
	for (auto &field : fields) {
		if (field.id == field_id) {
			return &field;
		}
		auto nested = FindNestedField(field.children, field_id);
		if (nested) {
			return nested;
		}
	}
	return nullptr;
}

//! A column of a created table is replaced in place, so its files can hold a type no version row records any more
static void RecordRetypedCreatedColumns(DuckLakeCommitState &commit_state, const NewTableInfo &result,
                                        optional_idx created_table, TableIndex table_id,
                                        const ColumnChangeInfo &change_info) {
	auto &columns = result.new_tables[created_table.GetIndex()].columns;
	auto float_type = DuckLakeTypes::ToString(LogicalType::FLOAT);
	auto double_type = DuckLakeTypes::ToString(LogicalType::DOUBLE);
	for (auto &new_field : change_info.new_fields) {
		auto old_field = FindNestedField(columns, new_field.column_info.id);
		if (!old_field || old_field->type == new_field.column_info.type) {
			continue;
		}
		// the bounds of a widened FLOAT column are rewritten with its files
		if (old_field->type == float_type && new_field.column_info.type == double_type) {
			continue;
		}
		if (DuckLakeColumnStats::BoundsSurviveTypePromotion(DuckLakeTypes::FromString(old_field->type),
		                                                    DuckLakeTypes::FromString(new_field.column_info.type))) {
			continue;
		}
		commit_state.retyped_created_columns[table_id].insert(new_field.column_info.id);
	}
}

//! Replaces or removes a field of a table the transaction creates, since it is written with that table
static bool UpdateCreatedTableField(NewTableInfo &result, optional_idx created_table, FieldIndex field_id,
                                    optional_ptr<const DuckLakeColumnInfo> replacement,
                                    optional_ptr<DuckLakeNewColumn> removed = nullptr) {
	if (!created_table.IsValid()) {
		return false;
	}
	auto &table = result.new_tables[created_table.GetIndex()];
	if (!UpdateNestedField(table.columns, FieldIndex(), field_id, replacement, removed)) {
		return false;
	}
	if (removed) {
		removed->table_id = table.id;
	}
	return true;
}

static void CancelOrDropField(TableIndex table_id, FieldIndex field_id, bool readded, NewTableInfo &result,
                              unordered_map<idx_t, idx_t> &txn_added_fields, optional_idx created_table) {
	DuckLakeNewColumn nested_field;
	if (UpdateNestedAddedField(result, txn_added_fields, field_id, nullptr, nested_field)) {
		if (!readded) {
			result.dropped_new_columns.push_back(std::move(nested_field));
		}
		return;
	}
	DuckLakeNewColumn created_field;
	if (UpdateCreatedTableField(result, created_table, field_id, nullptr, created_field)) {
		if (!readded) {
			// files written in this transaction can hold the field id, so it stays taken like that of an added column
			result.dropped_new_columns.push_back(std::move(created_field));
		}
		return;
	}
	auto it = txn_added_fields.find(field_id.index);
	if (it != txn_added_fields.end()) {
		auto erased_idx = it->second;
		if (!readded) {
			// files written in this transaction can hold the field ids, so they stay taken
			result.dropped_new_columns.push_back(std::move(result.new_columns[erased_idx]));
		}
		result.new_columns.erase(result.new_columns.begin() + erased_idx);
		txn_added_fields.erase(it);
		for (auto &entry : txn_added_fields) {
			if (entry.second > erased_idx) {
				entry.second--;
			}
		}
		return;
	}
	// Column was not added in the same transaction, we emit a drop.
	DuckLakeDroppedColumn dropped_col;
	dropped_col.table_id = table_id;
	dropped_col.field_id = field_id;
	result.dropped_columns.push_back(dropped_col);
}

template <typename T>
static void RenameEmittedEntry(vector<T> &entries, TableIndex remapped_id, const Identifier &new_name) {
	for (auto &entry : entries) {
		if (entry.id == remapped_id) {
			entry.name = new_name;
			return;
		}
	}
}

static void HandleChangedFields(TableIndex table_id, const ColumnChangeInfo &change_info, NewTableInfo &result,
                                unordered_map<idx_t, idx_t> &txn_added_fields, optional_idx created_table) {
	auto &new_fields = change_info.new_fields;
	auto is_readded = [&](const FieldIndex &field_id) {
		return std::any_of(new_fields.begin(), new_fields.end(), [&](const DuckLakeNewColumn &new_col) {
			return new_col.column_info.id.index == field_id.index;
		});
	};
	unordered_set<idx_t> replaced_fields;
	for (auto &new_col_info : change_info.new_fields) {
		if (UpdateNestedAddedField(result, txn_added_fields, new_col_info.column_info.id, new_col_info.column_info) ||
		    UpdateCreatedTableField(result, created_table, new_col_info.column_info.id, new_col_info.column_info)) {
			replaced_fields.insert(new_col_info.column_info.id.index);
		}
	}
	for (auto &dropped_field_id : change_info.dropped_fields) {
		if (!replaced_fields.count(dropped_field_id.index)) {
			CancelOrDropField(table_id, dropped_field_id, is_readded(dropped_field_id), result, txn_added_fields,
			                  created_table);
		}
	}
	for (auto &new_col_info : change_info.new_fields) {
		if (replaced_fields.count(new_col_info.column_info.id.index)) {
			continue;
		}
		DuckLakeNewColumn new_column;
		new_column.table_id = table_id;
		new_column.column_info = new_col_info.column_info;
		new_column.parent_idx = new_col_info.parent_idx;
		txn_added_fields[new_col_info.column_info.id.index] = result.new_columns.size();
		result.new_columns.push_back(std::move(new_column));
	}
	// A field that is dropped without being re-added under the same field id in the same change
	// (i.e. an actual DROP COLUMN, not a rename/alter type) ceases to exist - discard any column
	// tags queued for it in this transaction; already-committed tags are expired when writing the
	// dropped columns (GH #1310).
	for (auto &dropped_field_id : change_info.dropped_fields) {
		if (is_readded(dropped_field_id)) {
			continue;
		}
		result.new_column_tags.erase(std::remove_if(result.new_column_tags.begin(), result.new_column_tags.end(),
		                                            [&](const DuckLakeColumnTagInfo &tag) {
			                                            return tag.table_id.index == table_id.index &&
			                                                   tag.field_index.index == dropped_field_id.index;
		                                            }),
		                             result.new_column_tags.end());
	}
}

//! DuckLake types carry no child types, so nested types are stored as types of the macro dialect
static string MacroParameterTypeToString(const LogicalType &type) {
	if (!DuckLakeTypes::IsNested(type)) {
		return DuckLakeTypes::ToString(type);
	}
	// child types are stored as DuckLake types so they can be bound without a connection
	auto ducklake_type = TypeVisitor::VisitReplace(type, [](const LogicalType &child) {
		return DuckLakeTypes::IsNested(child) ? child : DuckLakeTypes::FromString(DuckLakeTypes::ToString(child));
	});
	return ducklake_type.ToString();
}

DuckLakeMacroInfo DuckLakeTransactionState::GetMacroInfo(const MacroCatalogEntry &macro_entry) {
	DuckLakeMacroInfo new_macro_info;
	new_macro_info.macro_name = macro_entry.name;
	// Let's do the implementations
	for (const auto &impl : macro_entry.macros) {
		DuckLakeMacroImplementation macro_impl;
		macro_impl.dialect = "duckdb";
		switch (impl->type) {
		case MacroType::SCALAR_MACRO: {
			macro_impl.type = "scalar";
			auto &scalar_macro = impl->Cast<ScalarMacroFunction>();
			macro_impl.sql = scalar_macro.expression->ToString();
			break;
		}
		case MacroType::TABLE_MACRO: {
			macro_impl.type = "table";
			auto &table_macro = impl->Cast<TableMacroFunction>();
			macro_impl.sql = table_macro.query_node->ToString();
			break;
		}
		default:
			throw NotImplementedException("Unsupported macro type");
		}
		// Let's do the parameters
		for (idx_t i = 0; i < impl->parameters.size(); i++) {
			DuckLakeMacroParameters parameter;
			parameter.parameter_name = impl->parameters[i]->GetName();
			parameter.parameter_type = MacroParameterTypeToString(impl->types[i]);
			auto default_it = impl->default_parameters.find(parameter.parameter_name);
			if (default_it != impl->default_parameters.end()) {
				Value default_value;
				if (DuckLakeUtil::TryGetMacroDefaultLiteral(*default_it->second, default_value)) {
					parameter.default_value = default_value.ToString();
					parameter.default_value_type = DuckLakeTypes::ToString(default_value.type());
				} else {
					parameter.default_value = default_it->second->ToString();
					parameter.default_value_type = "expression";
				}
			} else {
				parameter.default_value_type = "unknown";
			}

			macro_impl.parameters.push_back(std::move(parameter));
		}
		new_macro_info.implementations.push_back(std::move(macro_impl));
	}
	return new_macro_info;
}

static void GetNewMacroInfo(DuckLakeCommitState &commit_state, reference<CatalogEntry> entry, NewMacroInfo &result) {
	auto &macro_entry = entry.get().Cast<MacroCatalogEntry>();
	auto &ducklake_schema = macro_entry.schema.Cast<DuckLakeSchemaEntry>();
	auto new_macro_info = DuckLakeTransactionState::GetMacroInfo(macro_entry);
	new_macro_info.macro_id = MacroIndex(commit_state.TakeCatalogId());
	commit_state.AddNewEntry(macro_entry, new_macro_info.macro_id.index);
	new_macro_info.schema_id = commit_state.GetSchemaId(ducklake_schema);
	result.new_macros.push_back(std::move(new_macro_info));
}

DuckLakeFileInfo DuckLakeTransactionState::GetNewDataFile(const DuckLakeDataFile &file,
                                                          DuckLakeCommitState &commit_state, TableIndex table_id,
                                                          optional_idx row_id_start) {
	auto data_file = DuckLakeTransaction::BuildDataFileInfo(file, commit_state, table_id, row_id_start);
	commit_state.PrepareFloatBounds(table_id, data_file.column_stats);
	commit_state.ClearRetypedCreatedBounds(table_id, data_file.column_stats);
	commit_state.RemapPartitionId(data_file.partition_id);
	if (data_file.partition_id.IsValid() &&
	    data_file.partition_id.GetIndex() >= DuckLakeConstants::TRANSACTION_LOCAL_ID_START) {
		throw InternalException("Cannot commit data file with transaction-local partition id");
	}
	commit_state.RemapMappingIndex(data_file.mapping_id);
	return data_file;
}

NewNameMapInfo DuckLakeTransactionState::GetNewNameMaps(DuckLakeCommitState &commit_state) {
	NewNameMapInfo result;
	auto &committed_mapping_indexes = commit_state.committed_mapping_indexes;
	for (auto &entry : new_name_maps.name_maps) {
		// generate a new mapping id
		auto local_map_id = entry.first;
		auto &mapping = *entry.second;
		MappingIndex new_map_id(commit_state.TakeFileId());

		DuckLakeColumnMappingInfo map_info;
		map_info.table_id = commit_state.GetTableId(mapping.table_id);
		map_info.mapping_id = new_map_id;
		map_info.map_type = "map_by_name";
		if (IsTransactionLocal(map_info.table_id)) {
			throw InternalException("table_id should be rewritten to non-transaction local before");
		}
		map_info.map_columns = mapping.FlattenColumns();
		result.new_column_mappings.push_back(std::move(map_info));

		committed_mapping_indexes[local_map_id] = new_map_id;
	}
	return result;
}

vector<DuckLakeDeleteFileInfo>
DuckLakeTransactionState::GetNewDeleteFiles(DuckLakeCommitState &commit_state,
                                            vector<DuckLakeOverwrittenDeleteFile> &overwritten_delete_files) const {
	vector<DuckLakeDeleteFileInfo> result;
	auto commit_branch_id = commit_state.commit_snapshot.branch_id;
	// handle delete files made to existing files
	for (auto &entry : local_changes.Changes()) {
		auto table_id = commit_state.GetTableId(entry.first);
		auto &table_changes = entry.second;
		for (auto &file_entry : table_changes.new_delete_files) {
			for (auto &file : file_entry.second) {
				auto &overwritten_file = file.overwritten_delete_file;
				bool overwrites_file = overwritten_file.delete_file_id.IsValid();
				if (overwrites_file && overwritten_file.branch_id != commit_branch_id) {
					// LCOV_EXCL_START
					throw InvalidInputException("A commit cannot replace the delete file of another branch");
					// LCOV_EXCL_STOP
				}
				auto delete_file = DuckLakeTransaction::GetNewDeleteFile(table_id, commit_state, file);
				bool decides_begin = commit_branch_id != 0 && file.source == DeleteFileSource::REGULAR;
				if (decides_begin) {
					// the delete file of a branch begins at the commit unless it replaces a file in place
					delete_file.begin_snapshot = optional_idx();
				}
				if (overwrites_file) {
					// track the old delete file for deletion from metadata and disk
					overwritten_delete_files.push_back(overwritten_file);
					if (decides_begin) {
						delete_file.begin_snapshot = overwritten_file.begin_snapshot;
					}
				}
				result.push_back(std::move(delete_file));
			}
		}
	}
	// handle any delete files that were added to data files that are ALSO added in this transaction
	for (auto &entry : commit_state.local_delete_files) {
		auto table_id = commit_state.GetTableId(entry.first);
		for (auto &file : entry.second) {
			if (file.overwritten_delete_file.delete_file_id.IsValid()) {
				throw InternalException("Local delete files should not overwrite files");
			}
			auto delete_file = DuckLakeTransaction::GetNewDeleteFile(table_id, commit_state, file);
			result.push_back(std::move(delete_file));
		}
	}
	return result;
}

vector<DuckLakeDeletedInlinedDataInfo>
DuckLakeTransactionState::GetNewInlinedDeletes(DuckLakeCommitState &commit_state) const {
	vector<DuckLakeDeletedInlinedDataInfo> result;
	for (auto &entry : local_changes.Changes()) {
		auto table_id = commit_state.GetTableId(entry.first);
		auto &table_changes = entry.second;
		for (auto &delete_entry : table_changes.new_inlined_data_deletes) {
			DuckLakeDeletedInlinedDataInfo info;
			info.table_id = table_id;
			info.table_name = delete_entry.first;
			auto &rows = delete_entry.second->rows;
			info.deleted_row_ids.assign(rows.begin(), rows.end());
			result.push_back(std::move(info));
		}
	}
	return result;
}

vector<DuckLakeInlinedFileDeletionInfo>
DuckLakeTransactionState::GetNewInlinedFileDeletes(DuckLakeCommitState &commit_state) {
	vector<DuckLakeInlinedFileDeletionInfo> result;
	for (auto &entry : local_changes.Changes()) {
		auto table_id = commit_state.GetTableId(entry.first);
		auto &table_changes = entry.second;
		auto &own_deletes = table_changes.new_inlined_file_deletes;
		bool has_own_deletes = own_deletes && !own_deletes->file_deletes.empty();
		auto rehomed = commit_state.rehomed_file_deletions.find(table_id);
		bool has_rehomed_deletes = rehomed != commit_state.rehomed_file_deletions.end();
		if (!has_own_deletes && !has_rehomed_deletes) {
			continue;
		}
		DuckLakeInlinedFileDeletionInfo info;
		info.table_id = table_id;
		if (has_own_deletes) {
			// copied, not moved, the data must survive commit retries in FlushChanges
			info.file_deletions.file_deletes = own_deletes->file_deletes;
		}
		if (has_rehomed_deletes) {
			// the ends other branches wrote on the rows a flush of this commit moved
			info.rehomed_deletions = rehomed->second;
		}
		result.push_back(std::move(info));
	}
	return result;
}

CompactionInformation DuckLakeTransactionState::GetCompactionChanges(DuckLakeCommitState &commit_state,
                                                                     CompactionType type) {
	auto &commit_snapshot = commit_state.commit_snapshot;
	CompactionInformation result;
	for (auto &entry : local_changes.Changes()) {
		auto table_id = entry.first;
		auto &table_changes = entry.second;
		for (auto &compaction : table_changes.compactions) {
			if (type != compaction.type) {
				continue;
			}
			bool has_new_files = !compaction.written_files.empty();

			// determine the shared snapshot bounds for the output file(s)
			idx_t output_begin_snapshot = 0;
			optional_idx output_max_partial_snapshot;
			if (has_new_files) {
				switch (type) {
				case CompactionType::REWRITE_DELETES:
					output_begin_snapshot = commit_snapshot.snapshot_id;
					break;
				case CompactionType::MERGE_ADJACENT_TABLES: {
					// track the max partial snapshot across all source files
					optional_idx merged_max_partial_snapshot;
					idx_t first_begin_snapshot = compaction.source_files[0].file.begin_snapshot;
					for (auto &compacted_file : compaction.source_files) {
						idx_t file_max_snapshot = compacted_file.max_partial_file_snapshot.IsValid()
						                              ? compacted_file.max_partial_file_snapshot.GetIndex()
						                              : compacted_file.file.begin_snapshot;
						if (!merged_max_partial_snapshot.IsValid() ||
						    file_max_snapshot > merged_max_partial_snapshot.GetIndex()) {
							merged_max_partial_snapshot = file_max_snapshot;
						}
					}
					// use the first source file's begin_snapshot for proper time travel support
					output_begin_snapshot = first_begin_snapshot;
					if (compaction.source_files.size() > 1) {
						output_max_partial_snapshot = merged_max_partial_snapshot;
					}
					break;
				}
				default:
					// LCOV_EXCL_START
					throw InternalException(
					    "DuckLakeTransactionState::GetCompactionChanges Compaction type is invalid");
					// LCOV_EXCL_STOP
				}
			}

			vector<DuckLakeFileInfo> output_files;
			optional_idx first_new_id;
			idx_t output_row_count = 0;
			for (auto &written_file : compaction.written_files) {
				optional_idx file_row_id_start;
				if (compaction.row_id_start.IsValid()) {
					file_row_id_start = compaction.row_id_start.GetIndex() + output_row_count;
				}
				auto new_file = GetNewDataFile(written_file, commit_state, table_id, file_row_id_start);
				new_file.begin_snapshot = output_begin_snapshot;
				if (output_max_partial_snapshot.IsValid()) {
					new_file.max_partial_file_snapshot = output_max_partial_snapshot;
				}
				if (!first_new_id.IsValid()) {
					first_new_id = new_file.id.index;
				}
				output_row_count += new_file.row_count;
				output_files.push_back(std::move(new_file));
			}

			idx_t row_id_limit = 0;
			for (auto &compacted_file : compaction.source_files) {
				row_id_limit += compacted_file.file.row_count;
				if (!compacted_file.delete_files.empty()) {
					row_id_limit -= compacted_file.delete_files.back().row_count;
				}
				row_id_limit -= compacted_file.inlined_file_deletions.size();
				DuckLakeCompactedFileInfo file_info;
				file_info.path = compacted_file.file.data.path;
				file_info.source_id = compacted_file.file.id;
				file_info.table_index = table_id;
				file_info.rewrite_snapshot = commit_snapshot.snapshot_id;
				if (has_new_files) {
					file_info.new_id = DataFileIndex(first_new_id.GetIndex());
				}

				if (!compacted_file.delete_files.empty()) {
					file_info.delete_file_path = compacted_file.delete_files.back().data.path;
					file_info.delete_file_id = compacted_file.delete_files.back().delete_file_id;
					file_info.start_snapshot = compacted_file.file.begin_snapshot;
					file_info.delete_file_start_snapshot = commit_snapshot.snapshot_id;
					file_info.delete_file_end_snapshot = compacted_file.delete_files.back().end_snapshot;
				}
				result.compacted_files.push_back(std::move(file_info));
			}
			if (has_new_files && row_id_limit > output_row_count) {
				// LCOV_EXCL_START
				throw InternalException("Compaction error - live source rows (%llu) exceed output rows (%llu)",
				                        row_id_limit, output_row_count);
				// LCOV_EXCL_STOP
			}
			if (!has_new_files && row_id_limit != 0) {
				// LCOV_EXCL_START
				throw InternalException(
				    "Compaction error - compaction without output file must have zero live source rows (got %llu)",
				    row_id_limit);
				// LCOV_EXCL_STOP
			}
			for (auto &new_file : output_files) {
				result.new_files.push_back(std::move(new_file));
			}
		}
	}
	return result;
}

static bool IsFoldableScalarType(const LogicalType &type) {
	if (type.IsNumeric() || type.IsTemporal()) {
		return true;
	}
	auto id = type.id();
	return id == LogicalTypeId::VARCHAR || id == LogicalTypeId::BOOLEAN;
}

static identifier_set_t ReadInlinedTablesBeforeSchemaChange(TableIndex table_id, DuckLakeSnapshot snapshot,
                                                            const DuckLakeCommitContext &context) {
	identifier_set_t result;
	auto tables = context.query_metadata_with_snapshot(
	    snapshot, DuckLakeMetadataManager::GetInlinedTablesBeforeSchemaChangeSql(
	                  table_id, context.SupportsRowVisibility(), DuckLakeBranchChain::Main()));
	tables->ThrowIfError("Failed to read the inlined data tables from DuckLake: ");
	for (auto &row : *tables) {
		auto inlined_table_name = row.GetValue<Identifier>(0);
		if (context.SupportsRowVisibility()) {
			DuckLakeMetadataManager::VerifyInlinedTableName(inlined_table_name, table_id, 0);
		}
		result.insert(inlined_table_name);
	}
	return result;
}

//! The top-level columns of each inlined table of `table_id` at the schema version it was written with
static map<Identifier, map<FieldIndex, DuckLakeColumnSchemaEntry>>
ReadInlinedTableColumns(TableIndex table_id, const DuckLakeCommitContext &context) {
	map<Identifier, map<FieldIndex, DuckLakeColumnSchemaEntry>> result;
	// a commit runs on a complete layout, which has the lineage columns
	auto columns = context.query_metadata(DuckLakeMetadataManager::GetInlinedTableColumnsSql(
	    table_id.index, context.SupportsRowVisibility(), DuckLakeBranchChain::Main(), true));
	columns->ThrowIfError("Failed to read the columns of the inlined data tables from DuckLake: ");
	for (auto &row : *columns) {
		auto inlined_table_name = row.GetValue<Identifier>(0);
		if (context.SupportsRowVisibility()) {
			DuckLakeMetadataManager::VerifyInlinedTableName(inlined_table_name, table_id, 0);
		}
		FieldIndex field_index(AsIdx(row, 3));
		DuckLakeColumnSchemaEntry column {field_index, row.GetValue<Identifier>(1),
		                                  DuckLakeTypes::FromString(row.GetValue<string>(2)), true};
		result[inlined_table_name].emplace(field_index, std::move(column));
	}
	return result;
}

static void CountInlinedRows(const vector<Identifier> &inlined_table_names, DuckLakeSnapshot snapshot,
                             const DuckLakeCommitContext &context, idx_t &stored_rows, idx_t &live_rows) {
	stored_rows = 0;
	live_rows = 0;
	for (auto &inlined_table_name : inlined_table_names) {
		auto sql = DuckLakeMetadataManager::GetInlinedRowCountsSql(inlined_table_name, context.InlinedColNames(),
		                                                           context.SupportsRowVisibility());
		auto result = context.query_metadata_with_snapshot(snapshot, sql);
		result->ThrowIfError("Failed to read the inlined row counts from DuckLake: ");
		for (auto &row : *result) {
			stored_rows += row.GetValue<idx_t>(0);
			live_rows += row.GetValue<idx_t>(1);
		}
	}
}

//! The select list that counts the rows of an inlined data table and reads the bounds of each of its columns
static string InlinedAggregatesSelectList(const vector<reference<const DuckLakeColumnSchemaEntry>> &sources,
                                          const DuckLakeCommitContext &context) {
	string select_list = "COUNT(*)";
	for (auto &source : sources) {
		auto &source_type = source.get().column_type;
		auto col_expr =
		    context.cast_inlined_column(SQLQuotedIdentifier::ToString(source.get().column_name), source_type);
		bool is_float = source_type.IsFloating();
		string nan_expr =
		    is_float ? StringUtil::Format("COALESCE(BOOL_OR(isnan(%s)), false)", col_expr) : string("false");
		// text bounds are in binary order, whatever the default collation of the session that runs the query
		auto bound_expr = col_expr;
		if (source_type.id() == LogicalTypeId::VARCHAR) {
			// COLLATE takes VARCHAR itself, a type over it like JSON is cast first
			bound_expr = DuckLakeUtil::WithBinaryCollation(source_type.HasAlias() ? col_expr + "::VARCHAR" : col_expr);
		}
		select_list += StringUtil::Format(", MIN(%s)::VARCHAR, MAX(%s)::VARCHAR, COUNT(%s), %s", bound_expr, bound_expr,
		                                  col_expr, nan_expr);
	}
	return select_list;
}

//! Folds a row of such aggregates into the stats of a table and returns the rows it counted
static idx_t MergeInlinedAggregates(const QueryResultRow &row, const vector<DuckLakeColumnSchemaEntry> &columns,
                                    const vector<reference<const DuckLakeColumnSchemaEntry>> &sources,
                                    DuckLakeTableStats &target) {
	auto total = AsIdx(row, 0);
	if (total == 0) {
		return 0;
	}
	idx_t col_offset = 1;
	for (idx_t col_idx = 0; col_idx < columns.size(); col_idx++) {
		auto &col = columns[col_idx];
		auto &source_type = sources[col_idx].get().column_type;
		bool is_float = source_type.IsFloating();
		bool contains_nan = OptBoolFalse(row, col_offset + 3);
		DuckLakeColumnStats col_stats(col.column_type);
		auto non_null = AsIdx(row, col_offset + 2);
		col_stats.has_num_values = true;
		col_stats.num_values = total;
		col_stats.has_null_count = true;
		col_stats.null_count = total - non_null;
		if (is_float) {
			col_stats.has_contains_nan = true;
			col_stats.contains_nan = contains_nan;
		}
		// bounds of an older type are only kept when they read back exactly as the current type
		bool keep_bounds = source_type == col.column_type ||
		                   DuckLakeColumnStats::BoundsSurviveTypePromotion(source_type, col.column_type);
		// do not record float min/max if NaN is present (matches the parquet stats behaviour)
		if (keep_bounds && !(is_float && contains_nan)) {
			col_stats.has_min = TryReadValue(row, col_offset, col_stats.min);
			col_stats.min_is_exact = col_stats.has_min;
			col_stats.has_max = TryReadValue(row, col_offset + 1, col_stats.max);
			col_stats.max_is_exact = col_stats.has_max;
		}
		target.MergeStats(col.field_index, col_stats);
		col_offset += 4;
	}
	return total;
}

bool DuckLakeTransactionState::TryMergeInlinedStats(TableIndex table_id,
                                                    const vector<DuckLakeColumnSchemaEntry> &columns,
                                                    const vector<Identifier> &inlined_table_names,
                                                    DuckLakeSnapshot snapshot, DuckLakeTableStats &target,
                                                    const DuckLakeCommitContext &context) {
	// exact inlined bounds are only computed for top-level foldable scalar columns
	for (auto &col : columns) {
		if (!IsFoldableScalarType(col.column_type)) {
			return false;
		}
	}
	auto older_tables = ReadInlinedTablesBeforeSchemaChange(table_id, snapshot, context);
	map<Identifier, map<FieldIndex, DuckLakeColumnSchemaEntry>> older_columns;
	if (!older_tables.empty()) {
		older_columns = ReadInlinedTableColumns(table_id, context);
	}
	for (auto &inlined_table_name : inlined_table_names) {
		vector<reference<const DuckLakeColumnSchemaEntry>> sources(columns.begin(), columns.end());
		if (older_tables.find(inlined_table_name) != older_tables.end()) {
			// an older inlined table has the names and types of its own schema, and lacks columns added later
			auto &table_columns = older_columns[inlined_table_name];
			for (idx_t col_idx = 0; col_idx < columns.size(); col_idx++) {
				auto source = table_columns.find(columns[col_idx].field_index);
				if (source == table_columns.end() || !IsFoldableScalarType(source->second.column_type)) {
					return false;
				}
				sources[col_idx] = source->second;
			}
		}
		// one aggregate query with the row count and the bounds, count and NaN flag of every column
		auto select_list = InlinedAggregatesSelectList(sources, context);
		auto sql = DuckLakeMetadataManager::ReadInlinedDataAggregatesSql(
		    inlined_table_name, select_list, context.InlinedColNames(), context.SupportsRowVisibility());
		auto result = context.query_metadata_with_snapshot(snapshot, sql);
		result->ThrowIfError("Failed to read inlined-data aggregates from DuckLake: ");
		for (auto &row : *result) {
			MergeInlinedAggregates(row, columns, sources, target);
			break;
		}
	}
	return true;
}

//! The field ids of `table_id`'s skip_stats_columns option, read from the metadata rather than the catalog so
//! the server-side commit resolves it too. Only roots matter here: step 3 of the recompute merges inlined stats,
//! which TryMergeInlinedStats only produces for scalar roots.
static set<FieldIndex> ReadSkippedStatsFields(TableIndex table_id, const DuckLakeCommitContext &context) {
	set<FieldIndex> result;
	auto query = StringUtil::Format("SELECT value FROM {METADATA_CATALOG}.ducklake_metadata "
	                                "WHERE key='skip_stats_columns' AND scope='table' AND scope_id=%d;",
	                                table_id.index);
	auto stats_option = context.query_metadata(query);
	stats_option->ThrowIfError("Failed to read the skip_stats_columns option from DuckLake: ");
	for (auto &row : *stats_option) {
		if (row.IsNull(0)) {
			// LCOV_EXCL_START
			continue;
			// LCOV_EXCL_STOP
		}
		for (auto &entry : StringUtil::Split(row.GetValue<string>(0), ',')) {
			idx_t field_index;
			if (TryCast::Operation<string_t, idx_t>(string_t(entry), field_index)) {
				result.insert(FieldIndex(field_index));
			}
		}
	}
	return result;
}

//! The stats of a column of a file in a row of the file column stats of a table
static DuckLakeColumnStats ReadFileColumnStats(const QueryResultRow &row, const LogicalType &type, bool has_exactness) {
	DuckLakeColumnStats col_stats(type);
	if (!row.IsNull(4) && !row.IsNull(5)) {
		col_stats.has_num_values = true;
		col_stats.num_values = AsIdx(row, 4) + AsIdx(row, 5);
		col_stats.has_null_count = true;
		col_stats.null_count = AsIdx(row, 5);
	}
	col_stats.has_min = TryReadValue(row, 6, col_stats.min);
	col_stats.has_max = TryReadValue(row, 7, col_stats.max);
	col_stats.has_contains_nan = TryReadValue(row, 8, col_stats.contains_nan);
	if (!row.IsNull(9) && col_stats.extra_stats) {
		col_stats.extra_stats->Deserialize(row.GetValue<string>(9));
	}
	if (has_exactness) {
		col_stats.min_is_exact = OptBoolFalse(row, 10);
		col_stats.max_is_exact = OptBoolFalse(row, 11);
	}
	return col_stats;
}

bool DuckLakeTransactionState::TryRecomputeGlobalStats(TableIndex table_id, DuckLakeSnapshot snapshot,
                                                       const CompactionInformation &rewrite_changes,
                                                       const set<DataFileIndex> &removed_source_ids,
                                                       const DuckLakeCommitContext &context, bool &deleted_rows_remain,
                                                       idx_t dropped_row_count, DuckLakeTableStats &new_stats) {
	deleted_rows_remain = false;
	if (!context.KeepsTableStats()) {
		// a rewrite on a branch recomputes none
		return false;
	}
	if (tables_changed_by_others.find(table_id) != tables_changed_by_others.end()) {
		return false; // the stats below are read at the transaction snapshot, which misses the other commits
	}
	auto columns = context.get_table_column_schema(table_id);
	if (columns.empty()) {
		// no schema visible at the commit snapshot
		// LCOV_EXCL_START
		return false;
		// LCOV_EXCL_STOP
	}
	auto current_stats = context.get_table_stats(table_id);
	if (!current_stats) {
		// no committed stats row exists yet - the UPDATE path of UpdateGlobalTableStats only refreshes existing rows
		// LCOV_EXCL_START
		return false;
		// LCOV_EXCL_STOP
	}

	// Build a field_index -> column_type map for the per-file stats merge below. `columns` is the full flattened
	// schema (roots + nested leaves), so per-file stats keyed by a nested-leaf FieldIndex resolve here too - without
	// the leaves, an un-rewritten file's nested-leaf stats would be dropped and the global min/max corrupted.
	map<FieldIndex, LogicalType> type_by_field;
	for (auto &col : columns) {
		type_by_field.insert(make_pair(col.field_index, col.column_type));
	}

	new_stats = DuckLakeTableStats();
	new_stats.next_row_id = current_stats->next_row_id; // monotonic - carried forward, never recomputed
	idx_t parquet_gross_rows = 0;

	// 1. Merge the per-file stats of the post-rewrite parquet files = (pre-commit visible files - removed) + new files.
	auto result = context.query_metadata_with_snapshot(
	    snapshot, DuckLakeMetadataManager::ReadFileColumnStatsForTableSql(table_id, context.SupportsV1_1Metadata(),
	                                                                      context.SupportsFileVisibilityEvents()));
	result->ThrowIfError("Failed to read per-file column stats for rewrite from DuckLake: ");
	bool has_exactness = DuckLakeMetadataManager::ResultHasColumn(*result, "min_is_exact");
	idx_t last_file_id = 0;
	idx_t file_count = 0;
	map<FieldIndex, idx_t> files_with_stats;
	for (auto &row : *result) {
		auto data_file_id = AsIdx(row, 0);
		if (removed_source_ids.find(DataFileIndex(data_file_id)) != removed_source_ids.end()) {
			continue; // this file is being rewritten away
		}
		if (file_count == 0 || data_file_id != last_file_id) {
			last_file_id = data_file_id;
			file_count++;
			new_stats.record_count += AsIdx(row, 1);
			new_stats.table_size_bytes += AsIdx(row, 2);
			parquet_gross_rows += AsIdx(row, 1);
		}
		if (row.IsNull(3)) {
			continue; // file without column stats
		}
		FieldIndex field_idx(AsIdx(row, 3));
		auto type_it = type_by_field.find(field_idx);
		if (type_it == type_by_field.end()) {
			continue; // column no longer exists or is nested
		}
		files_with_stats[field_idx]++;
		new_stats.MergeStats(field_idx, ReadFileColumnStats(row, type_it->second, has_exactness));
	}

	// add the new (rewritten, delete-free) files - their stats are available in memory
	for (auto &file : rewrite_changes.new_files) {
		if (file.table_id != table_id) {
			continue;
		}
		new_stats.record_count += file.row_count;
		new_stats.table_size_bytes += file.file_size_bytes;
		parquet_gross_rows += file.row_count;
		file_count++;
		for (auto &col_entry : file.column_stats) {
			files_with_stats[col_entry.first]++;
			new_stats.MergeStats(col_entry.first, col_entry.second);
		}
	}

	// 2. Delete-free gate: the merged parquet stats are exact only if no deletions remain on the table's data files.
	//    That holds iff the gross row count of the post-rewrite files equals the net (delete-adjusted) data-file count.
	//    (Covers partial rewrites with delete_threshold > 0, leftover delete files, and inlined file deletions.)
	//    The net count still includes the rows of the files dropped by this commit.
	if (parquet_gross_rows + dropped_row_count != context.get_net_data_file_row_count(table_id)) {
		deleted_rows_remain = true;
		return false;
	}
	// deleted inlined rows stay stored, and flushing them later does not count them again
	auto inlined_table_names = context.get_inlined_table_names(table_id);
	idx_t stored_inlined;
	idx_t net_inlined;
	CountInlinedRows(inlined_table_names, snapshot, context, stored_inlined, net_inlined);
	if (stored_inlined != net_inlined) {
		deleted_rows_remain = true;
		return false;
	}

	// 3. Fold in committed inlined data (REWRITE_DELETES does not rewrite inlined data). Pass only the top-level
	//    roots: TryMergeInlinedStats references each column by name against the inlined table and bails on any
	//    non-scalar root; feeding it nested leaves would emit MIN("<leaf>") against a column that does not exist.
	if (net_inlined > 0) {
		vector<DuckLakeColumnSchemaEntry> root_columns;
		for (auto &col : columns) {
			if (col.is_root) {
				root_columns.push_back(col);
			}
		}
		if (!TryMergeInlinedStats(table_id, root_columns, inlined_table_names, snapshot, new_stats, context)) {
			return false; // inlined data cannot be accounted for exactly, so the existing stats stay
		}
		new_stats.record_count += net_inlined;
	}
	for (auto &entry : new_stats.column_stats) {
		if (files_with_stats[entry.first] != file_count) {
			return false; // a file written before a column was added has no stats for it
		}
	}

	// 4. A column the table opted out of bounds for does not get them back here - no file records bounds for it,
	//    so step 3 would hand back bounds describing the inlined rows alone.
	for (auto &field_index : ReadSkippedStatsFields(table_id, context)) {
		auto entry = new_stats.column_stats.find(field_index);
		if (entry == new_stats.column_stats.end()) {
			continue;
		}
		entry->second.ClearBounds();
	}

	// 5. Make sure every committed column (root or nested leaf) appears so its global row is refreshed (a column with
	//    no live data becomes "unknown" -> it is scanned at query time, which is correct). UpdateGlobalTableStatsSql
	//    only UPDATEs existing rows, so entries with no committed stats row (e.g. struct containers) are harmless
	//    no-ops. Use the snapshot schema instead of current_stats->column_stats: the server-side stats cache is only
	//    populated for tables with staged inserts, so a pure-rewrite commit can see an empty
	//    current_stats.column_stats.
	for (auto &col : columns) {
		if (new_stats.column_stats.find(col.field_index) == new_stats.column_stats.end()) {
			new_stats.column_stats.insert(make_pair(col.field_index, DuckLakeColumnStats(col.column_type)));
		}
	}

	return true;
}

static string RecomputedGlobalStatsSql(TableIndex table_id, DuckLakeTableStats stats,
                                       const DuckLakeCommitContext &context) {
	DuckLakeNewGlobalStats new_globals;
	new_globals.initialized = true;
	new_globals.stats = std::move(stats);
	return DuckLakeMetadataManager::UpdateGlobalTableStatsSql(
	    DuckLakeTransaction::ConvertNewGlobalStats(table_id, new_globals), context.SupportsV1_1Metadata(),
	    context.SupportsBranching());
}

bool DuckLakeTransactionState::RecomputeGlobalStatsAfterRewrite(
    string &batch_query, TableIndex table_id, DuckLakeSnapshot snapshot, const CompactionInformation &rewrite_changes,
    const set<DataFileIndex> &removed_source_ids, const DuckLakeCommitContext &context, bool &deleted_rows_remain) {
	DuckLakeTableStats new_stats;
	if (!TryRecomputeGlobalStats(table_id, snapshot, rewrite_changes, removed_source_ids, context, deleted_rows_remain,
	                             0, new_stats)) {
		return false;
	}
	batch_query += RecomputedGlobalStatsSql(table_id, std::move(new_stats), context);
	return true;
}

static idx_t SubtractDroppedFileStat(idx_t value, idx_t decrement) {
	if (decrement > value) {
		throw InternalException("Dropped DuckLake file stats exceed current table stats");
	}
	return value - decrement;
}

//! Whether the deletes of the transaction leave deleted rows in data files that are not dropped
static bool DeletesRemainingFiles(const LocalTableDataChanges &table_changes,
                                  const map<DataFileIndex, string> &dropped_files) {
	for (auto &delete_entry : table_changes.new_delete_files) {
		for (auto &delete_file : delete_entry.second) {
			if (dropped_files.find(delete_file.data_file_id) == dropped_files.end()) {
				return true;
			}
		}
	}
	if (table_changes.new_inlined_file_deletes) {
		for (auto &file_entry : table_changes.new_inlined_file_deletes->file_deletes) {
			if (dropped_files.find(DataFileIndex(file_entry.first)) == dropped_files.end()) {
				return true;
			}
		}
	}
	return false;
}

static idx_t GetDroppedRowCount(TableIndex table_id, const map<TableIndex, DroppedDataFileStats> &dropped_file_stats) {
	auto entry = dropped_file_stats.find(table_id);
	return entry == dropped_file_stats.end() ? 0 : entry->second.row_count;
}

static string DeleteTableColumnStatsSql(TableIndex table_id) {
	return StringUtil::Format("DELETE FROM {METADATA_CATALOG}.ducklake_table_column_stats WHERE table_id=%d;",
	                          table_id.index);
}

static optional_ptr<DuckLakeTableStats> GetCurrentTableStats(TableIndex table_id, optional_ptr<DuckLakeStats> dl_stats,
                                                             const DuckLakeCommitContext &context,
                                                             shared_ptr<DuckLakeTableStats> &stats_pin) {
	if (!dl_stats) {
		stats_pin = context.get_table_stats(table_id);
		return stats_pin.get();
	}
	auto entry = dl_stats->table_stats.find(table_id);
	if (entry == dl_stats->table_stats.end()) {
		return nullptr;
	}
	return entry->second.get();
}

static string WriteGlobalTableStatsSql(TableIndex table_id, DuckLakeNewGlobalStats &new_globals,
                                       bool clear_column_stats, const DuckLakeCommitContext &context) {
	if (clear_column_stats) {
		new_globals.stats.column_stats.clear();
	}
	auto result = DuckLakeMetadataManager::UpdateGlobalTableStatsSql(
	    DuckLakeTransaction::ConvertNewGlobalStats(table_id, new_globals), context.SupportsV1_1Metadata(),
	    context.SupportsBranching());
	if (clear_column_stats) {
		result += DeleteTableColumnStatsSql(table_id);
	}
	return result;
}

bool DuckLakeTransactionState::ApplyDroppedFileStats(
    TableIndex table_id, DuckLakeNewGlobalStats &new_stats,
    map<TableIndex, DroppedDataFileStats> &attempt_dropped_file_stats) {
	auto entry = attempt_dropped_file_stats.find(table_id);
	if (entry == attempt_dropped_file_stats.end()) {
		return false;
	}
	auto &stats = new_stats.stats;
	auto dropped_stats = entry->second;
	if (!stats.record_count_unknown) {
		stats.record_count = SubtractDroppedFileStat(stats.record_count, dropped_stats.row_count);
	}
	bool live_rows_remain = stats.record_count_unknown || stats.record_count > 0;
	if (live_rows_remain) {
		if (dropped_stats.file_size_bytes > stats.table_size_bytes) {
			// a stale stored size is read back from the live data files
			refreshed_table_sizes.insert(table_id);
		} else {
			stats.table_size_bytes -= dropped_stats.file_size_bytes;
		}
	} else {
		stats.table_size_bytes = 0;
		for (auto &column_stats : stats.column_stats) {
			auto reset = DuckLakeColumnStats(column_stats.second.type);
			// Let same-commit inserts seed min/max after the table was emptied.
			reset.any_valid = false;
			column_stats.second = std::move(reset);
		}
	}
	attempt_dropped_file_stats.erase(entry);
	return live_rows_remain;
}

void DuckLakeTransactionState::InitializeGlobalStats(TableIndex table_id, const DuckLakeTableStats &current_stats,
                                                     DuckLakeNewGlobalStats &new_globals) const {
	new_globals.stats = current_stats;
	new_globals.initialized = true;
	auto added_stats = added_field_stats.find(table_id);
	if (added_stats != added_field_stats.end()) {
		// the rows written before a field was added count towards its statistics
		new_globals.stats.column_stats.insert(added_stats->second.begin(), added_stats->second.end());
	}
}

string DuckLakeTransactionState::UpdateStatsForDroppedFiles(
    const DuckLakeCommitState &commit_state, optional_ptr<DuckLakeStats> dl_stats, const DuckLakeCommitContext &context,
    map<TableIndex, DroppedDataFileStats> &attempt_dropped_file_stats, bool &recomputed_stats) {
	string result;
	vector<TableIndex> table_ids;
	for (auto &entry : attempt_dropped_file_stats) {
		table_ids.push_back(entry.first);
	}
	for (auto &table_id : table_ids) {
		if (attempt_dropped_file_stats.find(table_id) == attempt_dropped_file_stats.end()) {
			// LCOV_EXCL_START
			continue;
			// LCOV_EXCL_STOP
		}

		shared_ptr<DuckLakeTableStats> current_stats_pin;
		auto current_stats = GetCurrentTableStats(table_id, dl_stats, context, current_stats_pin);
		if (!current_stats) {
			throw InternalException("Missing DuckLake table stats for table with dropped data files");
		}

		DuckLakeNewGlobalStats new_globals;
		InitializeGlobalStats(table_id, *current_stats, new_globals);
		auto dropped_row_count = GetDroppedRowCount(table_id, attempt_dropped_file_stats);
		bool delete_column_stats = ApplyDroppedFileStats(table_id, new_globals, attempt_dropped_file_stats);
		bool deletes_remaining_files = false;
		for (auto &entry : local_changes.Changes()) {
			if (entry.first == table_id) {
				deletes_remaining_files = DeletesRemainingFiles(entry.second, dropped_files);
			}
		}
		DuckLakeTableStats recomputed;
		if (delete_column_stats && !current_stats->record_count_unknown && !deletes_remaining_files &&
		    TryRecomputeGlobalStatsAfterDrop(table_id, dropped_row_count, context, recomputed)) {
			// the remaining files are delete-free, so their stats describe the live rows exactly
			commit_state.PrepareFloatBounds(table_id, recomputed.column_stats);
			result += RecomputedGlobalStatsSql(table_id, std::move(recomputed), context);
			recomputed_stats = true;
			continue;
		}
		result += WriteGlobalTableStatsSql(table_id, new_globals, delete_column_stats, context);
	}
	return result;
}

bool DuckLakeTransactionState::TryRecomputeGlobalStatsAfterDrop(TableIndex table_id, idx_t dropped_row_count,
                                                                const DuckLakeCommitContext &context,
                                                                DuckLakeTableStats &result) {
	set<DataFileIndex> dropped_ids;
	for (auto &entry : dropped_files) {
		dropped_ids.insert(entry.first);
	}
	auto snapshot = context.get_snapshot();
	// the rows already deleted from the dropped files are not part of the net row count of the table
	// (dropped_ids spans every table of the transaction, the query only counts the files of this table)
	// exclude flushed inlined deletions from both row counts
	Identifier inlined_deletion_table;
	bool flushed_inlined_deletions =
	    flushed_inlined_file_deletions.find(table_id) != flushed_inlined_file_deletions.end();
	if (!flushed_inlined_deletions && context.inlined_file_deletion_table_exists(table_id)) {
		inlined_deletion_table = DuckLakeMetadataManager::InlinedFileDeletionTableName(table_id);
	}
	auto query_result = context.query_metadata_with_snapshot(
	    snapshot, DuckLakeMetadataManager::GetDeleteCountForDataFilesSql(table_id, dropped_ids, inlined_deletion_table,
	                                                                     context.SupportsFileVisibilityEvents(),
	                                                                     DuckLakeBranchChain::Main()));
	query_result->ThrowIfError("Failed to read the delete counts of dropped files from DuckLake: ");
	idx_t dropped_delete_count = 0;
	for (auto &row : *query_result) {
		dropped_delete_count = AsIdx(row, 0);
	}
	if (dropped_delete_count > dropped_row_count) {
		// LCOV_EXCL_START
		return false;
		// LCOV_EXCL_STOP
	}
	CompactionInformation no_rewrite;
	bool deleted_rows_remain;
	return TryRecomputeGlobalStats(table_id, snapshot, no_rewrite, dropped_ids, context, deleted_rows_remain,
	                               dropped_row_count - dropped_delete_count, result);
}

//! Whether main holds an inlined data table or a live data file of the table
static bool MainHoldsRows(TableIndex table_id, const set<TableIndex> &inlined_table_ids,
                          const DuckLakeCommitContext &context) {
	bool holds_rows = inlined_table_ids.find(table_id) != inlined_table_ids.end();
	auto live_files = context.conflict_query_executor(DuckLakeMetadataManager::LiveDataFileCountQuery(table_id));
	live_files->ThrowIfError("Failed to count the data files of a table from DuckLake: ");
	for (auto &row : *live_files) {
		holds_rows = holds_rows || row.GetValue<idx_t>(0) > 0;
	}
	return holds_rows;
}

string DuckLakeTransactionState::MergedStatsSql(const DuckLakeBranchMerge &merge,
                                                optional_ptr<vector<DuckLakeGlobalStatsInfo>> stats,
                                                const DuckLakeCommitContext &context,
                                                const DuckLakeInlinedTables &inlined_tables,
                                                DuckLakeCommitState &commit_state) {
	auto events = context.conflict_query_executor(DuckLakeMetadataManager::MergedDataFilesQuery(merge.source));
	events->ThrowIfError("Failed to read the data files of a merged branch from DuckLake: ");
	// a file the branch added and ended is no file of main
	map<TableIndex, set<DataFileIndex>> added_files;
	map<TableIndex, set<DataFileIndex>> ended_files;
	// the bounds of a table the branch altered may not hold for its columns any more
	set<TableIndex> altered_tables;
	for (auto &snapshot : merge.snapshots) {
		auto snapshot_changes = SnapshotChangeInformation::ParseChangesMade(snapshot.changes_made);
		altered_tables.insert(snapshot_changes.altered_tables.begin(), snapshot_changes.altered_tables.end());
	}
	auto table_ids = altered_tables;
	for (auto &inlined_table : merge.inlined_tables) {
		if (inlined_table.holds_rows) {
			table_ids.insert(inlined_table.table_id);
		}
	}
	auto left_out = merge.LeftOutTables();
	for (auto &row : *events) {
		TableIndex table_id(row.GetValue<idx_t>(0));
		if (left_out.find(table_id) != left_out.end()) {
			// main keeps the stats of a table whose changes of the branch the merge leaves out
			continue;
		}
		DataFileIndex file_id(row.GetValue<idx_t>(1));
		table_ids.insert(table_id);
		if (row.GetValue<bool>(2)) {
			if (added_files[table_id].erase(file_id) == 0) {
				ended_files[table_id].insert(file_id);
			}
			continue;
		}
		if (ended_files[table_id].erase(file_id) == 0) {
			added_files[table_id].insert(file_id);
		}
	}
	unique_ptr<DuckLakeStats> dl_stats;
	if (stats) {
		dl_stats = context.build_stats_map(*stats);
	}
	// every branch numbers the rows of a table from its stats row, which a table without data of any branch lacks
	map<TableIndex, idx_t> row_counters;
	if (!table_ids.empty()) {
		auto counters = context.query_metadata(
		    DuckLakeMetadataManager::ReadRowCountersSql(vector<TableIndex>(table_ids.begin(), table_ids.end())));
		counters->ThrowIfError("Failed to read the row id counters from DuckLake: ");
		for (auto &row : *counters) {
			if (!row.IsNull(1)) {
				row_counters.emplace(TableIndex(row.GetValue<idx_t>(0)), row.GetValue<idx_t>(1));
			}
		}
	}
	// the inlined data tables the attempt listed, the catalog of the transaction can lack one main registered since
	set<TableIndex> inlined_table_ids;
	for (auto &payload : inlined_tables.payloads) {
		idx_t schema_version;
		optional_idx branch_id;
		auto payload_table =
		    DuckLakeMetadataManager::ParseInlinedTableName(payload.GetIdentifierName(), schema_version, branch_id);
		if (payload_table.IsValid() && !branch_id.IsValid()) {
			inlined_table_ids.insert(TableIndex(payload_table.GetIndex()));
		}
	}
	// the columns main reads once the batch moved the rows of the branch are those of the branch at its head
	auto &branch_chain = merged_chains.at(merge.branch.branch_id);
	auto branch_head = commit_state.commit_snapshot;
	branch_head.snapshot_id = merge.head;
	string result;
	set<TableIndex> changed_tables;
	for (auto &table_id : table_ids) {
		map<FieldIndex, LogicalType> type_by_field;
		vector<DuckLakeColumnSchemaEntry> root_columns;
		// but for a table main altered beside the branch, which keeps the columns of main
		auto altered = merge.target_altered_tables.find(table_id);
		bool keeps_columns = altered != merge.target_altered_tables.end();
		auto columns = context.query_metadata_with_snapshot(
		    keeps_columns ? commit_state.commit_snapshot : branch_head,
		    DuckLakeMetadataManager::GetTableColumnSchemaSql(table_id, context.SupportsRowVisibility(),
		                                                     keeps_columns ? context.commit_chain : branch_chain));
		columns->ThrowIfError("Failed to read the columns of a table of a merged branch from DuckLake: ");
		for (auto &row : *columns) {
			FieldIndex field_index(row.GetValue<idx_t>(0));
			auto type = DuckLakeTypes::FromString(row.GetValue<string>(2));
			type_by_field.insert(make_pair(field_index, type));
			if (row.IsNull(3)) {
				root_columns.push_back({field_index, row.GetValue<Identifier>(1), type, true});
			}
		}
		if (type_by_field.empty()) {
			// the branch dropped the table, a commit that drops a table leaves its stats as they are
			continue;
		}
		DuckLakeNewGlobalStats new_globals;
		shared_ptr<DuckLakeTableStats> current_stats_pin;
		auto current_stats = GetCurrentTableStats(table_id, dl_stats.get(), context, current_stats_pin);
		// bounds that covered an ended file of main may describe no row any more, as after a drop of files
		bool clear_column_stats =
		    !ended_files[table_id].empty() || altered_tables.find(table_id) != altered_tables.end();
		// stats are updated where the table holds column stats rows or main holds rows of it, and written new else
		bool updates_stats = current_stats && !current_stats->column_stats.empty();
		updates_stats = updates_stats || MainHoldsRows(table_id, inlined_table_ids, context);
		if (updates_stats && !current_stats) {
			// the counts of a table with rows and without a stats row are not known here, it stays without stats
			continue;
		}
		auto row_counter = row_counters.find(table_id);
		auto &added = added_files[table_id];
		auto &ended = ended_files[table_id];
		if (!updates_stats && added.empty() && row_counter == row_counters.end()) {
			// a table without a row of either side gets no stats row
			continue;
		}
		if (updates_stats) {
			InitializeGlobalStats(table_id, *current_stats, new_globals);
		}
		changed_tables.insert(table_id);
		auto &new_stats = new_globals.stats;
		// the merge numbers no row, the counter of the stats row stays as every branch left it
		new_globals.stats_row_exists = row_counter != row_counters.end();
		new_stats.next_row_id = new_globals.stats_row_exists ? row_counter->second : 0;
		// the count follows a commit of main, the rows of a file main gains join it and those of a file it ends leave
		idx_t added_rows = 0;
		idx_t ended_rows = 0;
		auto counted_files = added;
		counted_files.insert(ended.begin(), ended.end());
		bool merges_bounds = !added.empty() && !clear_column_stats;
		if (!counted_files.empty()) {
			auto file_stats = context.conflict_query_executor(
			    DuckLakeMetadataManager::FileColumnStatsQuery(counted_files, context.SupportsV1_1Metadata()));
			file_stats->ThrowIfError("Failed to read the column stats of a merged branch from DuckLake: ");
			bool has_exactness = DuckLakeMetadataManager::ResultHasColumn(*file_stats, "min_is_exact");
			map<FieldIndex, idx_t> files_with_stats;
			optional_idx counted_file;
			for (auto &row : *file_stats) {
				auto file_id = AsIdx(row, 0);
				bool is_added = added.find(DataFileIndex(file_id)) != added.end();
				if (!counted_file.IsValid() || counted_file.GetIndex() != file_id) {
					counted_file = file_id;
					auto &counted_rows = is_added ? added_rows : ended_rows;
					counted_rows += AsIdx(row, 1);
				}
				if (!merges_bounds || !is_added || row.IsNull(3)) {
					continue;
				}
				FieldIndex field_idx(AsIdx(row, 3));
				auto type_it = type_by_field.find(field_idx);
				if (type_it == type_by_field.end()) {
					continue;
				}
				files_with_stats[field_idx]++;
				// a file without bounds for a column that may hold values leaves the bounds of the table unknown
				bool loses_bounds = keeps_columns && altered->second.find(field_idx) != altered->second.end();
				bool has_bounds = !row.IsNull(6) && !row.IsNull(7) && !loses_bounds;
				bool holds_no_value =
				    !row.IsNull(4) && !row.IsNull(5) && row.GetValue<idx_t>(4) == 0 && row.GetValue<idx_t>(5) > 0;
				clear_column_stats = clear_column_stats || (!has_bounds && !holds_no_value);
				new_stats.MergeStats(field_idx, ReadFileColumnStats(row, type_it->second, has_exactness));
			}
			for (auto &entry : new_stats.column_stats) {
				// bounds that miss the rows of a file without stats for the column are no bounds
				clear_column_stats =
				    clear_column_stats || (merges_bounds && files_with_stats[entry.first] != added.size());
			}
			if (keeps_columns && merges_bounds) {
				// the stats read for main can miss a column it added since the fork
				for (auto &column : type_by_field) {
					bool in_every_file = files_with_stats[column.first] == added.size();
					clear_column_stats =
					    clear_column_stats || (!in_every_file && !DuckLakeTypes::IsNested(column.second));
				}
			}
		}
		for (auto &inlined_table : merge.inlined_tables) {
			if (inlined_table.table_id != table_id || !inlined_table.holds_rows) {
				continue;
			}
			// every version of a moved row is a row main gains, bounds that miss one of them are no bounds
			bool folds_bounds = !clear_column_stats;
			for (const auto &column : root_columns) {
				folds_bounds = folds_bounds && IsFoldableScalarType(column.column_type);
			}
			vector<reference<const DuckLakeColumnSchemaEntry>> sources;
			if (folds_bounds) {
				sources.assign(root_columns.begin(), root_columns.end());
			}
			auto aggregates = context.conflict_query_executor(DuckLakeMetadataManager::MergedInlinedAggregatesQuery(
			    inlined_table.table_name, InlinedAggregatesSelectList(sources, context), merge.branch.branch_id));
			aggregates->ThrowIfError("Failed to read the inlined rows of a merged branch from DuckLake: ");
			for (const auto &row : *aggregates) {
				added_rows +=
				    folds_bounds ? MergeInlinedAggregates(row, root_columns, sources, new_stats) : AsIdx(row, 0);
			}
			clear_column_stats = clear_column_stats || !folds_bounds;
			// a column without bounds by its option keeps the counts of the moved rows and gets no bounds
			for (const auto &field_index : ReadSkippedStatsFields(table_id, context)) {
				auto entry = new_stats.column_stats.find(field_index);
				if (entry != new_stats.column_stats.end()) {
					entry->second.ClearBounds();
				}
			}
		}
		if (!new_stats.record_count_unknown && ended_rows > new_stats.record_count) {
			// a count of main below the rows of its ended files is read back from the rows stored behind the merge
			refreshed_record_counts.insert(table_id);
		} else if (!new_stats.record_count_unknown) {
			new_stats.record_count = SubtractDroppedFileStat(new_stats.record_count, ended_rows) + added_rows;
		}
		result += WriteGlobalTableStatsSql(table_id, new_globals, clear_column_stats, context);
		// the live files decide the size once the batch moved the events of the branch
		refreshed_table_sizes.insert(table_id);
	}
	for (auto &table_id : left_out) {
		if (merge.dropped_tables.find(table_id) != merge.dropped_tables.end()) {
			// a table main dropped since the fork takes no insert that would look for the rows
			continue;
		}
		result += LeftOutStatsSql(table_id, dl_stats.get(), inlined_table_ids, context);
	}
	merged_stats_tables = std::move(changed_tables);
	return result;
}

string DuckLakeTransactionState::MergedInlinedRowsSql(const DuckLakeBranchMerge &merge,
                                                      const DuckLakeCommitContext &context,
                                                      DuckLakeCommitState &commit_state) {
	auto source = merge.branch.branch_id;
	auto target = merge.branch.parent_id.GetIndex();
	auto col_names = context.InlinedColNames();
	string moved_snapshot;
	if (merge.snapshot_offset > 0) {
		moved_snapshot = StringUtil::Format(" + %llu", merge.snapshot_offset);
	}
	auto first_snapshot = merge.branch.parent_branch_snapshot.GetIndex() + merge.snapshot_offset + 1;
	string result;
	for (auto &table : merge.inlined_tables) {
		if (!table.holds_rows) {
			// a table without a row goes with the branch
			continue;
		}
		auto payload =
		    context.merged_inlined_target(commit_state.commit_snapshot, table.table_id, first_snapshot, result);
		merged_inlined_targets[table.table_id].push_back(payload);
		string column_list;
		for (auto &column : table.columns) {
			// an inlined data table holds a column for each top level column
			column_list += StringUtil::Format("%s, ", column);
		}
		// every version is a row, it lands as far above its snapshot as main has moved since the fork
		result += StringUtil::Format("INSERT INTO {METADATA_CATALOG}.%s (%s, %s, %s%s) SELECT %s, %s%s, %s%llu FROM "
		                             "{METADATA_CATALOG}.%s WHERE %s = %llu;\n",
		                             payload, col_names.row_id, col_names.begin_snapshot, column_list,
		                             col_names.branch_id, col_names.row_id, col_names.begin_snapshot, moved_snapshot,
		                             column_list, target, table.table_name, col_names.branch_id, source);
	}
	return result;
}

string DuckLakeTransactionState::LeftOutStatsSql(TableIndex table_id, optional_ptr<DuckLakeStats> dl_stats,
                                                 const set<TableIndex> &inlined_table_ids,
                                                 const DuckLakeCommitContext &context) {
	shared_ptr<DuckLakeTableStats> current_stats_pin;
	auto current_stats = GetCurrentTableStats(table_id, dl_stats, context, current_stats_pin);
	if (!current_stats || current_stats->record_count_unknown || current_stats->record_count > 0) {
		// the first insert writes the rows of a table without a stats row, a table with rows keeps what it has
		return string();
	}
	// an insert of main updates the column stats rows it finds, the stats row of the branch came without any
	DuckLakeNewGlobalStats new_globals;
	auto &column_stats = new_globals.stats.column_stats;
	for (auto &column : context.get_table_column_schema(table_id)) {
		auto &type = column.column_type;
		bool has_children = type.id() == LogicalTypeId::STRUCT || type.id() == LogicalTypeId::LIST ||
		                    type.id() == LogicalTypeId::MAP || type.id() == LogicalTypeId::ARRAY;
		if (has_children || current_stats->column_stats.find(column.field_index) != current_stats->column_stats.end()) {
			continue;
		}
		column_stats.emplace(column.field_index, DuckLakeColumnStats::FromConstant(type, Value(type), 0));
	}
	if (column_stats.empty() || MainHoldsRows(table_id, inlined_table_ids, context)) {
		// a count of zero beside rows of main is too low, the bounds of a later insert would leave those rows out
		return string();
	}
	left_out_stats_tables.insert(table_id);
	return DuckLakeMetadataManager::InsertTableColumnStatsSql(
	    DuckLakeTransaction::ConvertNewGlobalStats(table_id, new_globals), context.SupportsV1_1Metadata());
}

void DuckLakeTransactionState::PublishMergedTableOptions(const DuckLakeBranchMerge &merge,
                                                         const DuckLakeCommitContext &context) const {
	bool created_table = false;
	for (auto &snapshot : merge.snapshots) {
		auto changes = SnapshotChangeInformation::ParseChangesMade(snapshot.changes_made);
		for (auto &schema : changes.created_tables) {
			for (auto &entry : schema.second) {
				// the created views stand in the same list
				created_table = created_table || entry.second == "table";
			}
		}
	}
	if (!created_table) {
		return;
	}
	auto options = context.conflict_query_executor(
	    DuckLakeMetadataManager::MergedTableOptionsQuery(merge.source, merge.branch.parent_id.GetIndex()));
	options->ThrowIfError("Failed to read the table options of a merged branch from DuckLake: ");
	vector<DuckLakeConfigOption> table_options;
	for (auto &row : *options) {
		DuckLakeConfigOption option;
		option.option.key = row.GetValue<string>(0);
		option.option.value = row.GetValue<string>(1);
		option.table_id = TableIndex(row.GetValue<idx_t>(2));
		table_options.push_back(std::move(option));
	}
	context.set_table_options(table_options);
}

string DuckLakeTransactionState::WriteBranchMerge(const DuckLakeBranchMerge &merge,
                                                  optional_ptr<vector<DuckLakeGlobalStatsInfo>> stats,
                                                  const DuckLakeCommitContext &context,
                                                  const DuckLakeInlinedTables &inlined_tables,
                                                  DuckLakeCommitState &commit_state) {
	auto result = DuckLakeMetadataManager::FoldKeptInlinedDeletionsSql(merge, inlined_tables);
	// what the branch wrote for the tables that take main goes before anything of the branch moves
	result += LeftOutTablesSql(merge, context);
	result += MergedDataFilesSql(merge, context, commit_state);
	// the delete files and the stats name the branch, so they come before its other rows move
	result += MergedDeleteFilesSql(merge, context, commit_state);
	if (merge.rebase) {
		// the stats of main count no file and no inlined row of a rebased branch
		result += context.move_inlined_tables(merge);
	} else if (merge.LandsOnCommit()) {
		// a branch keeps no table stats, its merge into main counts the files it holds by then
		result += MergedStatsSql(merge, stats, context, inlined_tables, commit_state);
		result += MergedInlinedRowsSql(merge, context, commit_state);
	}
	result += DuckLakeMetadataManager::ClearMergedBoundsSql(merge);
	result += DuckLakeMetadataManager::MoveBranchRowsSql(merge, inlined_tables);
	return result;
}

string DuckLakeTransactionState::WriteAddedFieldStats(const vector<DuckLakeAddedFields> &added_fields,
                                                      optional_ptr<DuckLakeStats> dl_stats,
                                                      const DuckLakeCommitContext &context) {
	string result;
	for (auto &entry : added_fields) {
		shared_ptr<DuckLakeTableStats> current_stats_pin;
		auto current_stats = GetCurrentTableStats(entry.table_id, dl_stats, context, current_stats_pin);
		if (!current_stats) {
			// the first insert writes the statistics of every column
			continue;
		}
		if (current_stats->record_count_unknown) {
			// older rows of unknown count leave the fields without statistics
			continue;
		}
		DuckLakeNewGlobalStats new_globals;
		new_globals.stats.column_stats =
		    entry.table.get().GetAddedFieldStats(entry.fields, current_stats->record_count);
		result += DuckLakeMetadataManager::InsertTableColumnStatsSql(
		    DuckLakeTransaction::ConvertNewGlobalStats(entry.table_id, new_globals), context.SupportsV1_1Metadata());
		added_field_stats[entry.table_id] = std::move(new_globals.stats.column_stats);
	}
	return result;
}

//! Whether the new data has bounds of the column and statistics of all its rows at the type of the column
static bool NewDataSetsBounds(FieldIndex column_id, const LogicalType &type,
                              const LocalTableDataChanges &table_changes) {
	bool has_values = false;
	auto covers_column = [&](const map<FieldIndex, DuckLakeColumnStats> &column_stats) {
		auto entry = column_stats.find(column_id);
		if (entry == column_stats.end() || entry->second.type != type) {
			return false;
		}
		if (!entry->second.AnyValid()) {
			return true;
		}
		has_values = true;
		return entry->second.has_min && entry->second.has_max;
	};
	for (auto &file : table_changes.new_data_files) {
		if (!covers_column(file.column_stats)) {
			return false;
		}
	}
	if (table_changes.new_inlined_data && !covers_column(table_changes.new_inlined_data->column_stats)) {
		return false;
	}
	return has_values;
}

static void RemoveReturnedColumns(const string &sql, set<FieldIndex> &columns, const DuckLakeCommitContext &context) {
	auto result = context.conflict_query_executor(sql);
	result->ThrowIfError("Failed to commit DuckLake transaction - failed to get the file statistics of a table:");
	for (auto &row : *result) {
		columns.erase(FieldIndex(row.GetValue<idx_t>(0)));
	}
}

//! Removes the columns that a live inlined row may hold a value of
static void RemoveColumnsWithInlinedValues(TableIndex table_id, const vector<FlushedInlinedTableInfo> &flushed_tables,
                                           const map<FieldIndex, idx_t> &null_default_columns,
                                           const set<FieldIndex> &top_level_columns, set<FieldIndex> &columns,
                                           const DuckLakeCommitContext &context) {
	vector<vector<DuckLakeInlinedValueCheck>> table_checks;
	for (auto &table : ReadInlinedTableColumns(table_id, context)) {
		// this commit flushes the rows up to the flush snapshot into its new files
		idx_t flushed_up_to = 0;
		for (auto &flushed : flushed_tables) {
			if (flushed.inlined_table.table_name == table.first) {
				flushed_up_to = flushed.flush_snapshot_id;
			}
		}
		vector<DuckLakeInlinedValueCheck> checks;
		for (auto &column_id : columns) {
			// a nested field is checked as a whole row
			Identifier column_name;
			if (top_level_columns.count(column_id)) {
				auto held = table.second.find(column_id);
				if (held == table.second.end() && null_default_columns.count(column_id)) {
					// the rows were written before the column, they read its NULL default
					continue;
				}
				if (held != table.second.end()) {
					column_name = held->second.column_name;
				}
			}
			checks.push_back(DuckLakeInlinedValueCheck {table.first, flushed_up_to, column_id, column_name});
		}
		if (!checks.empty()) {
			table_checks.push_back(std::move(checks));
		}
	}
	// a query joins the counts of a bounded number of inlined data tables
	static constexpr idx_t TABLES_PER_QUERY = 16;
	for (idx_t batch_start = 0; batch_start < table_checks.size() && !columns.empty();
	     batch_start += TABLES_PER_QUERY) {
		vector<DuckLakeInlinedValueCheck> checks;
		auto batch_end = MinValue<idx_t>(batch_start + TABLES_PER_QUERY, table_checks.size());
		for (idx_t table_idx = batch_start; table_idx < batch_end; table_idx++) {
			for (auto &check : table_checks[table_idx]) {
				if (columns.count(check.column_id)) {
					checks.push_back(check);
				}
			}
		}
		if (checks.empty()) {
			continue;
		}
		auto values = context.conflict_query_executor(DuckLakeMetadataManager::GetInlinedValuesSql(
		    checks, context.InlinedColNames(), context.SupportsRowVisibility()));
		values->ThrowIfError("Failed to commit DuckLake transaction - failed to check the inlined data of a table:");
		for (auto &row : *values) {
			for (idx_t check_idx = 0; check_idx < checks.size(); check_idx++) {
				if (row.GetValue<int64_t>(check_idx) > 0) {
					columns.erase(checks[check_idx].column_id);
				}
			}
		}
	}
}

void DuckLakeTransactionState::RemoveColumnsWithValues(TableIndex table_id, set<FieldIndex> &columns,
                                                       const DuckLakeCommitContext &context) const {
	// most columns with values are found without reading the statistics of each live file
	RemoveReturnedColumns(DuckLakeMetadataManager::GetColumnsWithRecordedValuesSql(
	                          table_id, columns, context.SupportsFileVisibilityEvents()),
	                      columns, context);
	if (columns.empty()) {
		return;
	}
	auto defaults = context.conflict_query_executor(DuckLakeMetadataManager::GetColumnDefaultsSql(table_id, columns));
	defaults->ThrowIfError("Failed to commit DuckLake transaction - failed to get the defaults of a table:");
	// the snapshot each column with a NULL initial default was added in
	map<FieldIndex, idx_t> null_default_columns;
	set<FieldIndex> value_defaults;
	set<FieldIndex> top_level_columns;
	for (auto &row : *defaults) {
		FieldIndex column_id(row.GetValue<idx_t>(0));
		auto begin_snapshot = row.GetValue<idx_t>(1);
		auto entry = null_default_columns.emplace(column_id, begin_snapshot);
		entry.first->second = MinValue(entry.first->second, begin_snapshot);
		if (!row.GetValue<bool>(2)) {
			value_defaults.insert(column_id);
		}
		if (row.GetValue<bool>(3)) {
			top_level_columns.insert(column_id);
		}
	}
	for (auto &column_id : value_defaults) {
		null_default_columns.erase(column_id);
	}
	RemoveReturnedColumns(DuckLakeMetadataManager::GetColumnsWithFileValuesSql(table_id, columns, null_default_columns,
	                                                                           context.SupportsFileVisibilityEvents()),
	                      columns, context);
	if (!columns.empty()) {
		RemoveColumnsWithInlinedValues(table_id, flushed_inlined_tables, null_default_columns, top_level_columns,
		                               columns, context);
	}
}

void DuckLakeTransactionState::ResolveNullOnlyBounds(TableIndex table_id, const LocalTableDataChanges &table_changes,
                                                     DuckLakeTableStats &stats, idx_t snapshot_id,
                                                     const DuckLakeCommitContext &context) const {
	// committed stats do not tell all NULL values apart from invalidated bounds, the live data does
	set<FieldIndex> null_only_columns;
	for (auto &entry : stats.column_stats) {
		auto &column_stats = entry.second;
		bool without_nulls = column_stats.has_null_count && column_stats.null_count == 0;
		if (column_stats.bounds_unknown && !without_nulls &&
		    NewDataSetsBounds(entry.first, column_stats.type, table_changes) &&
		    !context.column_holds_values(table_id, entry.first, snapshot_id)) {
			null_only_columns.insert(entry.first);
		}
	}
	if (null_only_columns.empty()) {
		return;
	}
	auto columns_with_values = null_only_columns;
	RemoveColumnsWithValues(table_id, null_only_columns, context);
	for (auto &column_id : null_only_columns) {
		columns_with_values.erase(column_id);
		stats.column_stats.find(column_id)->second.bounds_unknown = false;
	}
	for (auto &column_id : columns_with_values) {
		context.set_column_holds_values(table_id, column_id, snapshot_id);
	}
}

//! The row counters of the stats rows of the tables the commit adds data to, read behind the id counter row
static map<TableIndex, idx_t> ReadRowCounters(const LocalTableChanges &local_changes, DuckLakeCommitState &commit_state,
                                              const DuckLakeCommitContext &context) {
	map<TableIndex, idx_t> row_counters;
	vector<TableIndex> table_ids;
	for (auto &entry : local_changes.Changes()) {
		if (entry.second.HasNewData()) {
			table_ids.push_back(commit_state.GetTableId(entry.first));
		}
	}
	if (table_ids.empty()) {
		return row_counters;
	}
	commit_state.EnsureIdCounter();
	auto result = context.query_metadata(DuckLakeMetadataManager::ReadRowCountersSql(table_ids));
	result->ThrowIfError("Failed to read the row id counters from DuckLake: ");
	for (auto &row : *result) {
		auto table_id = row.GetValue<idx_t>(0);
		if (row.IsNull(1)) {
			throw InvalidInputException("Corrupt DuckLake - the stats row of table %llu holds no row id counter",
			                            table_id);
		}
		row_counters.emplace(TableIndex(table_id), row.GetValue<idx_t>(1));
	}
	return row_counters;
}

NewDataInfo
DuckLakeTransactionState::GetNewDataFiles(string &batch_query, DuckLakeCommitState &commit_state,
                                          optional_ptr<DuckLakeStats> dl_stats, const DuckLakeCommitContext &context,
                                          map<TableIndex, DroppedDataFileStats> &attempt_dropped_file_stats) {
	NewDataInfo result;
	// every branch numbers the rows of a table from its stats row, so a 2.0 catalog reads the counter in each attempt
	map<TableIndex, idx_t> row_counters;
	if (context.SupportsBranching()) {
		row_counters = ReadRowCounters(local_changes, commit_state, context);
	}
	// the ends of a branch that is gone are not rehomed
	unique_ptr<set<idx_t>> live_branches;
	auto branch_is_live = [&](idx_t branch_id) {
		if (!live_branches) {
			// read by the first end of the attempt, a branch whose rows this commit deletes is gone too
			live_branches = make_uniq<set<idx_t>>();
			auto branches = context.conflict_query_executor(DuckLakeMetadataManager::BranchesQuery());
			for (auto &branch : DuckLakeMetadataManager::ReadBranches(*branches)) {
				if (deleted_branches.find(branch.branch_id) == deleted_branches.end()) {
					live_branches->insert(branch.branch_id);
				}
			}
		}
		return live_branches->count(branch_id) > 0;
	};
	for (auto &entry : local_changes.Changes()) {
		auto table_id = commit_state.GetTableId(entry.first);
		if (IsTransactionLocal(table_id)) {
			throw InternalException("Cannot commit transaction local files - these should have been cleaned up before");
		}
		auto &table_changes = entry.second;
		if (!table_changes.HasNewData()) {
			// no new data - skip this entry
			continue;
		}
		// get the global table stats
		DuckLakeNewGlobalStats new_globals;
		shared_ptr<DuckLakeTableStats> current_stats_pin;
		// a commit of a branch reads the row counter of the table and none of its statistics
		bool keeps_stats = context.KeepsTableStats();
		optional_ptr<DuckLakeTableStats> current_stats;
		if (keeps_stats) {
			current_stats = GetCurrentTableStats(table_id, dl_stats, context, current_stats_pin);
		}
		if (current_stats) {
			InitializeGlobalStats(table_id, *current_stats, new_globals);
		}
		auto dropped_row_count = GetDroppedRowCount(table_id, attempt_dropped_file_stats);
		bool clear_column_stats =
		    keeps_stats && ApplyDroppedFileStats(table_id, new_globals, attempt_dropped_file_stats);
		bool adds_fields = added_field_stats.find(table_id) != added_field_stats.end();
		if (clear_column_stats && current_stats && !current_stats->record_count_unknown && !adds_fields &&
		    !DeletesRemainingFiles(table_changes, dropped_files)) {
			// merge the new data on top of the recomputed stats of the remaining files
			DuckLakeTableStats recomputed;
			if (TryRecomputeGlobalStatsAfterDrop(table_id, dropped_row_count, context, recomputed)) {
				new_globals.stats = std::move(recomputed);
				clear_column_stats = false;
			}
		}
		auto &new_stats = new_globals.stats;
		if (context.SupportsBranching()) {
			// the stats entry of the attempt gives the counts, the stats row the counter
			auto row_counter = row_counters.find(table_id);
			new_globals.stats_row_exists = row_counter != row_counters.end();
			new_stats.next_row_id = new_globals.stats_row_exists ? row_counter->second : 0;
		}
		auto row_id_base = new_stats.next_row_id;
		ResolveNullOnlyBounds(table_id, table_changes, new_stats, commit_state.commit_snapshot.snapshot_id - 1,
		                      context);
		commit_state.PrepareFloatBounds(table_id, new_stats.column_stats);
		vector<DuckLakeDeleteFile> delete_files;
		vector<DuckLakeRehomedFileDeletion> rehomed_deletions;
		for (auto &file : table_changes.new_data_files) {
			// flushed files (with max_partial_file_snapshot) have embedded row_ids, we gotta use the original
			// row_id_start
			auto row_id_start =
			    file.flush_row_id_start.IsValid() ? file.flush_row_id_start.GetIndex() : new_stats.next_row_id;
			auto data_file = GetNewDataFile(file, commit_state, table_id, row_id_start);
			for (auto &del_file : file.delete_files) {
				// this transaction-local file already has deletes - write them out
				DuckLakeDeleteFile delete_file = del_file;
				delete_file.data_file_id = data_file.id;
				delete_files.push_back(std::move(delete_file));
			}
			for (auto &rehomed : data_file.rehomed_deletions) {
				if (!branch_is_live(rehomed.branch_id)) {
					continue;
				}
				// the end of another branch on a row of this flushed file, keyed by the file id of this commit
				rehomed_deletions.push_back({data_file.id, rehomed.position, rehomed.snapshot_id, rehomed.branch_id});
			}

			// merge the stats into the new global state
			new_stats.MergeFileStats(file, data_file.column_stats);
			result.new_files.push_back(std::move(data_file));
		}
		// add any delete files that were made on top of these transaction-local files
		commit_state.local_delete_files[table_id] = std::move(delete_files);
		if (!rehomed_deletions.empty()) {
			commit_state.rehomed_file_deletions[table_id] = std::move(rehomed_deletions);
		}

		if (table_changes.new_inlined_data) {
			auto &inlined_data = *table_changes.new_inlined_data;

			idx_t record_count = inlined_data.Count();

			DuckLakeInlinedDataInfo new_inlined_data;
			new_inlined_data.table_id = table_id;
			new_inlined_data.row_id_start = new_stats.next_row_id;

			// each writer decides how the buffered FLOAT values of a retyped column are stored as DOUBLE
			bool retyped = commit_state.WidensFloatColumns(table_id);
			map<FieldIndex, DuckLakeColumnStats> retyped_stats;
			if (retyped) {
				retyped_stats = inlined_data.column_stats;
				commit_state.PrepareFloatBounds(table_id, retyped_stats, false);
			}
			for (auto &entry : retyped ? retyped_stats : inlined_data.column_stats) {
				new_stats.MergeStats(entry.first, entry.second);
			}

			// update global stats
			new_stats.record_count += record_count;
			if (!inlined_data.HasPreservedRowIds()) {
				// regular insert, we advance next_row_id
				new_stats.next_row_id += record_count;
			} else {
				// mixed insert and updates, we only advance inserted row_ids
				for (auto &rid : inlined_data.row_ids) {
					if (DuckLakeConstants::IsTransactionLocalRowId(rid)) {
						new_stats.next_row_id++;
					}
				}
			}
			// add the file to the to-be-written inlined data list
			new_inlined_data.data = table_changes.new_inlined_data.get();
			result.new_inlined_data.push_back(new_inlined_data);

			if (table_changes.new_data_files.empty()) {
				// force an increment of file_id to signal a data change if we have only inlined data changes
				commit_state.TakeFileId();
			}
		}
		if (context.SupportsBranching()) {
			if (!commit_state.took_file_id) {
				// the id counter row orders the commits that number rows, so each of them has to move it
				// LCOV_EXCL_START
				throw InternalException("A commit that adds data to a table took no file id");
				// LCOV_EXCL_STOP
			}
			if (new_stats.next_row_id > row_id_base) {
				new_globals.row_id_base = row_id_base;
			}
		}
		if (!keeps_stats) {
			// outside its branch a commit of a branch writes the row counter of the table alone
			batch_query += DuckLakeMetadataManager::MoveRowCounterSql(
			    DuckLakeTransaction::ConvertNewGlobalStats(table_id, new_globals));
			continue;
		}
		// update the global stats for this table based on the newly written data
		batch_query += WriteGlobalTableStatsSql(table_id, new_globals, clear_column_stats, context);
	}
	return result;
}

NewMacroInfo DuckLakeTransactionState::GetNewMacros(DuckLakeCommitState &commit_state) {
	NewMacroInfo result;
	for (auto macro_map : {&new_scalar_macros, &new_table_macros}) {
		for (auto &schema_entry : *macro_map) {
			for (auto &entry : schema_entry.second->GetEntries()) {
				GetNewMacroInfo(commit_state, *entry.second, result);
			}
		}
	}
	return result;
}

static DuckLakeTagInfo CommentTag(idx_t id, const Value &comment) {
	DuckLakeTagInfo comment_info;
	comment_info.id = id;
	comment_info.key = "comment";
	comment_info.value = comment;
	return comment_info;
}

static DuckLakeColumnTagInfo ColumnCommentTag(TableIndex table_id, FieldIndex field_index, const Value &comment) {
	DuckLakeColumnTagInfo comment_info;
	comment_info.table_id = table_id;
	comment_info.field_index = field_index;
	comment_info.key = "comment";
	comment_info.value = comment;
	return comment_info;
}

static DuckLakeViewColumnTagInfo ViewColumnCommentTag(TableIndex view_id, const Identifier &column_name,
                                                      const Value &comment) {
	DuckLakeViewColumnTagInfo comment_info;
	comment_info.view_id = view_id;
	comment_info.column_name = column_name;
	comment_info.key = "comment";
	comment_info.value = comment;
	return comment_info;
}

void DuckLakeTransactionState::GetNewTableInfo(DuckLakeCommitState &commit_state, reference<CatalogEntry> table_entry,
                                               NewTableInfo &result,
                                               TransactionChangeInformation &transaction_changes) {
	// iterate over the table chain in reverse order when committing
	// the latest entry is the root entry - but we need to commit starting from the first entry written
	auto tables = DuckLakeCatalogSet::EntryChain<DuckLakeTableEntry>(table_entry);
	auto new_columns_start = result.new_columns.size();
	auto dropped_columns_start = result.dropped_columns.size();

	// Maps from field index to the number of alter operations remaining for that field.
	map<FieldIndex, idx_t> field_alter_remaining;
	// Number of table comment operations remaining.
	idx_t comment_remaining = 0;
	// Maps from field index to the number of column comment operations remaining for that field.
	map<FieldIndex, idx_t> column_comment_remaining;
	for (auto &table : tables) {
		auto local_change = table.get().GetLocalChange();
		switch (local_change.type) {
		case LocalChangeType::SET_NULL:
		case LocalChangeType::DROP_NULL:
		case LocalChangeType::RENAME_COLUMN:
		case LocalChangeType::SET_DEFAULT:
			field_alter_remaining[local_change.field_index]++;
			break;
		case LocalChangeType::SET_COMMENT:
			comment_remaining++;
			break;
		case LocalChangeType::SET_COLUMN_COMMENT:
			column_comment_remaining[local_change.field_index]++;
			break;
		default:
			break;
		}
	}

	// Used to decide whether a column is a newly added column in this transaction
	// Maps from field_index.index to the index of the column in result.new_columns.
	unordered_map<idx_t, idx_t> txn_added_fields;
	// the index in result.new_tables of a table created in this transaction, whose columns are written with it
	optional_idx created_table;

	// traverse in reverse order
	bool column_schema_change = false;
	for (idx_t table_idx = tables.size(); table_idx > 0; table_idx--) {
		auto &table = tables[table_idx - 1].get();
		auto local_change = table.GetLocalChange();
		auto table_id = table.GetTableId();
		switch (local_change.type) {
		case LocalChangeType::SET_PARTITION_KEY: {
			auto partition_key = DuckLakeTransaction::GetNewPartitionKey(commit_state, table);
			partition_key.replaces_equal_spec = table.StartsPartitionSpec();
			result.new_partition_keys.push_back(std::move(partition_key));

			transaction_changes.altered_tables.insert(table_id);
			transaction_changes.altered_tables_with_schema_version_changes.insert(table_id);
			column_schema_change = true;
			break;
		}
		case LocalChangeType::SET_SORT_KEY: {
			auto sort_key = DuckLakeTransaction::GetNewSortKey(commit_state, table);
			result.new_sort_keys.push_back(std::move(sort_key));
			transaction_changes.altered_tables.insert(table_id);
			break;
		}
		case LocalChangeType::SET_COMMENT: {
			comment_remaining--;
			if (comment_remaining > 0) {
				break;
			}
			result.new_tags.push_back(CommentTag(commit_state.GetTableId(table).index, table.comment));

			transaction_changes.altered_tables.insert(table_id);
			break;
		}
		case LocalChangeType::SET_COLUMN_COMMENT: {
			auto &col_comment_rem = column_comment_remaining[local_change.field_index];
			col_comment_rem--;
			if (col_comment_rem > 0) {
				break;
			}
			result.new_column_tags.push_back(
			    ColumnCommentTag(commit_state.GetTableId(table), local_change.field_index,
			                     table.GetColumnByFieldId(local_change.field_index).Comment()));

			transaction_changes.altered_tables.insert(table_id);
			break;
		}
		case LocalChangeType::SET_NULL:
		case LocalChangeType::DROP_NULL:
		case LocalChangeType::RENAME_COLUMN:
		case LocalChangeType::SET_DEFAULT: {
			if (local_change.type == LocalChangeType::DROP_NULL) {
				// rows that are NULL in this column may only be inlined under the new schema version
				column_schema_change = true;
			}
			if (local_change.type == LocalChangeType::RENAME_COLUMN) {
				column_schema_change = true;
				// persist updated sort expressions (column name was updated in the table entry)
				if (table.GetSortData()) {
					auto sort_key = DuckLakeTransaction::GetNewSortKey(commit_state, table);
					result.new_sort_keys.push_back(std::move(sort_key));
				}
			}
			auto &remaining = field_alter_remaining[local_change.field_index];
			remaining--;
			// This is an older thus superseded entry for a field that is altered for multiple times in this
			// transaction, so we skip it; the newest entry will emit the definitive value.
			if (remaining > 0) {
				break;
			}

			auto committed_table_id = commit_state.GetTableId(table);

			auto added_column = txn_added_fields.find(local_change.field_index.index);
			auto column_info = table.GetColumnInfo(local_change.field_index);
			if (added_column != txn_added_fields.end()) {
				// a column added in this transaction is written with its fields
				ReplaceQueuedField(result.new_columns[added_column->second].column_info, column_info);
			} else if (!UpdateCreatedTableField(result, created_table, local_change.field_index, column_info)) {
				// drop the committed column and insert it with the updated info
				CancelOrDropField(committed_table_id, local_change.field_index, true, result, txn_added_fields,
				                  created_table);
				DuckLakeNewColumn new_col;
				new_col.table_id = committed_table_id;
				new_col.column_info = std::move(column_info);
				txn_added_fields[local_change.field_index.index] = result.new_columns.size();
				result.new_columns.push_back(std::move(new_col));
			}

			transaction_changes.altered_tables.insert(table_id);
			transaction_changes.altered_tables_with_schema_version_changes.insert(table_id);
			break;
		}
		case LocalChangeType::REMOVE_COLUMN:
		case LocalChangeType::CHANGE_COLUMN_TYPE: {
			// drop the indicated column
			// note that in case of nested types we might be dropping multiple columns here
			auto &changed_fields = table.GetChangedFields();
			if (created_table.IsValid()) {
				RecordRetypedCreatedColumns(commit_state, result, created_table, commit_state.GetTableId(table),
				                            changed_fields);
			}
			HandleChangedFields(commit_state.GetTableId(table), changed_fields, result, txn_added_fields,
			                    created_table);
			for (auto &field_index : changed_fields.refined_timestamp_fields) {
				commit_state.refined_timestamp_columns[commit_state.GetTableId(table)].insert(field_index);
			}
			if (table.StartsPartitionSpec()) {
				auto partition_key = DuckLakeTransaction::GetNewPartitionKey(commit_state, table);
				partition_key.replaces_equal_spec = true;
				result.new_partition_keys.push_back(std::move(partition_key));
			}
			for (auto &new_field : changed_fields.new_fields) {
				auto field_index = new_field.column_info.id;
				bool retyped = std::find(changed_fields.dropped_fields.begin(), changed_fields.dropped_fields.end(),
				                         field_index) != changed_fields.dropped_fields.end();
				if (retyped && new_field.column_info.type == DuckLakeTypes::ToString(LogicalType::DOUBLE)) {
					auto widened_table_id = commit_state.GetTableId(table);
					commit_state.float_widened_columns[widened_table_id].insert(field_index);
					if (!DefaultSurvivesFloatWidening(new_field.column_info.initial_default)) {
						commit_state.float_bounds_to_clear[widened_table_id].insert(field_index);
					}
				}
			}
			transaction_changes.altered_tables_with_schema_version_changes.insert(table_id);
			column_schema_change = true;
			break;
		}
		case LocalChangeType::ADD_COLUMN: {
			// insert the new column
			DuckLakeNewColumn new_col;
			new_col.table_id = commit_state.GetTableId(table);
			new_col.column_info = table.GetAddColumnInfo();
			txn_added_fields[new_col.column_info.id.index] = result.new_columns.size();
			result.new_columns.push_back(std::move(new_col));

			transaction_changes.altered_tables.insert(table.GetTableId());
			transaction_changes.altered_tables_with_schema_version_changes.insert(table_id);
			column_schema_change = true;
			break;
		}
		// LCOV_EXCL_START
		case LocalChangeType::NONE:
		// LCOV_EXCL_STOP
		case LocalChangeType::CREATED:
		case LocalChangeType::RENAMED: {
			auto old_table_id = table.GetTableId();
			if (local_change.type == LocalChangeType::RENAMED) {
				auto existing = commit_state.committed_tables.find(old_table_id);
				if (existing != commit_state.committed_tables.end()) {
					// we already emitted a row for this table earlier in the chain (it was created or
					// renamed in this same transaction) - patch the name instead of emitting a second row
					RenameEmittedEntry(result.new_tables, existing->second, table.name);
					break;
				}
			}
			auto new_table = DuckLakeTransaction::GetNewTable(commit_state, table);
			auto new_table_id = new_table.id;
			if (local_change.type == LocalChangeType::CREATED) {
				// the column id counter of a created table starts behind the fields of its newest entry
				new_table.next_column_id = tables.front().get().LocalNextColumnId();
			}
			result.new_tables.push_back(std::move(new_table));
			// a 2.0 row has one version per birth, so later changes of this transaction rewrite the created table's
			// fields, while a 1.x catalog keeps a version row per change
			if (local_change.type == LocalChangeType::CREATED && commit_state.supports_row_visibility) {
				created_table = result.new_tables.size() - 1;
			}

			// remap the table in the commit state
			commit_state.committed_tables.emplace(old_table_id, new_table_id);
			if (local_change.type == LocalChangeType::RENAMED) {
				commit_state.replaced_inlined_tables.insert(new_table_id);
			}

			// create an inlined data table entry with the latest columns
			// (uses tables.front() to get the most up-to-date schema including any ALTER TABLE changes)
			auto &latest_table = tables.front().get();
			DuckLakeTableInfo inlined_entry;
			inlined_entry.id = new_table_id;
			inlined_entry.schema_id = latest_table.GetSchemaId();
			inlined_entry.uuid = latest_table.GetTableUUID();
			inlined_entry.columns = latest_table.GetTableColumns();
			result.new_inlined_data_tables.push_back(std::move(inlined_entry));

			// CREATE TABLE ... PARTITIONED BY / SORTED BY
			if (local_change.type == LocalChangeType::CREATED) {
				if (table.GetPartitionData()) {
					auto partition_key = DuckLakeTransaction::GetNewPartitionKey(commit_state, table);
					result.new_partition_keys.push_back(std::move(partition_key));
				}
				if (table.GetSortData()) {
					auto sort_key = DuckLakeTransaction::GetNewSortKey(commit_state, table);
					result.new_sort_keys.push_back(std::move(sort_key));
				}
				for (auto &option : latest_table.GetTableOptions()) {
					DuckLakeConfigOption config_option;
					config_option.option.key = option.first;
					config_option.option.value = option.second;
					config_option.table_id = new_table_id;
					result.new_table_options.push_back(std::move(config_option));
				}
				// the comments the table was created with, unless a later COMMENT ON replaces them
				if (comment_remaining == 0 && !table.comment.IsNull()) {
					result.new_tags.push_back(CommentTag(new_table_id.index, table.comment));
				}
				for (auto &col : table.GetColumns().Logical()) {
					auto field_index = table.GetFieldId(col.Physical()).GetFieldIndex();
					if (col.Comment().IsNull() || column_comment_remaining.count(field_index)) {
						continue;
					}
					result.new_column_tags.push_back(ColumnCommentTag(new_table_id, field_index, col.Comment()));
				}
			}
			break;
		}
		default:
			throw NotImplementedException("Unsupported transaction local change");
		}
	}
	if (column_schema_change) {
		// we changed the column definitions of an existing table - we need to create a new inlined data table
		// (if data inlining is enabled)
		// for newly created tables this is already handled in the CREATED case above
		auto &table = tables.front().get();
		auto committed_id = commit_state.GetTableId(table);
		bool already_added = false;
		for (auto &entry : result.new_inlined_data_tables) {
			if (entry.id == committed_id) {
				already_added = true;
				break;
			}
		}
		if (!already_added) {
			commit_state.replaced_inlined_tables.insert(committed_id);
			DuckLakeTableInfo table_entry;
			table_entry.id = committed_id;
			table_entry.schema_id = table.GetSchemaId();
			table_entry.uuid = table.GetTableUUID();
			table_entry.columns = table.GetTableColumns();
			result.new_inlined_data_tables.push_back(std::move(table_entry));
		}
	}
	// a column that is dropped and written again keeps its statistics
	set<FieldIndex> added_fields;
	for (idx_t col_idx = new_columns_start; col_idx < result.new_columns.size(); col_idx++) {
		added_fields.insert(result.new_columns[col_idx].column_info.id);
	}
	for (idx_t col_idx = dropped_columns_start; col_idx < result.dropped_columns.size(); col_idx++) {
		added_fields.erase(result.dropped_columns[col_idx].field_id);
	}
	if (!added_fields.empty()) {
		auto &table = tables.front().get();
		result.added_fields.push_back(DuckLakeAddedFields {commit_state.GetTableId(table), table, added_fields});
	}
}

void DuckLakeTransactionState::GetNewViewInfo(DuckLakeCommitState &commit_state, reference<CatalogEntry> view_entry,
                                              NewTableInfo &result, TransactionChangeInformation &transaction_changes) {
	// iterate over the view chain in reverse order when committing
	// the latest entry is the root entry - but we need to commit starting from the first entry written
	auto views = DuckLakeCatalogSet::EntryChain<DuckLakeViewEntry>(view_entry);
	// count comment operations for deduplication
	idx_t view_comment_remaining = 0;
	map<Identifier, idx_t> view_column_comment_remaining;
	for (auto &view : views) {
		auto lc = view.get().GetLocalChange();
		if (lc.type == LocalChangeType::SET_COMMENT) {
			view_comment_remaining++;
		} else if (lc.type == LocalChangeType::SET_COLUMN_COMMENT && lc.view_column_comment_name.IsSet()) {
			view_column_comment_remaining[lc.view_column_comment_name]++;
		}
	}
	// traverse in reverse order
	for (idx_t view_idx = views.size(); view_idx > 0; view_idx--) {
		auto &view = views[view_idx - 1].get();
		switch (view.GetLocalChange().type) {
		case LocalChangeType::SET_COMMENT: {
			view_comment_remaining--;
			if (view_comment_remaining > 0) {
				break;
			}
			result.new_tags.push_back(CommentTag(commit_state.GetViewId(view).index, view.comment));

			transaction_changes.altered_views.insert(view.GetViewId());
			break;
		}
		case LocalChangeType::SET_COLUMN_COMMENT: {
			auto local_change = view.GetLocalChange();
			if (!local_change.view_column_comment_name.IsSet()) {
				throw InternalException("SET_COLUMN_COMMENT on view without view_column_comment_name");
			}
			auto &rem = view_column_comment_remaining[local_change.view_column_comment_name];
			rem--;
			if (rem > 0) {
				break;
			}
			auto create_info_ptr = view.GetInfo();
			auto &view_info = create_info_ptr->Cast<CreateViewInfo>();
			auto cit = view_info.column_comments_map.find(local_change.view_column_comment_name);
			auto comment = cit != view_info.column_comments_map.end() ? cit->second : Value();
			result.new_view_column_tags.push_back(
			    ViewColumnCommentTag(commit_state.GetViewId(view), local_change.view_column_comment_name, comment));

			transaction_changes.altered_views.insert(view.GetViewId());
			break;
		}
		// LCOV_EXCL_START
		case LocalChangeType::NONE:
		// LCOV_EXCL_STOP
		case LocalChangeType::CREATED:
		case LocalChangeType::RENAMED: {
			auto old_view_id = view.GetViewId();
			if (view.GetLocalChange().type == LocalChangeType::RENAMED) {
				auto existing = commit_state.committed_tables.find(old_view_id);
				if (existing != commit_state.committed_tables.end()) {
					// we already emitted a row for this view earlier in the chain (it was created or
					// renamed in this same transaction) - patch the name instead of emitting a second row
					RenameEmittedEntry(result.new_views, existing->second, view.name);
					break;
				}
			}
			auto new_view = DuckLakeTransaction::GetNewView(commit_state, view);
			auto new_view_id = new_view.id;
			result.new_views.push_back(std::move(new_view));

			// remap the view in the commit state
			commit_state.committed_tables.emplace(old_view_id, new_view_id);
			auto view_change = view.GetLocalChange().type;
			if (view_change == LocalChangeType::CREATED || view_change == LocalChangeType::RENAMED) {
				auto create_info_ptr = view.GetInfo();
				auto &view_info = create_info_ptr->Cast<CreateViewInfo>();
				for (auto &entry : view_info.column_comments_map) {
					auto &column_name = entry.first;
					if (entry.second.IsNull() ||
					    view_column_comment_remaining.find(column_name) != view_column_comment_remaining.end()) {
						continue;
					}
					result.new_view_column_tags.push_back(ViewColumnCommentTag(new_view_id, column_name, entry.second));
				}
			}
			// the comment the view was created with, unless a later COMMENT ON replaces it
			if (view_change == LocalChangeType::CREATED && view_comment_remaining == 0 && !view.comment.IsNull()) {
				result.new_tags.push_back(CommentTag(new_view_id.index, view.comment));
			}
			break;
		}
		default:
			throw NotImplementedException("Unsupported transaction local change");
		}
	}
}

NewTableInfo DuckLakeTransactionState::GetNewTables(DuckLakeCommitState &commit_state,
                                                    TransactionChangeInformation &transaction_changes) {
	NewTableInfo result;
	for (auto &schema_entry : new_tables) {
		for (auto &entry : schema_entry.second->GetEntries()) {
			switch (entry.second->type) {
			case CatalogType::TABLE_ENTRY:
				GetNewTableInfo(commit_state, *entry.second, result, transaction_changes);
				break;
			case CatalogType::VIEW_ENTRY:
				GetNewViewInfo(commit_state, *entry.second, result, transaction_changes);
				break;
			default:
				throw InternalException("Unknown type in new_tables");
			}
		}
	}
	return result;
}

vector<DuckLakeSchemaInfo> DuckLakeTransactionState::GetNewSchemas(DuckLakeCommitState &commit_state) {
	vector<DuckLakeSchemaInfo> schemas;
	vector<reference<DuckLakeSchemaEntry>> ordered_schemas;
	for (auto &entry : new_schemas->GetEntries()) {
		ordered_schemas.push_back(entry.second->Cast<DuckLakeSchemaEntry>());
	}
	// a child's path key extends its parent's, so shorter keys sort parents first
	std::stable_sort(ordered_schemas.begin(), ordered_schemas.end(),
	                 [](const reference<DuckLakeSchemaEntry> &a, const reference<DuckLakeSchemaEntry> &b) {
		                 return a.get().PathKey().size() < b.get().PathKey().size();
	                 });
	for (auto &schema_ref : ordered_schemas) {
		auto &schema_entry = schema_ref.get();
		auto old_id = schema_entry.GetSchemaId();
		DuckLakeSchemaInfo schema_info;
		schema_info.id = SchemaIndex(commit_state.TakeCatalogId());
		commit_state.AddNewEntry(schema_entry, schema_info.id.index);
		auto parent = schema_entry.ParentDuckLakeSchema();
		if (parent) {
			schema_info.parent_id = commit_state.GetSchemaId(*parent);
		}
		schema_info.uuid = schema_entry.GetSchemaUUID();
		schema_info.name = schema_entry.name;
		schema_info.path = schema_entry.DataPath();

		// add this schema id to the schema id map
		commit_state.committed_schemas.emplace(old_id, schema_info.id);

		// add the schema to the list
		schemas.push_back(std::move(schema_info));
	}
	return schemas;
}

//! The widened columns whose bounds this commit rewrites, split by whether they can be widened
struct FloatWidenedBounds {
	map<TableIndex, set<FieldIndex>> widened;
	map<TableIndex, set<FieldIndex>> cleared;
};

static FloatWidenedBounds GetFloatBoundsToRewrite(DuckLakeCommitState &commit_state,
                                                  const DuckLakeCommitContext &context) {
	FloatWidenedBounds result;
	auto column_pairs = DuckLakeMetadataManager::WriteColumnIdPairs(commit_state.float_widened_columns);
	if (column_pairs.empty()) {
		return result;
	}
	unique_ptr<QueryResult> query_result;
	if (context.SupportsRowVisibility()) {
		// the live version rows are those no end of the commit chain closes at the commit snapshot
		auto live = DuckLakeMetadataManager::RowVisibility(context.commit_chain, "c",
		                                                   DuckLakeMetadataManager::RowKind("column"), "{SNAPSHOT_ID}");
		auto query = StringUtil::Format(R"(
SELECT c.table_id, c.column_id, c.column_type, %s
FROM {METADATA_CATALOG}.ducklake_column c WHERE (c.table_id, c.column_id) IN (%s))",
		                                live, column_pairs);
		query_result = context.query_metadata_with_snapshot(commit_state.commit_snapshot, query);
	} else {
		auto query = StringUtil::Format(R"(
SELECT table_id, column_id, column_type, end_snapshot
FROM {METADATA_CATALOG}.ducklake_column WHERE (table_id, column_id) IN (%s))",
		                                column_pairs);
		query_result = context.query_metadata(query);
	}
	query_result->ThrowIfError("Failed to read column types before widening FLOAT bounds: ");
	auto float_type = DuckLakeTypes::ToString(LogicalType::FLOAT);
	map<TableIndex, set<FieldIndex>> live_float;
	map<TableIndex, set<FieldIndex>> older_type;
	for (auto &row : *query_result) {
		auto table_id = TableIndex(row.GetValue<idx_t>(0));
		auto field_index = FieldIndex(row.GetValue<idx_t>(1));
		if (row.GetValue<string>(2) != float_type) {
			older_type[table_id].insert(field_index);
		} else if (context.SupportsRowVisibility() ? row.GetValue<bool>(3) : row.IsNull(3)) {
			live_float[table_id].insert(field_index);
		}
	}
	// files written before FLOAT read their original type as DOUBLE without FLOAT rounding
	for (auto &table_entry : live_float) {
		auto older_entry = older_type.find(table_entry.first);
		auto &clear_fields = commit_state.float_bounds_to_clear[table_entry.first];
		for (auto &field_index : table_entry.second) {
			if (older_entry != older_type.end() && older_entry->second.count(field_index)) {
				clear_fields.insert(field_index);
			}
			auto &target = clear_fields.count(field_index) ? result.cleared : result.widened;
			target[table_entry.first].insert(field_index);
		}
	}
	return result;
}

string DuckLakeTransactionState::CommitChanges(DuckLakeCommitState &commit_state,
                                               TransactionChangeInformation &transaction_changes,
                                               optional_ptr<vector<DuckLakeGlobalStatsInfo>> stats,
                                               const DuckLakeCommitContext &context,
                                               map<TableIndex, DroppedDataFileStats> &attempt_dropped_file_stats) {
	committed_table_options.clear();
	added_field_stats.clear();
	refreshed_table_sizes.clear();
	merged_stats_tables.clear();
	merged_inlined_targets.clear();
	left_out_stats_tables.clear();
	refreshed_record_counts.clear();
	auto &commit_snapshot = commit_state.commit_snapshot;

	EnsureCommitInfoProvided(require_commit_message, commit_info);
	// the stats the conflict check read, as a map that is built when first asked for
	unique_ptr<DuckLakeStats> stats_map;
	auto get_stats_map = [&]() -> optional_ptr<DuckLakeStats> {
		if (stats && !stats_map) {
			stats_map = context.build_stats_map(*stats);
		}
		return stats_map.get();
	};

	string batch_queries;
	// drop entries
	// the ends come first, the version rows this commit adds are born at its snapshot and must not be ended by it
	if (!dropped_tables.empty()) {
		batch_queries +=
		    DuckLakeMetadataManager::DropTables(dropped_tables, false, context.SupportsFileVisibilityEvents(),
		                                        context.SupportsRowVisibility(), context.commit_chain);
	}

	if (!renamed_tables.empty()) {
		batch_queries +=
		    DuckLakeMetadataManager::DropTables(renamed_tables, true, context.SupportsFileVisibilityEvents(),
		                                        context.SupportsRowVisibility(), context.commit_chain);
	}

	if (!dropped_views.empty()) {
		batch_queries += DuckLakeMetadataManager::DropViews(dropped_views, false, context.SupportsV1_1Metadata(),
		                                                    context.SupportsRowVisibility(), context.commit_chain);
	}

	if (!renamed_views.empty()) {
		batch_queries += DuckLakeMetadataManager::DropViews(renamed_views, true, context.SupportsV1_1Metadata(),
		                                                    context.SupportsRowVisibility(), context.commit_chain);
	}

	if (!dropped_scalar_macros.empty()) {
		batch_queries += DuckLakeMetadataManager::DropMacros(dropped_scalar_macros, context.SupportsRowVisibility(),
		                                                     context.commit_chain);
	}

	if (!dropped_table_macros.empty()) {
		batch_queries += DuckLakeMetadataManager::DropMacros(dropped_table_macros, context.SupportsRowVisibility(),
		                                                     context.commit_chain);
	}
	if (!dropped_schemas.empty()) {
		set<SchemaIndex> dropped_schema_ids;
		for (auto &entry : dropped_schemas) {
			dropped_schema_ids.insert(entry.first);
		}
		batch_queries += DuckLakeMetadataManager::DropSchemas(dropped_schema_ids, context.SupportsRowVisibility(),
		                                                      context.commit_chain);
	}
	batch_queries += DuckLakeMetadataManager::WriteSnapshotTagChanges(new_snapshot_tags, dropped_snapshot_tags,
	                                                                  context.commit_chain);
	DuckLakeInlinedTables inlined_tables;
	if (!deleted_branches.empty() || !branch_merges.empty()) {
		vector<idx_t> branch_ids(deleted_branches.begin(), deleted_branches.end());
		for (auto &merge : branch_merges) {
			// the refusal of a merge probes the tables its branch registered
			branch_ids.push_back(merge.branch.branch_id);
		}
		// every attempt lists again, a commit since the last listing can have created an inlined table
		inlined_tables = context.list_inlined_tables(branch_ids);
	}
	// a merged or rebased branch gives its rows away and ends as a dropped branch does, its files stay with the rows
	auto ended_branches = deleted_branches;
	auto ended_branch_keys = dropped_branch_keys;
	created_branches = new_branches;
	for (auto &merge : branch_merges) {
		try {
			ReadMergedInlinedTables(merge, inlined_tables, context.registered_inlined_table_exists,
			                        context.conflict_query_executor);
			if (!merge.rebase) {
				CheckMergedInlinedColumns(merge, merged_chains.at(merge.branch.branch_id), commit_state.commit_snapshot,
				                          context.SupportsRowVisibility(), context.query_metadata_with_snapshot);
			}
		} catch (const std::exception &ex) {
			ErrorData error(ex);
			// a refusal of the tables and a severe error are final, another error keeps the retry rules of a commit
			merge_refused = IsMergeRefusal(error) || IsSevereError(error);
			if (IsMergeRefusal(error)) {
				// a drop or a reset of the branch since the listing is told in the place of the refusal
				RecheckBranchConflicts(context);
			}
			throw;
		}
		batch_queries += WriteBranchMerge(merge, stats, context, inlined_tables, commit_state);
		ended_branches.insert(merge.branch.branch_id);
		ended_branch_keys[merge.branch.branch_id] = merge.head + 1;
		if (merge.rebase) {
			// a rebased branch gives its rows and its name to a new branch at the head of main the attempt read
			auto rebased = merge.branch;
			rebased.parent_branch_snapshot = merge.branch.parent_branch_snapshot.GetIndex() + merge.snapshot_offset;
			created_branches.push_back(std::move(rebased));
			// its inlined data tables move with it, the end of the old branch drops none of them
			inlined_tables.branch_payloads.erase(merge.branch.branch_id);
		} else if (keeps_merged_branch) {
			// the snapshots of a merge into a branch land on it, that of the commit stays on main
			auto kept = merge.branch;
			kept.parent_branch_snapshot =
			    merge.LandsOnCommit() ? commit_snapshot.snapshot_id : merge.head + merge.snapshot_offset;
			created_branches.push_back(std::move(kept));
		}
	}
	if (!branch_merges.empty() && !commit_state.took_file_id) {
		// a merge takes the id to move the key of cached stats, every move to read the id counter its snapshots record
		commit_state.TakeFileId();
	}
	batch_queries +=
	    DuckLakeMetadataManager::WriteBranchChanges(created_branches, next_branch_id, ended_branches, retired_branches,
	                                                inlined_tables, context.bounded_lock_wait_sql);
	batch_queries += WriteDroppedBranchContents(context);
	auto relative_paths = [&](const auto &entries) {
		vector<DuckLakePath> result;
		result.reserve(entries.size());
		for (auto &entry : entries) {
			result.push_back(DuckLakeMetadataManager::GetRelativePath(entry.path, data_path, separator));
		}
		return result;
	};
	// write new schemas
	vector<DuckLakeSchemaInfo> new_schemas_result;
	if (new_schemas) {
		new_schemas_result = GetNewSchemas(commit_state);
		batch_queries += DuckLakeMetadataManager::WriteNewSchemas(
		    new_schemas_result, relative_paths(new_schemas_result), context.SupportsV1_1Metadata(),
		    context.SupportsRowVisibility(), context.commit_chain);
	}

	// write new tables
	vector<DuckLakeTableInfo> new_tables_result;
	vector<DuckLakeTableInfo> new_inlined_data_tables_result;
	// the paths of the schemas and tables of the commit, resolved once each
	unordered_map<idx_t, string> schema_paths;
	auto get_schema_path = [&](SchemaIndex schema_id) -> const string & {
		auto entry = schema_paths.find(schema_id.index);
		if (entry == schema_paths.end()) {
			auto path = DuckLakeMetadataManager::GetPathForSchema(schema_id, new_schemas_result, context.query_metadata,
			                                                      data_path, separator);
			entry = schema_paths.emplace(schema_id.index, std::move(path)).first;
		}
		return entry->second;
	};
	unordered_map<idx_t, string> table_paths;
	auto table_relative_paths = [&](const auto &files, auto path_member) {
		set<TableIndex> unresolved;
		for (auto &file : files) {
			if (table_paths.find(file.table_id.index) == table_paths.end()) {
				unresolved.insert(file.table_id);
			}
		}
		DuckLakeMetadataManager::GetPathsForTables(unresolved, new_tables_result, context.get_table_path,
		                                           context.query_metadata, data_path, separator, table_paths);
		vector<DuckLakePath> result;
		result.reserve(files.size());
		for (auto &file : files) {
			result.push_back(DuckLakeMetadataManager::GetRelativePath(file.*path_member,
			                                                          table_paths[file.table_id.index], separator));
		}
		return result;
	};
	if (!new_tables.empty()) {
		auto result = GetNewTables(commit_state, transaction_changes);
		auto float_bounds = GetFloatBoundsToRewrite(commit_state, context);
		vector<DuckLakePath> resolved_table_paths;
		resolved_table_paths.reserve(result.new_tables.size());
		for (auto &table : result.new_tables) {
			resolved_table_paths.push_back(
			    DuckLakeMetadataManager::GetRelativePath(table.path, get_schema_path(table.schema_id), separator));
		}
		batch_queries += DuckLakeMetadataManager::WriteNewTables(result.new_tables, resolved_table_paths,
		                                                         context.SupportsRowVisibility(), context.commit_chain);
		batch_queries += DuckLakeMetadataManager::WriteNewTableOptions(result.new_table_options);
		committed_table_options = result.new_table_options;
		DuckLakeCatalogInfo existing_catalog;
		if (!result.new_partition_keys.empty() || !result.new_sort_keys.empty()) {
			// only a commit that changes a partition or sort spec compares it with the committed ones
			existing_catalog = DuckLakeMetadataManager::BuildCatalogForSnapshot(
			    commit_snapshot, context.query_metadata_with_snapshot, data_path, separator,
			    context.SupportsV1_1Metadata(), context.SupportsRowVisibility(), context.commit_chain);
		}
		batch_queries +=
		    DuckLakeMetadataManager::WriteNewPartitionKeys(existing_catalog.partitions, result.new_partition_keys,
		                                                   context.SupportsRowVisibility(), context.commit_chain);
		auto unchanged_partition_ids =
		    DuckLakeMetadataManager::GetUnchangedPartitionIds(existing_catalog.partitions, result.new_partition_keys);
		for (auto &partition_id : commit_state.committed_partition_ids) {
			// files of a spec that equals the committed one keep the committed spec
			auto unchanged = unchanged_partition_ids.find(partition_id.second);
			if (unchanged != unchanged_partition_ids.end()) {
				partition_id.second = unchanged->second;
			}
		}
		batch_queries += DuckLakeMetadataManager::WriteNewViews(result.new_views, context.SupportsRowVisibility(),
		                                                        context.commit_chain);
		batch_queries += DuckLakeMetadataManager::WriteNewTags(result.new_tags, context.SupportsRowVisibility(),
		                                                       context.commit_chain);
		batch_queries += DuckLakeMetadataManager::WriteNewColumnTags(
		    result.new_column_tags, context.SupportsRowVisibility(), context.commit_chain);
		if (context.SupportsV1_1Metadata()) {
			batch_queries += DuckLakeMetadataManager::WriteNewViewColumnTags(
			    result.new_view_column_tags, context.SupportsRowVisibility(), context.commit_chain);
		}
		batch_queries += DuckLakeMetadataManager::WriteFloatWidenedStats(
		    float_bounds.widened, float_bounds.cleared, commit_snapshot.next_file_id, context.commit_chain);
		batch_queries += DuckLakeMetadataManager::WriteDroppedColumns(
		    result.dropped_columns, context.SupportsRowVisibility(), context.commit_chain);
		// Truly dropped columns - i.e. not re-added under the same field id in this commit, as
		// happens for RENAME/ALTER - also expire their committed column tags (GH #1310).
		vector<DuckLakeDroppedColumn> expired_column_tags;
		for (auto &dropped_col : result.dropped_columns) {
			bool readded = std::any_of(result.new_columns.begin(), result.new_columns.end(),
			                           [&](const DuckLakeNewColumn &new_col) {
				                           return new_col.table_id.index == dropped_col.table_id.index &&
				                                  new_col.column_info.id.index == dropped_col.field_id.index;
			                           });
			if (!readded) {
				expired_column_tags.push_back(dropped_col);
			}
		}
		batch_queries += DuckLakeMetadataManager::WriteExpiredColumnTags(
		    expired_column_tags, context.SupportsRowVisibility(), context.commit_chain);
		batch_queries += DuckLakeMetadataManager::WriteNewColumns(result.new_columns, context.SupportsRowVisibility(),
		                                                          context.commit_chain);
		batch_queries += DuckLakeMetadataManager::WriteDroppedNewColumns(
		    result.dropped_new_columns, context.SupportsRowVisibility(), context.commit_chain);
		if (context.KeepsTableStats()) {
			batch_queries += WriteAddedFieldStats(result.added_fields, get_stats_map(), context);
		}
		batch_queries += context.write_inlined_tables(commit_snapshot, result.new_inlined_data_tables,
		                                              commit_state.replaced_inlined_tables);
		batch_queries += DuckLakeMetadataManager::WriteNewSortKeys(
		    existing_catalog.sorts, result.new_sort_keys, context.SupportsRowVisibility(), context.commit_chain);
		new_tables_result = result.new_tables;
		new_inlined_data_tables_result = result.new_inlined_data_tables;
	}

	if (!new_scalar_macros.empty() || !new_table_macros.empty()) {
		auto result = GetNewMacros(commit_state);
		batch_queries += DuckLakeMetadataManager::WriteNewMacros(result.new_macros, context.SupportsRowVisibility());
	}

	// write new name maps
	if (!new_name_maps.name_maps.empty()) {
		auto result = GetNewNameMaps(commit_state);
		batch_queries += DuckLakeMetadataManager::WriteNewColumnMappings(result.new_column_mappings);
	}

	auto write_data_files_sql = [&](const vector<DuckLakeFileInfo> &files) {
		if (files.empty()) {
			return string();
		}
		if (context.try_append_data_files && context.try_append_data_files(commit_snapshot, files, new_tables_result)) {
			// fast-path: files were written directly via Appender, skip SQL emission
			return string();
		}
		auto files_sql = DuckLakeMetadataManager::WriteNewDataFilesSqlBatch(
		    files, table_relative_paths(files, &DuckLakeFileInfo::file_name), context.SupportsV1_1Metadata(),
		    context.SupportsFileVisibilityEvents(), context.commit_chain);
		if (!context.commit_chain.OnBranch()) {
			return files_sql;
		}
		// the ends of the dropped tables stand ahead of these files, which end here with their table
		set<DataFileIndex> ended_files;
		for (auto &file : files) {
			if (dropped_tables.find(file.table_id) != dropped_tables.end()) {
				ended_files.insert(file.id);
			}
		}
		if (!ended_files.empty()) {
			files_sql += DuckLakeMetadataManager::DropDataFiles(ended_files, context.SupportsFileVisibilityEvents(),
			                                                    context.commit_chain);
		}
		return files_sql;
	};

	// write new data / data files
	bool has_table_data_changes = local_changes.HasChanges();
	if (has_table_data_changes) {
		auto result =
		    GetNewDataFiles(batch_queries, commit_state, get_stats_map(), context, attempt_dropped_file_stats);
		batch_queries += write_data_files_sql(result.new_files);
		batch_queries += context.write_inlined_data(commit_snapshot, result.new_inlined_data, new_tables_result,
		                                            new_inlined_data_tables_result);
	}

	// drop data files
	if (!dropped_files.empty()) {
		set<DataFileIndex> dropped_indexes;
		for (auto &entry : dropped_files) {
			dropped_indexes.insert(entry.first);
		}
		batch_queries += DuckLakeMetadataManager::DropDataFiles(dropped_indexes, context.SupportsFileVisibilityEvents(),
		                                                        context.commit_chain);
		bool recomputed_stats = false;
		if (context.KeepsTableStats() && !attempt_dropped_file_stats.empty()) {
			batch_queries += UpdateStatsForDroppedFiles(commit_state, get_stats_map(), context,
			                                            attempt_dropped_file_stats, recomputed_stats);
		}
		if (recomputed_stats && !commit_state.took_file_id) {
			// cached stats are keyed by the next file id, which a commit without new files keeps
			commit_state.TakeFileId();
		}
	}

	// the payloads this commit deletes from keep the versions it ends when it flushes them
	identifier_set_t deleted_payloads;
	if (has_table_data_changes) {
		// write new delete files
		vector<DuckLakeOverwrittenDeleteFile> overwritten_delete_files;
		auto file_list = GetNewDeleteFiles(commit_state, overwritten_delete_files);
		batch_queries += DuckLakeMetadataManager::DeleteOverwrittenDeleteFiles(
		    overwritten_delete_files, relative_paths(overwritten_delete_files), context.SupportsFileVisibilityEvents());
		batch_queries += DuckLakeMetadataManager::WriteNewDeleteFiles(
		    file_list, table_relative_paths(file_list, &DuckLakeDeleteFileInfo::path), context.SupportsV1_1Metadata(),
		    context.SupportsFileVisibilityEvents(), context.commit_chain);

		// write new inlined deletes (for inlined data tables)
		auto inlined_deletes = GetNewInlinedDeletes(commit_state);
		for (auto &entry : inlined_deletes) {
			context.verify_inlined_table_name(entry.table_name);
			deleted_payloads.insert(entry.table_name);
		}
		batch_queries += DuckLakeMetadataManager::WriteNewInlinedDeletes(inlined_deletes, context.InlinedColNames(),
		                                                                 context.SupportsRowVisibility());

		// write new inlined file deletes (for parquet files)
		auto inlined_file_deletes = GetNewInlinedFileDeletes(commit_state);
		batch_queries += context.write_inlined_file_deletes(inlined_file_deletes);

		// write compactions
		auto compaction_merge_adjacent_changes =
		    GetCompactionChanges(commit_state, CompactionType::MERGE_ADJACENT_TABLES);
		auto &merge_compacted_files = compaction_merge_adjacent_changes.compacted_files;
		batch_queries += DuckLakeMetadataManager::WriteCompactions(
		    merge_compacted_files, CompactionType::MERGE_ADJACENT_TABLES, relative_paths(merge_compacted_files),
		    context.SupportsFileVisibilityEvents(), context.commit_chain);
		batch_queries += write_data_files_sql(compaction_merge_adjacent_changes.new_files);

		auto compaction_rewrite_delete_changes = GetCompactionChanges(commit_state, CompactionType::REWRITE_DELETES);
		batch_queries += write_data_files_sql(compaction_rewrite_delete_changes.new_files);
		// REWRITE_DELETES ignores resolved_paths; pass empty.
		batch_queries += DuckLakeMetadataManager::WriteCompactions(
		    compaction_rewrite_delete_changes.compacted_files, CompactionType::REWRITE_DELETES, vector<DuckLakePath>(),
		    context.SupportsFileVisibilityEvents(), context.commit_chain);

		// Rewriting deletes physically removes deleted rows, so the affected tables can become delete-free
		// again. Recompute their EXACT global stats from the post-rewrite file set so MIN/MAX can once more be
		// answered from metadata (see DuckLakeGetPartitionStats). Safe no-op when a table is not fully delete-free.
		if (!compaction_rewrite_delete_changes.compacted_files.empty()) {
			map<TableIndex, set<DataFileIndex>> removed_source_ids_by_table;
			for (auto &compacted : compaction_rewrite_delete_changes.compacted_files) {
				removed_source_ids_by_table[compacted.table_index].insert(compacted.source_id);
			}
			auto recompute_snapshot = context.get_snapshot();
			for (auto &table_entry : removed_source_ids_by_table) {
				bool deleted_rows_remain;
				if (RecomputeGlobalStatsAfterRewrite(batch_queries, table_entry.first, recompute_snapshot,
				                                     compaction_rewrite_delete_changes, table_entry.second, context,
				                                     deleted_rows_remain)) {
					continue;
				}
				// keep the overcount while deleted rows remain, so the bounds stay inexact
				if (deleted_rows_remain) {
					refreshed_record_counts.insert(table_entry.first);
				}
			}
			if (compaction_rewrite_delete_changes.new_files.empty()) {
				// cached stats are keyed by the next file id, which a rewrite without new files keeps
				commit_state.TakeFileId();
			}
		}

		if (context.KeepsTableStats()) {
			// compacted files differ in size from their sources
			auto compacted_tables = local_changes.GetCompactedTables();
			refreshed_table_sizes.insert(compacted_tables.begin(), compacted_tables.end());
		}
	}
	// runs after this commit writes its files and table stats, so it clears those too
	batch_queries += DuckLakeMetadataManager::WriteRefinedTimestampStats(
	    commit_state.refined_timestamp_columns, commit_snapshot.next_file_id, context.commit_chain);

	for (auto &flushed : flushed_inlined_tables) {
		context.verify_inlined_table_name(flushed.inlined_table.table_name);
	}
	// delete the flushed inlined rows and inlined file deletions after the deletes of the transaction
	batch_queries += DuckLakeMetadataManager::GenerateDeleteFlushedInlinedData(
	    flushed_inlined_tables, flushed_inlined_file_deletions, deleted_payloads, context.InlinedColNames(),
	    context.SupportsRowVisibility(), context.commit_chain.OnBranch());
	// the live files and inlined rows decide the stats that this commit cannot update from memory
	batch_queries += DuckLakeMetadataManager::RefreshTableSizesSql(refreshed_table_sizes, refreshed_record_counts,
	                                                               context.SupportsFileVisibilityEvents());
	for (auto &table_id : refreshed_record_counts) {
		// no other transaction changed the table, so the inlined tables of the snapshot are the registered ones
		auto inlined_table_names = context.get_inlined_table_names(table_id);
		for (const auto &payload : merged_inlined_targets[table_id]) {
			// a table the merge created in this batch is none of them
			if (std::find(inlined_table_names.begin(), inlined_table_names.end(), payload) ==
			    inlined_table_names.end()) {
				inlined_table_names.push_back(payload);
			}
		}
		batch_queries += DuckLakeMetadataManager::AddInlinedRowCountsSql(table_id, inlined_table_names);
	}

	// Tracking for tables that had schema changes
	set<TableIndex> tables_with_schema_changes;
	for (auto &table_id : transaction_changes.altered_tables) {
		if (!IsTransactionLocal(table_id) &&
		    transaction_changes.altered_tables_with_schema_version_changes.find(table_id) !=
		        transaction_changes.altered_tables_with_schema_version_changes.end()) {
			tables_with_schema_changes.insert(table_id);
		}
	}
	for (auto &new_table : new_tables_result) {
		if (!IsTransactionLocal(new_table.id)) {
			tables_with_schema_changes.insert(new_table.id);
		}
	}
	batch_queries += DuckLakeMetadataManager::InsertNewSchema(commit_snapshot, tables_with_schema_changes,
	                                                          context.SupportsBranching());
	// the key of an ended branch follows the stats rows, a commit of that branch takes them in the same order
	batch_queries += DuckLakeMetadataManager::WriteDroppedBranchKeys(ended_branch_keys);

	return batch_queries;
}

SnapshotDeletedFromFiles
DuckLakeTransactionState::GetFilesDeletedOrDroppedAfterSnapshot(const DuckLakeCommitContext &context) {
	// replacement delete files keep an older begin_snapshot, so also match on new file ids
	// each filter gets its own scan, so it is pushed into the metadata database
	string sql = R"(
	SELECT data_file_id
	FROM {METADATA_CATALOG}.ducklake_delete_file
	WHERE begin_snapshot > {SNAPSHOT_ID}
	UNION ALL
	SELECT data_file_id
	FROM {METADATA_CATALOG}.ducklake_delete_file
	WHERE delete_file_id >= {NEXT_FILE_ID}
	UNION ALL
	SELECT data_file_id
	FROM {METADATA_CATALOG}.ducklake_data_file
	WHERE end_snapshot IS NOT NULL AND end_snapshot > {SNAPSHOT_ID}
	)";
	if (context.SupportsFileVisibilityEvents()) {
		// only events of the committing branch conflict
		auto branch_id = context.commit_chain.BranchId();
		sql = StringUtil::Format(R"(
	SELECT data_file_id
	FROM {METADATA_CATALOG}.ducklake_delete_file
	WHERE delete_file_id IN (
		SELECT delete_file_id
		FROM {METADATA_CATALOG}.ducklake_delete_file_visibility
		WHERE NOT is_delete AND (snapshot_id > {SNAPSHOT_ID} OR delete_file_id >= {NEXT_FILE_ID}) AND branch_id = %llu
	)
	UNION ALL
	SELECT data_file_id
	FROM {METADATA_CATALOG}.ducklake_file_visibility
	WHERE is_delete AND snapshot_id > {SNAPSHOT_ID} AND branch_id = %llu
	)",
		                         branch_id, branch_id);
	}
	auto result = context.conflict_query_executor(sql);
	result->ThrowIfError(
	    "Failed to commit DuckLake transaction - failed to get files with deletions for conflict resolution:");
	// parse changes made by other transactions
	SnapshotDeletedFromFiles change_info;
	for (auto &row : *result) {
		change_info.deleted_from_files.insert(DataFileIndex(row.GetValue<idx_t>(0)));
	}
	return change_info;
}

static set<DataFileIndex> GetFilesWithInlinedDeletesAfterSnapshot(TableIndex table_id,
                                                                  const DuckLakeCommitContext &context) {
	set<DataFileIndex> result;
	if (!context.inlined_file_deletion_table_exists(table_id)) {
		return result;
	}
	// only later deletions on the committing branch conflict
	auto query = StringUtil::Format("SELECT DISTINCT file_id FROM {METADATA_CATALOG}.%s WHERE %sbegin_snapshot > "
	                                "{SNAPSHOT_ID};",
	                                DuckLakeMetadataManager::InlinedFileDeletionTableName(table_id),
	                                context.SupportsRowVisibility()
	                                    ? StringUtil::Format("branch_id = %llu AND ", context.commit_chain.BranchId())
	                                    : "");
	auto query_result = context.conflict_query_executor(query);
	query_result->ThrowIfError("Failed to commit DuckLake transaction - failed to get files with "
	                           "inlined deletions for conflict resolution:");
	for (auto &row : *query_result) {
		result.insert(DataFileIndex(row.GetValue<idx_t>(0)));
	}
	return result;
}

//! The given data files that are no longer in the metadata
static set<DataFileIndex> GetRemovedDataFiles(const set<DataFileIndex> &files, const DuckLakeCommitContext &context) {
	set<DataFileIndex> result = files;
	if (files.empty()) {
		// LCOV_EXCL_START
		return result;
		// LCOV_EXCL_STOP
	}
	auto query_result = context.conflict_query_executor(DuckLakeMetadataManager::GetExistingDataFilesSql(files));
	query_result->ThrowIfError("Failed to commit DuckLake transaction - failed to get removed files for conflict "
	                           "resolution:");
	for (auto &row : *query_result) {
		result.erase(DataFileIndex(row.GetValue<idx_t>(0)));
	}
	return result;
}

void DuckLakeTransactionState::CheckFileConflicts(const TransactionChangeInformation &changes,
                                                  const SnapshotChangeInformation &other_changes,
                                                  const DuckLakeCommitContext &context) const {
	// deletes of the same data file conflict, whether they are written to a delete file or inlined
	set<DataFileIndex> deleted_from_files;
	// a flush only moves inlined deletes committed before it, so its delete files allow later inlined deletes
	set<DataFileIndex> files_against_inlined_deletes;
	// a compaction only conflicts with changes to the files it rewrites
	set<DataFileIndex> compacted_files;
	for (auto &entry : local_changes.Changes()) {
		auto &table_changes = entry.second;
		for (auto &file_entry : table_changes.new_delete_files) {
			for (auto &file : file_entry.second) {
				deleted_from_files.insert(file.data_file_id);
				if (file.source != DeleteFileSource::FLUSH) {
					files_against_inlined_deletes.insert(file.data_file_id);
				}
			}
		}
		if (table_changes.new_inlined_file_deletes) {
			for (auto &file_entry : table_changes.new_inlined_file_deletes->file_deletes) {
				deleted_from_files.insert(DataFileIndex(file_entry.first));
				files_against_inlined_deletes.insert(DataFileIndex(file_entry.first));
			}
		}
		compacted_files.insert(table_changes.compacted_files.begin(), table_changes.compacted_files.end());
	}
	for (auto &file : dropped_files) {
		deleted_from_files.insert(file.first);
		files_against_inlined_deletes.insert(file.first);
	}
	if (deleted_from_files.empty() && compacted_files.empty()) {
		return;
	}
	set<TableIndex> deleted_tables;
	if (!deleted_from_files.empty()) {
		deleted_tables.insert(changes.tables_deleted_from.begin(), changes.tables_deleted_from.end());
		deleted_tables.insert(changes.tables_deleted_inlined.begin(), changes.tables_deleted_inlined.end());
	}
	set<TableIndex> compacted_tables;
	if (!compacted_files.empty()) {
		compacted_tables.insert(changes.tables_merge_adjacent.begin(), changes.tables_merge_adjacent.end());
		compacted_tables.insert(changes.tables_rewrite_delete.begin(), changes.tables_rewrite_delete.end());
	}
	bool deleted_by_other = false;
	bool compacted_by_other = false;
	GetOtherFileChanges(deleted_tables, other_changes, deleted_by_other, compacted_by_other);
	bool compaction_deleted_by_other = false;
	bool compaction_compacted_by_other = false;
	GetOtherFileChanges(compacted_tables, other_changes, compaction_deleted_by_other, compaction_compacted_by_other);
	if (deleted_by_other || compacted_by_other || compaction_deleted_by_other || compaction_compacted_by_other) {
		auto other_files = GetFilesDeletedOrDroppedAfterSnapshot(context);
		ConflictCheck(deleted_from_files, "delete from file",
		              {{other_files.deleted_from_files, deleted_by_other ? "deleted from it" : "compacted it"}});
		ConflictCheck(
		    compacted_files, "compact file",
		    {{other_files.deleted_from_files, compaction_deleted_by_other ? "deleted from it" : "compacted it"}});
		// a merge removes its source files from the metadata, and so does the expiry of a dropped file
		set<DataFileIndex> own_files = deleted_from_files;
		own_files.insert(compacted_files.begin(), compacted_files.end());
		auto removed_files = GetRemovedDataFiles(own_files, context);
		ConflictCheck(deleted_from_files, "delete from file",
		              {{removed_files, compacted_by_other ? "compacted it" : "deleted from it"}});
		ConflictCheck(compacted_files, "compact file",
		              {{removed_files, compaction_compacted_by_other ? "compacted it" : "deleted from it"}});
	}
	if (files_against_inlined_deletes.empty() && compacted_files.empty()) {
		return;
	}
	set<TableIndex> tables = deleted_tables;
	tables.insert(compacted_tables.begin(), compacted_tables.end());
	for (auto &table_id : tables) {
		if (other_changes.tables_deleted_inlined.find(table_id) == other_changes.tables_deleted_inlined.end()) {
			continue;
		}
		auto other_files = GetFilesWithInlinedDeletesAfterSnapshot(table_id, context);
		ConflictCheck(files_against_inlined_deletes, "delete from file", {{other_files, "deleted from it"}});
		ConflictCheck(compacted_files, "compact file", {{other_files, "deleted from it"}});
	}
}

void DuckLakeTransactionState::DropEmptySupersededInlinedTables(const DuckLakeCommitContext &context) {
	// Superseded inlined tables of main.
	bool row_visibility = context.SupportsRowVisibility();
	auto find_targets_sql = StringUtil::Format(R"(
SELECT idt.table_id, idt.schema_version, idt.table_name
FROM {METADATA_CATALOG}.ducklake_inlined_data_tables idt
WHERE idt.schema_version < (
    SELECT MAX(idt2.schema_version)
    FROM {METADATA_CATALOG}.ducklake_inlined_data_tables idt2
    WHERE idt2.table_id = idt.table_id%s
)%s;)",
	                                           row_visibility ? " AND idt2.branch_id = 0" : "",
	                                           row_visibility ? " AND idt.branch_id = 0" : "");
	auto targets = context.query_metadata(find_targets_sql);
	targets->ThrowIfError("Failed to identify superseded inlined-data tables in DuckLake: ");
	// Collect candidates before issuing the per-table emptiness queries on the same connection.
	struct SupersededInlinedTable {
		idx_t table_id;
		idx_t schema_version;
		Identifier table_name;
	};
	vector<SupersededInlinedTable> candidates;
	for (auto &row : *targets) {
		candidates.push_back({row.GetValue<idx_t>(0), row.GetValue<idx_t>(1), row.GetValue<Identifier>(2)});
	}
	bool dropped = false;
	unique_ptr<QueryResult> failed_drop;
	for (auto &candidate : candidates) {
		auto rows_result =
		    context.query_metadata(DuckLakeMetadataManager::InlinedTableHasRowsQuery(candidate.table_name));
		rows_result->ThrowIfError("Failed to check emptiness of superseded inlined-data table in DuckLake: ");
		if (rows_result->begin() != rows_result->end()) {
			continue;
		}
		// keep the registration if the drop fails
		auto res = context.execute_in_transaction(DuckLakeMetadataManager::DropInlinedTableSql(
		    candidate.table_id, candidate.schema_version, candidate.table_name, row_visibility));
		if (res->HasError()) {
			if (!failed_drop) {
				failed_drop = std::move(res);
			}
			continue;
		}
		dropped = true;
	}
	if (dropped) {
		// We also need to invalidate the existing schema versions in our catalog
		auto snapshot_versions =
		    context.query_metadata("SELECT DISTINCT schema_version FROM {METADATA_CATALOG}.ducklake_snapshot;");
		snapshot_versions->ThrowIfError("Failed to list schema versions for cache invalidation: ");
		for (auto &row : *snapshot_versions) {
			context.invalidate_schema_cache(row.GetValue<idx_t>(0));
		}
	}
	if (failed_drop) {
		failed_drop->ThrowIfError("Failed to drop superseded inlined-data tables in DuckLake: ");
	}
}

SnapshotAndStats DuckLakeTransactionState::CheckForConflicts(const TransactionChangeInformation &changes,
                                                             const DuckLakeCommitContext &context) {
	SnapshotAndStats snapshot_and_stats;
	// get all changes made to the system after the current snapshot was started
	auto changes_made = DuckLakeMetadataManager::GetSnapshotAndStatsAndChanges(
	    snapshot_and_stats, context.conflict_query_executor, context.snapshot_and_stats_query,
	    context.SupportsFileVisibilityEvents(), context.commit_chain);
	// parse changes made by other transactions
	auto other_changes = SnapshotChangeInformation::ParseChangesMade(changes_made.changes_made);

	// now check for conflicts
	CheckForConflicts(changes, other_changes, context);
	CheckTaggedSnapshotsExist(context);
	CheckPickedSnapshotsExist(context);
	PrepareBranchChanges(context, snapshot_and_stats.snapshot);

	tables_changed_by_others.clear();
	for (auto tables : {&other_changes.altered_tables, &other_changes.inserted_tables,
	                    &other_changes.tables_deleted_from, &other_changes.tables_inserted_inlined,
	                    &other_changes.tables_deleted_inlined, &other_changes.tables_flushed_inlined,
	                    &other_changes.tables_merge_adjacent, &other_changes.tables_rewrite_delete}) {
		tables_changed_by_others.insert(tables->begin(), tables->end());
	}

	return snapshot_and_stats;
}

optional_idx DuckLakeTransactionState::NumberedFrom(const DuckLakeTableEntry &table) const {
	// the newest entry of a table holds the number its alters ended at, a created table read none
	auto read = next_column_ids.find(table.GetTableId());
	auto ended = table.LocalNextColumnId();
	if (read == next_column_ids.end() || !ended.IsValid() || ended.GetIndex() <= read->second) {
		return optional_idx();
	}
	return read->second;
}

map<TableIndex, DuckLakeColumnCounterMove> DuckLakeTransactionState::GetNumberedTables() const {
	map<TableIndex, DuckLakeColumnCounterMove> result;
	for (auto &schema_entry : new_tables) {
		for (auto &entry : schema_entry.second->GetEntries()) {
			if (entry.second->type != CatalogType::TABLE_ENTRY) {
				continue;
			}
			auto &table = entry.second->Cast<DuckLakeTableEntry>();
			auto read = NumberedFrom(table);
			if (!read.IsValid()) {
				continue;
			}
			DuckLakeColumnCounterMove move;
			move.read = read.GetIndex();
			move.ended = table.LocalNextColumnId().GetIndex();
			result.emplace(table.GetTableId(), move);
		}
	}
	return result;
}

void DuckLakeTransactionState::CheckColumnCounters(const DuckLakeCommitContext &context) const {
	if (numbered_tables.empty()) {
		return;
	}
	vector<TableIndex> table_ids;
	for (auto &entry : numbered_tables) {
		table_ids.push_back(entry.first);
	}
	auto result = context.query_metadata(DuckLakeMetadataManager::ReadColumnCountersSql(table_ids));
	auto counters = DuckLakeMetadataManager::ParseColumnCounters(*result);
	set<TableIndex> tables_dropped_by_others;
	set<TableIndex> tables_altered_by_others;
	for (auto &entry : numbered_tables) {
		auto counter = counters.find(entry.first);
		if (counter == counters.end()) {
			tables_dropped_by_others.insert(entry.first);
		} else if (counter->second != entry.second.read) {
			tables_altered_by_others.insert(entry.first);
		}
	}
	for (auto &entry : numbered_tables) {
		ConflictCheck(entry.first, tables_dropped_by_others, "alter table", "dropped it");
		ConflictCheck(entry.first, tables_altered_by_others, "alter table", "altered it");
	}
}

//! Returns false if the rollback failed too, as it does on a connection that the server has ended
static bool RollbackKeepingError(const DuckLakeCommitContext &context) {
	try {
		context.try_rollback();
	} catch (std::exception &) { // NOLINT
		return false;
	}
	return true;
}

bool DuckLakeTransactionState::FindConflictWithOtherCommits(const TransactionChangeInformation &changes,
                                                            const DuckLakeCommitContext &context, ErrorData &error) {
	try {
		context.prepare_retry();
	} catch (std::exception &) { // NOLINT
		RollbackKeepingError(context);
		return false;
	}
	bool found_conflict = false;
	try {
		CheckForConflicts(changes, context);
		CheckColumnCounters(context);
	} catch (std::exception &ex) {
		ErrorData conflict(ex);
		if (conflict.Type() == ExceptionType::TRANSACTION &&
		    StringUtil::StartsWith(conflict.RawMessage(), DuckLakeMetadataManager::TransactionConflictPrefix())) {
			error = std::move(conflict);
			found_conflict = true;
		}
	}
	if (!found_conflict) {
		try {
			context.verify_commit_chain();
		} catch (std::exception &ex) {
			ErrorData chain_error(ex);
			// what the chain check finds replaces the error, a failed read of the branch rows does not
			if (chain_error.Type() == ExceptionType::INVALID_INPUT) {
				error = std::move(chain_error);
				found_conflict = true;
			}
		}
	}
	RollbackKeepingError(context);
	return found_conflict;
}

bool DuckLakeTransactionState::IsDurableCommitError(const ErrorData &error) {
	// the one signal that the commit itself landed, the text of duckdb duck_transaction_manager.cpp
	return StringUtil::Contains(error.RawMessage(), "Transaction COMMIT succeeded and is durable");
}

bool DuckLakeTransactionState::CommitMayHaveBeenPublished(const ErrorData &error) {
	// an error that invalidates the database struck mid-commit, so its checkpoint may have written the header
	if (Exception::InvalidatesDatabase(error.Type())) {
		return true;
	}
	auto &message = error.RawMessage();
	// the checkpoint texts of duckdb storage_manager.cpp, for a relayed error whose type did not survive
	bool checkpoint_failed = StringUtil::Contains(message, "Checkpoint failed for database") ||
	                         StringUtil::Contains(message, "Failed to create checkpoint because of error");
	return error.Type() == ExceptionType::IO || IsDurableCommitError(error) || checkpoint_failed;
}

bool DuckLakeTransactionState::IsCommitRejection(const ErrorData &error) {
	auto &message = error.RawMessage();
	return StringUtil::StartsWith(message, "Failed to commit DuckLake transaction.") ||
	       StringUtil::StartsWith(message, "Server-side ducklake_commit");
}

ErrorData ErrorOfCommitOutcome(DuckLakeCommitOutcome outcome, const ErrorData &error) {
	switch (outcome) {
	case DuckLakeCommitOutcome::PUBLISHED:
		return ErrorData(ExceptionType::IO,
		                 "The transaction was committed, but the server failed to respond: " + error.RawMessage());
	case DuckLakeCommitOutcome::PUBLICATION_UNKNOWN: {
		const string sentence = "It is unknown whether the transaction was committed, its commit was sent and failed "
		                        "without a rejection: ";
		auto &message = error.RawMessage();
		// a message that holds the sentence keeps its text
		if (StringUtil::Contains(message, sentence)) {
			return ErrorData(ExceptionType::IO, message);
		}
		return ErrorData(ExceptionType::IO, sentence + message);
	}
	default:
		return error;
	}
}

//! Whether a test asked for an internal error of a commit that was sent, with ducklake_debug_internal_commit_error
static bool DebugInternalCommitError(DatabaseInstance &db) {
	Value setting;
	db.TryGetCurrentSetting(Identifier("ducklake_debug_internal_commit_error"), setting);
	return !setting.IsNull() && setting.GetValue<bool>();
}

//! The error a test asked for after a commit that was carried out, with ducklake_debug_commit_reply_error
static string DebugCommitReplyError(DatabaseInstance &db) {
	Value setting;
	db.TryGetCurrentSetting(Identifier("ducklake_debug_commit_reply_error"), setting);
	return setting.IsNull() ? string() : StringValue::Get(setting);
}

//! Commits the metadata connection. A commit that is durable although it reports an error is published: the error
//! is kept for the end of the commit, as nothing can be rolled back, retried or cleaned up after it.
//! After any other error the catalog is asked for the snapshot and the files of a commit that wrote a snapshot
static void CommitMetadata(DuckLakeTransactionState &state, const DuckLakeCommitContext &context,
                           ErrorData &error_after_commit, bool &commit_sent,
                           optional_ptr<const DuckLakeSnapshot> commit_snapshot = nullptr) {
	commit_sent = true;
	try {
		if (DebugInternalCommitError(state.db)) {
			throw InternalException("Debug internal error of a sent commit (ducklake_debug_internal_commit_error)");
		}
		context.commit_connection();
		auto reply_error = DebugCommitReplyError(state.db);
		if (!reply_error.empty()) {
			throw TransactionException(reply_error);
		}
	} catch (std::exception &ex) {
		ErrorData error(ex);
		if (DuckLakeTransactionState::IsDurableCommitError(error)) {
			error_after_commit = std::move(error);
		} else {
			auto outcome = commit_snapshot ? context.read_commit_outcome(*commit_snapshot)
			                               : DuckLakeCommitOutcome::PUBLICATION_UNKNOWN;
			if (outcome == DuckLakeCommitOutcome::PUBLISHED && state.files_owned_by_client) {
				// the client of a server can name its files in any way, so they do not prove its commit
				// an IO error keeps it unknown, and it is not sent again
				throw IOException(error.RawMessage());
			}
			// a commit that is not in the catalog published nothing, like one that was not sent
			commit_sent = outcome != DuckLakeCommitOutcome::NOT_PUBLISHED;
			if (outcome != DuckLakeCommitOutcome::PUBLISHED) {
				throw;
			}
		}
	}
	state.ReportCommitOutcome(DuckLakeCommitOutcome::PUBLISHED);
}

static string AttemptIdCounterMoveSql(const DuckLakeCommitState &commit_state) {
	auto &read = commit_state.id_counter_read;
	DuckLakeIdCounter ended;
	ended.next_catalog_id = commit_state.commit_snapshot.next_catalog_id;
	ended.next_file_id = commit_state.commit_snapshot.next_file_id;
	if (ended.next_catalog_id == read.next_catalog_id && ended.next_file_id == read.next_file_id) {
		// LCOV_EXCL_START
		throw InternalException("A commit that read the id counter took no id");
		// LCOV_EXCL_STOP
	}
	return DuckLakeMetadataManager::MoveIdCounterSql(read, ended);
}

void DuckLakeTransactionState::Commit(const TransactionChangeInformation &transaction_changes,
                                      const DuckLakeRetryConfig &retry_config, const DuckLakeCommitContext &context) {
	SnapshotAndStats commit_stats_snapshot;
	ErrorData error_after_commit;
	auto &commit_snapshot = commit_stats_snapshot.snapshot;
	optional_ptr<vector<DuckLakeGlobalStatsInfo>> stats;
	bool flushed_inlined = false;
	bool wrote_snapshot = true;
	if (context.SupportsBranching()) {
		// the entries of the transaction do not change between the attempts
		numbered_tables = GetNumberedTables();
	}
	// an attempt that starts over is not counted as a retry
	idx_t retries = 0;
	idx_t start_overs = 0;
	bool locks_snapshots = false;
	auto begin_retry = [&]() {
		locks_snapshots = true;
		context.wait_before_retry();
		context.prepare_retry();
	};
	for (idx_t i = 0;; i++) {
		bool can_retry;
		bool retryable_metadata_error = false;
		// only a commit that was sent can be published, a failure before that published nothing
		bool commit_sent = false;
		// the cast of a guarded counter fails in the commit batch and nowhere else
		bool batch_failed = false;
		auto attempt_changes = transaction_changes;
		auto attempt_dropped_file_stats = dropped_file_stats;
		try {
			can_retry = false;
			merge_refused = false;
			if (locks_snapshots) {
				locks_snapshots = context.lock_snapshots();
			}
			context.verify_branch_writes();
			if (i > 0 || files_owned_by_client || attempt_changes.HasRefChanges() || !picked_commits.empty()) {
				// a retry, catalog-wide names, a pick, a revert or a commit from a client's older snapshot checks first
				commit_stats_snapshot = CheckForConflicts(attempt_changes, context);
				stats = &commit_stats_snapshot.stats;
			} else {
				commit_stats_snapshot.snapshot = context.get_snapshot();
			}
			context.verify_commit_chain();
			auto fork_snapshot = context.commit_chain.ForkSnapshot();
			// a lineage without a snapshot leaves the head unset and does not hold the fork
			bool head_read = commit_snapshot.snapshot_id != DConstants::INVALID_INDEX;
			if (fork_snapshot.IsValid() && (!head_read || commit_snapshot.snapshot_id < fork_snapshot.GetIndex())) {
				throw InvalidInputException("Corrupt DuckLake - branch %llu forks at snapshot %llu, which the branch "
				                            "it continues from does not hold",
				                            context.commit_chain.BranchId(), fork_snapshot.GetIndex());
			}
			if (!head_read && context.commit_chain.OnBranch()) {
				// a branch without a parent has no fork to name
				throw InvalidInputException("No snapshot found in DuckLake");
			}
			commit_snapshot.snapshot_id++;
			commit_snapshot.branch_id = context.commit_chain.BranchId();
			if (SchemaChangesMade()) {
				// we changed the schema - need to get a new schema version
				commit_snapshot.schema_version++;
			}
			// a counter another commit moved is a conflict of the alter, which no retry resolves
			CheckColumnCounters(context);
			can_retry = true;
			if (i > 0) {
				// the rollback of the failed attempt also undid what the transaction wrote before its commit
				context.rewrite_before_retry();
			}
			// read after the latest snapshot, so a commit the expiry does not see takes the id of the new snapshot
			auto expiry = context.get_expired_snapshots(i, commit_snapshot.snapshot_id - 1);
			auto &expired_snapshots = expiry.snapshots;
			// a commit of options alone, or of an expiry with nothing left to expire, writes no snapshot
			wrote_snapshot = context.write_snapshot &&
			                 (!expired_snapshots.empty() || !expiry.tags.empty() || !context.only_expires_snapshots);
			if (!wrote_snapshot && !context.locks_config_options) {
				CommitMetadata(*this, context, error_after_commit, commit_sent);
				break;
			}
			for (auto &snapshot : expired_snapshots) {
				attempt_changes.expired_snapshots.insert(snapshot.id);
			}
			for (auto &tag : expiry.tags) {
				attempt_changes.dropped_snapshot_tags.insert(tag.name);
			}
			// the snapshots of a branch merged into main land above its head, the snapshot of the commit follows them
			commit_snapshot.snapshot_id += MergedSnapshotCount();
			merged_schema_version = optional_idx();
			for (auto &merge : branch_merges) {
				if (!merge.LandsOnCommit()) {
					// the snapshots land on another branch, the snapshot of the commit keeps its schema version
					continue;
				}
				auto schema_version = merge.schema_version + merge.schema_version_offset;
				if (schema_version > commit_snapshot.schema_version) {
					// the schema changes of the branch are those of main from here on
					merged_schema_version = commit_snapshot.schema_version;
					commit_snapshot.schema_version = schema_version;
				}
			}
			context.set_delete_commit_snapshot(commit_snapshot.snapshot_id);
			RewriteMergedFiles(context, commit_snapshot);
			DuckLakeCommitState commit_state(commit_snapshot);
			commit_state.supports_row_visibility = context.SupportsRowVisibility();
			if (context.SupportsBranching()) {
				// the ids of a 2.0 catalog come from the id counter row every branch shares
				commit_state.id_counter_reader = context.query_metadata;
			}
			string batch_queries;
			if (wrote_snapshot) {
				// the changes take the ids of the commit, so they are rendered before the batch names its counters
				auto changes = CommitChanges(commit_state, attempt_changes, stats, context, attempt_dropped_file_stats);
				// write the new snapshot
				batch_queries = DuckLakeMetadataManager::InsertSnapshotSql(context.SupportsBranching());
				// the parent snapshots are inserted before the id counter moves, the order of a commit on a branch
				batch_queries += WriteParentRecordSnapshots(commit_snapshot);
				for (const auto &merge : branch_merges) {
					// the commits a reset kept take the id of the branch ahead of every statement that names it
					batch_queries += DuckLakeMetadataManager::FoldKeptCommitsSql(merge);
					// the record names the snapshot rows of the branch, so it is written before they move
					batch_queries += DuckLakeMetadataManager::RecordMergedSnapshotsSql(merge);
					// they take their keys ahead of the id counter, the order a commit takes the two in
					batch_queries += DuckLakeMetadataManager::MoveBranchSnapshotsSql(merge);
				}
				if (commit_state.read_id_counter) {
					// the move follows the snapshot rows, so commits take the rows they share in one order
					batch_queries += AttemptIdCounterMoveSql(commit_state);
				}
				for (auto &entry : numbered_tables) {
					// the column id counters follow in ascending table id
					batch_queries += DuckLakeMetadataManager::MoveColumnCounterSql(entry.first, entry.second);
				}
				if (!expired_snapshots.empty()) {
					batch_queries +=
					    DuckLakeMetadataManager::DeleteSnapshotsSql(expired_snapshots, context.SupportsBranching());
				}
				for (auto &tag : expiry.tags) {
					batch_queries += DuckLakeMetadataManager::EndSnapshotTagSql(tag, context.commit_chain);
				}
				batch_queries += changes;
				batch_queries += WriteSnapshotChanges(commit_state, attempt_changes, context);
				batch_queries += WriteParentRecordChanges();
			}
			// joined right before the batch, which takes the snapshot id that the others wait for in any case
			if (wrote_snapshot && !context.try_join_attempts(i) && start_overs < retry_config.max_retry_count) {
				// an expiry retries, the attempt starts over after it, but no more often than the commit may retry
				start_overs++;
				RollbackKeepingError(context);
				begin_retry();
				continue;
			}
			// on a catalog that commits each statement, running the batch already sends the commit
			commit_sent = context.publishes_with_batch;
			auto res = context.execute_commit_batch(commit_snapshot, batch_queries);
			if (res->HasError()) {
				auto &commit_error = res->GetErrorObject();
				retryable_metadata_error = context.is_retryable_metadata_error(commit_error.RawMessage());
				batch_failed = true;
				commit_error.Throw("Failed to flush changes into DuckLake: ");
			}
			if (!expired_snapshots.empty()) {
				context.cleanup_expired_snapshots(expired_snapshots);
			}
			flushed_inlined = !flushed_inlined_tables.empty();
			context.flush_cache_if_pending();
			CommitMetadata(*this, context, error_after_commit, commit_sent,
			               wrote_snapshot ? &commit_snapshot : nullptr);
			// a swap cannot throw: nothing fails between the commit and the end of the attempt, which is never retried
			KeepMergedFiles();
			committed_tables.swap(commit_state.committed_tables);
			committed_entry_oids.swap(commit_state.new_entry_oids);
			break;
		} catch (std::exception &ex) {
			ErrorData error(ex);
			bool rolled_back = RollbackKeepingError(context);
			bool lock_timeout = context.is_lock_timeout(error);
			// the rollback fails once the server has ended the session, or after an error that no retry can fix
			bool session_ended = !rolled_back && !IsSevereError(error);
			if (locks_snapshots && !commit_sent && (lock_timeout || session_ended)) {
				// a limit on its waits ended the attempt, the next one has neither the limits nor the lock
				locks_snapshots = false;
				context.prepare_retry();
				continue;
			}
			// a role can limit the wait for a lock, and the retry of an expiry can hold its lock for longer
			retryable_metadata_error =
			    retryable_metadata_error || lock_timeout || context.is_retryable_metadata_error(error.RawMessage());
			// a refusal of a merge or a rebase is final, a name or a path in its text can hold a word of a conflict
			bool retryable = !merge_refused && (retryable_metadata_error ||
			                                    (can_retry && DuckLakeTransaction::RetryOnError(error.RawMessage())));
			// a rejection is an answer of the catalog: it rolled back, so nothing was published
			bool rejected = retryable || context.is_catalog_rejection(error.RawMessage());
			bool publication_unknown = commit_sent && (!rejected || CommitMayHaveBeenPublished(error));
			if (publication_unknown) {
				// sent and not rejected, as after a lost connection: the commit may have been published
				ReportCommitOutcome(DuckLakeCommitOutcome::PUBLICATION_UNKNOWN);
			} else if (batch_failed && error.Type() != ExceptionType::INTERNAL) {
				// the failed cast of a guarded counter carries its conflict text, which replaces the error of the cast
				auto counter_conflict = DuckLakeMetadataManager::EmbeddedCounterConflict(error.RawMessage());
				if (!counter_conflict.empty()) {
					error = ErrorData(ExceptionType::TRANSACTION, counter_conflict);
				}
			}
			// an internal error is a bug that a retry cannot fix
			// a retryable metadata error in the conflict check is retried, a conflict that it finds is not
			// a commit that may have been published is not sent again
			bool retry_on_error =
			    error.Type() != ExceptionType::INTERNAL && !context.skip_retry() && retryable && !publication_unknown;
			if (retry_on_error) {
				try {
					context.verify_retry();
				} catch (std::exception &retry_ex) {
					// a lock timeout does not mean that another commit preceded this one
					if (!lock_timeout) {
						error = ErrorData(retry_ex);
					}
					retry_on_error = false;
				}
			}
			// We perform one initial attempt plus up to max_retry_count retries.
			bool finished_retrying = retries >= retry_config.max_retry_count;
			if (retry_on_error && finished_retrying &&
			    FindConflictWithOtherCommits(transaction_changes, context, error)) {
				retry_on_error = false;
			}
			if (!retry_on_error || finished_retrying) {
				// we abort after the max retry count
				// a commit that may have been published keeps its files, the metadata can name them
				if (!publication_unknown) {
					CleanupFiles();
				}
				string error_message = "Failed to commit DuckLake transaction.\n";
				// only an error that another retry could solve gets the advice to raise the retry count
				if (retry_on_error) {
					auto suggested_count =
					    MaxValue<idx_t>(retry_config.max_retry_count * 10, DuckLakeRetryConfig().max_retry_count);
					error_message += StringUtil::Format(
					    "Exceeded the maximum retry count of %d set by the ducklake_max_retry_count setting.\n"
					    "Consider increasing the value with: e.g., \"SET ducklake_max_retry_count = %d;\"\n",
					    retry_config.max_retry_count, suggested_count);
				}
				if (!merge_refused) {
					error_message += context.commit_error_hint(error.Message());
				}
				// an internal error and an error that invalidates the database keep their type and their text
				if (publication_unknown && error.Type() != ExceptionType::INTERNAL &&
				    !Exception::InvalidatesDatabase(error.Type())) {
					error = ErrorOfCommitOutcome(DuckLakeCommitOutcome::PUBLICATION_UNKNOWN, error);
				}
				error.Throw(error_message);
			}

#ifndef DUCKDB_NO_THREADS
			RandomEngine random;
			// random multiplier between 0.5 - 1.0
			double random_multiplier = (random.NextRandom() + 1.0) / 2.0;
			auto sleep_amount = retry_config.WaitMs(retries, NumericLimits<idx_t>::Maximum(), random_multiplier);
			std::this_thread::sleep_for(std::chrono::milliseconds(sleep_amount));
#endif

			retries++;
			// retry the transaction (with a new snapshot id)
			// clear the inlined table caches - the rollback undid any table creation from the previous attempt
			begin_retry();
		}
	}
	// the error of a commit that is durable is reported once the committer knows what it published
	auto report_error_after_commit = [&]() {
		if (error_after_commit.HasError()) {
			error_after_commit.Throw();
		}
	};
	if (!wrote_snapshot) {
		report_error_after_commit();
		return;
	}
	// If we got here, this snapshot was successful
	context.set_entry_oids(committed_entry_oids);
	context.set_committed_snapshot_id(commit_snapshot.snapshot_id, commit_snapshot.next_catalog_id,
	                                  commit_snapshot.next_file_id);
	context.set_table_options(committed_table_options);
	for (auto &entry : dropped_file_stats) {
		context.invalidate_table_stats_cache(commit_snapshot.next_file_id, entry.first);
	}
	for (auto &table_id : merged_stats_tables) {
		context.invalidate_table_stats_cache(commit_snapshot.next_file_id, table_id);
	}
	for (auto &table_id : left_out_stats_tables) {
		context.invalidate_table_stats_cache(commit_snapshot.next_file_id, table_id);
	}
	// a compaction without new files keeps the next file id of the cached stats
	for (auto &table_id : local_changes.GetCompactedTables()) {
		context.invalidate_table_stats_cache(commit_snapshot.next_file_id, table_id);
	}
	if (flushed_inlined && !context.skip_drop_empty_inlined) {
		try {
			DropEmptySupersededInlinedTables(context);
		} catch (std::exception &ex) {
			context.report_post_commit_error(ErrorData(ex).Message());
		}
	}
	context.set_catalog_version(commit_snapshot.schema_version);
	if (SchemaChangesMade()) {
		// No-op if the previous schema version doesn't exist in cache.
		context.invalidate_schema_cache(commit_snapshot.schema_version - 1);
	}
	if (merged_schema_version.IsValid()) {
		context.invalidate_schema_cache(merged_schema_version.GetIndex());
	}
	report_error_after_commit();
}

} // namespace duckdb
