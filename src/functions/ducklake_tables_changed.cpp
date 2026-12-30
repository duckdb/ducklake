#include "functions/ducklake_table_functions.hpp"
#include "duckdb/parser/qualified_name.hpp"
#include "storage/ducklake_catalog.hpp"
#include "storage/ducklake_transaction.hpp"
#include "storage/ducklake_transaction_changes.hpp"

namespace duckdb {

namespace {

//! What a side did to one table, each count is of snapshots
struct SideTableChanges {
	//! The snapshots of the side that touched the table
	set<idx_t> snapshots;
	idx_t altered = 0;
	idx_t inserted_into = 0;
	idx_t deleted_from = 0;
	idx_t delete_attempted = 0;
	idx_t maintained = 0;
	//! Its version rows born on the side, and whether one is older than the side
	idx_t born = 0;
	bool older = false;
	//! Its version row that lives at the head, the one at the shared snapshot and its newest one
	optional_ptr<const DuckLakeTableVersion> head;
	optional_ptr<const DuckLakeTableVersion> shared;
	optional_ptr<const DuckLakeTableVersion> last;
};

using SideTables = map<TableIndex, SideTableChanges>;

//! Counts a step once for every table one of the kinds lists
void CountStep(SideTables &tables, idx_t snapshot_id, std::initializer_list<const set<TableIndex> *> kinds,
               idx_t SideTableChanges::*counter) {
	set<TableIndex> listed;
	for (auto kind : kinds) {
		listed.insert(kind->begin(), kind->end());
	}
	for (auto &table_id : listed) {
		auto &table = tables[table_id];
		table.snapshots.insert(snapshot_id);
		if (counter) {
			table.*counter += 1;
		}
	}
}

void CountSteps(SideTables &tables, const vector<DuckLakeBranchStep> &steps) {
	for (auto &step : steps) {
		auto changes = SnapshotChangeInformation::ParseChangesMade(step.changes_made);
		auto id = step.snapshot_id;
		CountStep(tables, id, {&changes.dropped_tables}, nullptr);
		CountStep(tables, id, {&changes.altered_tables}, &SideTableChanges::altered);
		CountStep(tables, id, {&changes.inserted_tables, &changes.tables_inserted_inlined},
		          &SideTableChanges::inserted_into);
		CountStep(tables, id, {&changes.tables_deleted_from, &changes.tables_deleted_inlined},
		          &SideTableChanges::deleted_from);
		CountStep(tables, id, {&changes.tables_delete_attempted}, &SideTableChanges::delete_attempted);
		CountStep(tables, id,
		          {&changes.tables_flushed_inlined, &changes.tables_merge_adjacent, &changes.tables_rewrite_delete,
		           &changes.tables_compacted},
		          &SideTableChanges::maintained);
	}
}

void TakeNewer(optional_ptr<const DuckLakeTableVersion> &kept, const DuckLakeTableVersion &version) {
	if (!kept || version.begin_snapshot > kept->begin_snapshot) {
		kept = version;
	}
}

void AddVersions(SideTables &tables, const vector<DuckLakeTableVersion> &versions, idx_t after_snapshot) {
	for (auto &version : versions) {
		auto &table = tables[version.table_id];
		TakeNewer(table.last, version);
		if (version.at_head) {
			TakeNewer(table.head, version);
		}
		if (version.at_shared) {
			TakeNewer(table.shared, version);
		}
		if (version.begin_snapshot > after_snapshot) {
			// a creation or a rename, which the steps list by name alone
			table.born++;
			table.snapshots.insert(version.begin_snapshot);
		} else {
			table.older = true;
		}
	}
}

Value BigintValue(idx_t count) {
	return Value::BIGINT(NumericCast<int64_t>(count));
}

//! The schema path as the snapshot changes list it, NULL for a schema without a row
Value SchemaName(const map<SchemaIndex, string> &schema_keys, SchemaIndex schema_id) {
	auto entry = schema_keys.find(schema_id);
	if (entry == schema_keys.end()) {
		return Value(LogicalType::VARCHAR);
	}
	return Value(QualifiedName::Parse(entry->second).ToString());
}

vector<Value> TableRow(TableIndex table_id, const SideTableChanges &table,
                       const map<SchemaIndex, string> &schema_keys) {
	// a table the head no longer holds is named by its newest version row
	auto named = table.head ? table.head : table.last;
	// the previous names are set where the schema or the name is another at the shared snapshot
	bool moved = named && table.shared &&
	             (named->schema_id != table.shared->schema_id || named->table_name != table.shared->table_name);
	Value no_name(LogicalType::VARCHAR);
	vector<Value> row;
	row.push_back(BigintValue(table_id.index));
	row.push_back(named ? SchemaName(schema_keys, named->schema_id) : no_name);
	row.push_back(named ? Value(named->table_name) : no_name);
	row.push_back(moved ? SchemaName(schema_keys, table.shared->schema_id) : no_name);
	row.push_back(moved ? Value(table.shared->table_name) : no_name);
	row.push_back(Value::BOOLEAN(!table.shared));
	row.push_back(Value::BOOLEAN(!table.head));
	// the first version row of a table the side created is its creation
	row.push_back(BigintValue(table.born - (table.born > 0 && !table.older ? 1 : 0)));
	row.push_back(BigintValue(table.altered));
	row.push_back(BigintValue(table.inserted_into));
	row.push_back(BigintValue(table.deleted_from));
	row.push_back(BigintValue(table.delete_attempted));
	row.push_back(BigintValue(table.maintained));
	row.push_back(BigintValue(table.snapshots.size()));
	return row;
}

unique_ptr<FunctionData> DuckLakeTablesChangedSinceBind(ClientContext &context, TableFunctionBindInput &input,
                                                        vector<LogicalType> &return_types, vector<Identifier> &names) {
	auto &catalog = DuckLakeTableFunctionUtil::GetBranchCatalog(context, input);
	auto side = DuckLakeTableFunctionUtil::BranchSideFromInput(context, catalog, input.inputs[1], input);
	auto &transaction = DuckLakeTransaction::Get(context, catalog);
	auto &metadata_manager = transaction.GetMetadataManager();
	auto steps = DuckLakeMetadataManager::ReadBranchSteps(*metadata_manager.QueryBranchSteps(side));
	auto result = make_uniq<MetadataBindData>();
	names.emplace_back("table_id");
	return_types.emplace_back(LogicalType::BIGINT);
	for (auto name : {"schema_name", "table_name", "previous_schema_name", "previous_table_name"}) {
		names.emplace_back(name);
		return_types.emplace_back(LogicalType::VARCHAR);
	}
	for (auto name : {"created", "dropped"}) {
		names.emplace_back(name);
		return_types.emplace_back(LogicalType::BOOLEAN);
	}
	for (auto name :
	     {"renamed", "altered", "inserted_into", "deleted_from", "delete_attempted", "maintained", "snapshots"}) {
		names.emplace_back(name);
		return_types.emplace_back(LogicalType::BIGINT);
	}
	if (steps.empty()) {
		DuckLakeTableFunctionUtil::VerifyBranchSide(context, catalog, side, input);
		return std::move(result);
	}
	SideTables tables;
	CountSteps(tables, steps);
	// the schemas are read ahead of the tables, an expiry between the two then leaves no table without its schema
	auto schema_keys = metadata_manager.LoadSchemaKeys();
	auto versions = metadata_manager.LoadTableVersions(side);
	DuckLakeTableFunctionUtil::VerifyBranchSide(context, catalog, side, input);
	AddVersions(tables, versions, side.after_snapshot);
	for (auto &entry : tables) {
		auto &table = entry.second;
		// a table of the shared snapshot that the head no longer holds is listed without a step that names it
		if (table.snapshots.empty() && (!table.shared || table.head)) {
			continue;
		}
		result->rows.push_back(TableRow(entry.first, table, schema_keys));
	}
	return std::move(result);
}

} // namespace

DuckLakeTablesChangedSinceFunction::DuckLakeTablesChangedSinceFunction()
    : DuckLakeBaseMetadataFunction("ducklake_tables_changed_since", DuckLakeTablesChangedSinceBind) {
	GetSignature().AddPositionalOnly("base_branch", LogicalType::VARCHAR);
	GetSignature().WithTypedKwargs("options",
	                               [&](TypedKwargs &options) { options.Add("branch", LogicalType::VARCHAR); });
}

} // namespace duckdb
