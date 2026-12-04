#include "functions/ducklake_table_functions.hpp"
#include "common/ducklake_types.hpp"
#include "storage/ducklake_catalog.hpp"
#include "storage/ducklake_metadata_manager.hpp"
#include "storage/ducklake_multi_file_list.hpp"
#include "storage/ducklake_scan.hpp"
#include "storage/ducklake_schema_entry.hpp"
#include "storage/ducklake_table_entry.hpp"
#include "storage/ducklake_transaction.hpp"
#include "storage/ducklake_transaction_changes.hpp"
#include "duckdb/common/multi_file/multi_file_function.hpp"
#include "duckdb/execution/physical_plan_generator.hpp"
#include "duckdb/planner/binder.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/operator/logical_extension_operator.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/planner/operator/logical_insert.hpp"
#include "duckdb/planner/operator/logical_projection.hpp"

namespace duckdb {

//! The row a pick returns for a table of the picked commit
static vector<LogicalType> CherryPickResultTypes() {
	return {LogicalType::VARCHAR, LogicalType::VARCHAR, LogicalType::BIGINT, LogicalType::BIGINT, LogicalType::BIGINT};
}

class DuckLakeCherryPickGlobalState : public GlobalSinkState {
public:
	//! One row per table of the picked commit
	vector<vector<Value>> rows;
	//! The rows the pick inserted, updated and deleted in all of them
	idx_t changed_rows = 0;
};

class DuckLakeCherryPickSourceState : public GlobalSourceState {
public:
	idx_t offset = 0;
};

//! Collects the rows of the tables of a pick and records the pick behind the last of them
class DuckLakeCherryPick : public PhysicalOperator {
public:
	DuckLakeCherryPick(PhysicalPlan &physical_plan, const vector<LogicalType> &types, DuckLakeCatalog &catalog,
	                   DuckLakePickedCommit commit_p, PhysicalOperator &child)
	    : PhysicalOperator(physical_plan, PhysicalOperatorType::EXTENSION, types, child.estimated_cardinality),
	      catalog(catalog), commit(std::move(commit_p)) {
		children.push_back(child);
	}

	DuckLakeCatalog &catalog;
	DuckLakePickedCommit commit;

public:
	SourceResultType GetDataInternal(ExecutionContext &context, DataChunk &chunk,
	                                 OperatorSourceInput &input) const override {
		auto &rows = sink_state->Cast<DuckLakeCherryPickGlobalState>().rows;
		auto &offset = input.global_state.Cast<DuckLakeCherryPickSourceState>().offset;
		DuckLakeBaseMetadataFunction::ScanRows(rows, offset, chunk);
		return offset < rows.size() ? SourceResultType::HAVE_MORE_OUTPUT : SourceResultType::FINISHED;
	}

	unique_ptr<GlobalSourceState> GetGlobalSourceState(ClientContext &context) const override {
		return make_uniq<DuckLakeCherryPickSourceState>();
	}

	bool IsSource() const override {
		return true;
	}

	SinkResultType Sink(ExecutionContext &context, DataChunk &chunk, OperatorSinkInput &input) const override {
		auto &gstate = input.global_state.Cast<DuckLakeCherryPickGlobalState>();
		for (idx_t row_idx = 0; row_idx < chunk.size(); row_idx++) {
			vector<Value> row;
			for (idx_t col_idx = 0; col_idx < chunk.ColumnCount(); col_idx++) {
				row.push_back(chunk.GetValue(col_idx, row_idx));
			}
			// the counts follow the names of the schema and the table
			for (idx_t col_idx = 2; col_idx < row.size(); col_idx++) {
				gstate.changed_rows += row[col_idx].GetValue<idx_t>();
			}
			gstate.rows.push_back(std::move(row));
		}
		return SinkResultType::NEED_MORE_INPUT;
	}

	SinkFinalizeType Finalize(Pipeline &pipeline, Event &event, ClientContext &context,
	                          OperatorSinkFinalizeInput &input) const override {
		auto &gstate = input.global_state.Cast<DuckLakeCherryPickGlobalState>();
		if (gstate.changed_rows == 0) {
			DuckLakeTransaction::ThrowCannotCherryPick(commit, "it changed no rows");
		}
		DuckLakeTransaction::Get(context, catalog).AddPickedCommit(commit);
		return SinkFinalizeType::READY;
	}

	unique_ptr<GlobalSinkState> GetGlobalSinkState(ClientContext &context) const override {
		return make_uniq<DuckLakeCherryPickGlobalState>();
	}

	bool IsSink() const override {
		return true;
	}

	string GetName() const override {
		return "DUCKLAKE_CHERRY_PICK";
	}
};

class DuckLakeLogicalCherryPick : public LogicalExtensionOperator {
public:
	DuckLakeLogicalCherryPick(TableIndex table_index, DuckLakeCatalog &catalog,
	                          shared_ptr<DuckLakePickedCommit> commit_p)
	    : table_index(table_index), catalog(catalog), commit(std::move(commit_p)) {
	}

	TableIndex table_index;
	DuckLakeCatalog &catalog;
	//! Shared with the transaction, which refuses another pick while this plan holds it
	shared_ptr<DuckLakePickedCommit> commit;

public:
	PhysicalOperator &CreatePlan(ClientContext &context, PhysicalPlanGenerator &planner) override {
		auto &child = planner.CreatePlan(*children[0]);
		return planner.Make<DuckLakeCherryPick>(types, catalog, *commit, child);
	}

	string GetName() const override {
		return "DUCKLAKE_CHERRY_PICK";
	}

	string GetExtensionName() const override {
		return "ducklake";
	}

	vector<ColumnBinding> GetColumnBindings() override {
		return GenerateColumnBindings(table_index, CherryPickResultTypes().size());
	}

	void ResolveTypes() override {
		types = CherryPickResultTypes();
	}
};

//! The columns and nested fields of a table entry as its column rows would hold them
static void AddColumnRows(const vector<DuckLakeColumnInfo> &columns, optional_idx parent_column,
                          map<idx_t, DuckLakeColumnRow> &rows) {
	for (auto &column : columns) {
		DuckLakeColumnRow row;
		row.name = column.name;
		row.type = DuckLakeTypes::FromString(column.type);
		row.parent_column = parent_column;
		rows.emplace(column.id.index, std::move(row));
		AddColumnRows(column.children, column.id.index, rows);
	}
}

//! The table of the attached branch that a table of the picked commit is written to
static DuckLakeTableEntry &GetPickedTable(DuckLakeTransaction &transaction, const DuckLakePickedCommit &commit,
                                          TableIndex table_id) {
	auto entry = transaction.GetLatestEntryById(table_id);
	if (!entry || entry->type != CatalogType::TABLE_ENTRY || transaction.IsDeleted(*entry)) {
		DuckLakeTransaction::ThrowCannotCherryPick(
		    commit, StringUtil::Format("table %d does not exist on the attached branch", table_id.index));
	}
	auto &table = entry->Cast<DuckLakeTableEntry>();
	// the files of the commit are read with this entry, so it has to hold the columns the commit wrote
	auto picked_columns = transaction.GetMetadataManager().GetTableColumnRows(table_id, commit.snapshot, commit.chain);
	map<idx_t, DuckLakeColumnRow> columns;
	AddColumnRows(table.GetTableColumns(), optional_idx(), columns);
	bool same_columns = columns.size() == picked_columns.size();
	for (auto &picked : picked_columns) {
		auto column = columns.find(picked.first);
		same_columns = same_columns && column != columns.end() &&
		               column->second.name.GetIdentifierName() == picked.second.name.GetIdentifierName() &&
		               column->second.type == picked.second.type &&
		               column->second.parent_column == picked.second.parent_column;
	}
	if (!same_columns) {
		DuckLakeTransaction::ThrowCannotCherryPick(
		    commit, StringUtil::Format("the columns of table \"%s\" on the attached branch are not the columns it had "
		                               "at that snapshot",
		                               table.name.GetIdentifierName()));
	}
	return table;
}

//! The scan of the rows the picked commit inserted into the table
static unique_ptr<LogicalOperator> ScanPickedInsertions(ClientContext &context, Binder &binder,
                                                        DuckLakeTransaction &transaction,
                                                        const DuckLakePickedCommit &commit, DuckLakeTableEntry &table) {
	unique_ptr<FunctionData> bind_data;
	EntryLookupInfo lookup(CatalogType::TABLE_ENTRY, QualifiedName(table.name));
	auto scan_function = table.GetScanFunctionById(context, bind_data, lookup);
	auto &read_info = scan_function.function_info->Cast<DuckLakeFunctionInfo>();
	// the commit is read over the chain of its branch, without the changes of this transaction
	read_info.scan_type = DuckLakeScanType::SCAN_INSERTIONS;
	read_info.snapshot = commit.snapshot;
	read_info.start_snapshot = make_uniq<DuckLakeSnapshot>(commit.snapshot);
	read_info.include_local_changes = false;
	read_info.chain = make_uniq<DuckLakeBranchChain>(commit.chain);
	auto file_list = make_shared_ptr<DuckLakeMultiFileList>(read_info, vector<DuckLakeDataFile>(), nullptr);
	// a file added by name names a name map, which the attach loads by the file ids of its own snapshots
	set<idx_t> mapping_ids;
	for (auto &file : file_list->GetFiles()) {
		if (file.mapping_id.IsValid()) {
			mapping_ids.insert(file.mapping_id.index);
		}
	}
	transaction.GetCatalog().AddNameMaps(transaction.GetMetadataManager().GetColumnMappings(mapping_ids));
	bind_data->Cast<MultiFileBindData>().file_list = std::move(file_list);

	auto column_types = read_info.column_types;
	auto column_names = StringsToIdentifiers(read_info.column_names);
	auto scan = make_uniq<LogicalGet>(binder.GenerateTableIndex(), BoundTableFunction(std::move(scan_function)),
	                                  std::move(bind_data), std::move(column_types), std::move(column_names),
	                                  table.GetVirtualColumns());
	auto &column_ids = scan->GetMutableColumnIds();
	for (idx_t i = 0; i < table.GetColumns().PhysicalColumnCount(); i++) {
		column_ids.emplace_back(i);
	}
	return std::move(scan);
}

//! The plan that writes the rows of a table of the picked commit and returns its row of the result
static unique_ptr<LogicalOperator> PlanPickedTable(ClientContext &context, Binder &binder,
                                                   DuckLakeTransaction &transaction, const DuckLakePickedCommit &commit,
                                                   DuckLakeTableEntry &table) {
	// the rows the commit inserted get new row ids through the insert of the attached branch
	auto insert = make_uniq<LogicalInsert>(table, binder.GenerateTableIndex());
	insert->children.push_back(ScanPickedInsertions(context, binder, transaction, commit, table));
	vector<unique_ptr<Expression>> row;
	row.push_back(make_uniq<BoundConstantExpression>(Value(table.schema.GetSchemaName())));
	row.push_back(make_uniq<BoundConstantExpression>(Value(table.name.GetIdentifierName())));
	row.push_back(make_uniq<BoundColumnRefExpression>(LogicalType::BIGINT,
	                                                  ColumnBinding(insert->table_index, ProjectionIndex(0))));
	row.push_back(make_uniq<BoundConstantExpression>(Value::BIGINT(0)));
	row.push_back(make_uniq<BoundConstantExpression>(Value::BIGINT(0)));
	auto result = make_uniq<LogicalProjection>(binder.GenerateTableIndex(), std::move(row));
	result->children.push_back(std::move(insert));
	return std::move(result);
}

static unique_ptr<LogicalOperator> CherryPickBind(ClientContext &context, TableFunctionBindInput &input,
                                                  TableIndex bind_index, vector<Identifier> &return_names) {
	auto &catalog = DuckLakeTableFunctionUtil::GetBranchCatalog(context, input, DatabaseModificationType::INSERT_DATA);
	auto branch_name = DuckLakeTableFunctionUtil::NameFromInput(input.inputs[1], "Branch");
	DuckLakeTableFunctionUtil::VerifySnapshotIdentifier(input.inputs[2]);
	auto snapshot_id = input.inputs[2].DefaultCastAs(LogicalType::UBIGINT).GetValue<idx_t>();
	auto &transaction = DuckLakeTransaction::Get(context, catalog);
	auto shared_commit = transaction.ReadPickedCommit(branch_name, snapshot_id);
	auto &commit = *shared_commit;

	auto other_change = SnapshotChangeInformation::FirstChangeNotPicked(commit.changes_made);
	if (!other_change.empty()) {
		DuckLakeTransaction::ThrowCannotCherryPick(
		    commit, StringUtil::Format("it holds the change %s, only inserts, updates and deletes of rows are picked",
		                               other_change));
	}
	auto changes = SnapshotChangeInformation::ParseChangesMade(commit.changes_made);
	if (changes.inserted_tables.empty()) {
		DuckLakeTransaction::ThrowCannotCherryPick(commit, "it changed no rows");
	}
	vector<unique_ptr<LogicalOperator>> tables;
	for (auto &table_id : changes.inserted_tables) {
		auto &table = GetPickedTable(transaction, commit, table_id);
		tables.push_back(PlanPickedTable(context, *input.binder, transaction, commit, table));
	}
	return_names = {"schema_name", "table_name", "rows_inserted", "rows_updated", "rows_deleted"};
	auto child = input.binder->UnionOperators(std::move(tables), return_names.size());
	child->ResolveOperatorTypes();
	auto pick = make_uniq<DuckLakeLogicalCherryPick>(bind_index, catalog, std::move(shared_commit));
	// the references keep the columns of the tables through the optimizer
	auto bindings = child->GetColumnBindings();
	for (idx_t i = 0; i < bindings.size(); i++) {
		pick->expressions.push_back(make_uniq<BoundColumnRefExpression>(child->types[i], bindings[i]));
	}
	pick->children.push_back(std::move(child));
	return std::move(pick);
}

DuckLakeCherryPickFunction::DuckLakeCherryPickFunction()
    : TableFunction("ducklake_cherry_pick",
                    FunctionSignature()
                        .AddPositionalOnly("catalog", LogicalType::VARCHAR)
                        .AddPositionalOnly("branch_name", LogicalType::VARCHAR)
                        .AddPositionalOnly("snapshot_id", LogicalType::BIGINT),
                    nullptr, nullptr, nullptr) {
	bind_operator = CherryPickBind;
}

} // namespace duckdb
