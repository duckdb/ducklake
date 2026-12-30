#include "functions/ducklake_table_functions.hpp"
#include "common/ducklake_types.hpp"
#include "common/index.hpp"
#include "storage/ducklake_catalog.hpp"
#include "storage/ducklake_insert.hpp"
#include "storage/ducklake_metadata_manager.hpp"
#include "storage/ducklake_multi_file_list.hpp"
#include "storage/ducklake_multi_file_reader.hpp"
#include "storage/ducklake_scan.hpp"
#include "storage/ducklake_schema_entry.hpp"
#include "storage/ducklake_table_entry.hpp"
#include "storage/ducklake_transaction.hpp"
#include "storage/ducklake_transaction_changes.hpp"
#include "duckdb/common/algorithm.hpp"
#include "duckdb/common/multi_file/multi_file_function.hpp"
#include "duckdb/execution/physical_plan_generator.hpp"
#include "duckdb/parallel/meta_pipeline.hpp"
#include "duckdb/planner/binder.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/expression/bound_conjunction_expression.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/expression/bound_operator_expression.hpp"
#include "duckdb/planner/expression_binder.hpp"
#include "duckdb/planner/operator/logical_comparison_join.hpp"
#include "duckdb/planner/operator/logical_delete.hpp"
#include "duckdb/planner/operator/logical_extension_operator.hpp"
#include "duckdb/planner/operator/logical_filter.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/planner/operator/logical_insert.hpp"
#include "duckdb/planner/operator/logical_order.hpp"
#include "duckdb/planner/operator/logical_projection.hpp"

namespace duckdb {

//! The row a pick returns for a table of the picked commit
static vector<LogicalType> CherryPickResultTypes() {
	return {LogicalType::VARCHAR, LogicalType::VARCHAR, LogicalType::BIGINT, LogicalType::BIGINT, LogicalType::BIGINT};
}

//! The columns of that row that count the rows a pick inserted, updated and deleted
static constexpr idx_t ROWS_INSERTED_COLUMN = 2;
static constexpr idx_t ROWS_UPDATED_COLUMN = 3;
static constexpr idx_t ROWS_DELETED_COLUMN = 4;
//! The column behind them in the row of a step, the count of the removed rows that the check of the table held
static constexpr idx_t ROWS_CHECKED_COLUMN = 5;

//! The row a step of a pick returns for its table
static vector<LogicalType> CherryPickStepTypes() {
	auto types = CherryPickResultTypes();
	types.push_back(LogicalType::BIGINT);
	return types;
}

//! Fails for a commit that holds no row to write, and for a range whose net change holds none
[[noreturn]] static void ThrowChangedNoRows(const DuckLakePickedCommit &commit) {
	if (commit.range.empty()) {
		DuckLakeTransaction::ThrowCannotCherryPick(commit, "it changed no rows");
	}
	DuckLakeTransaction::ThrowCannotCherryPick(
	    commit, StringUtil::Format("its range to snapshot %d changed no rows", commit.Last().snapshot.snapshot_id));
}

class DuckLakeCherryPickGlobalState : public GlobalSinkState {
public:
	//! One row per table of the picked commit
	vector<vector<Value>> rows;
};

class DuckLakeCherryPickSourceState : public GlobalSourceState {
public:
	idx_t offset = 0;
};

//! Collects the rows of the tables of a pick, fails where a delete missed a checked row, then records the pick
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
		auto &rows = input.global_state.Cast<DuckLakeCherryPickGlobalState>().rows;
		for (idx_t row_idx = 0; row_idx < chunk.size(); row_idx++) {
			vector<Value> row;
			for (idx_t col_idx = 0; col_idx < chunk.ColumnCount(); col_idx++) {
				row.push_back(chunk.GetValue(col_idx, row_idx));
			}
			// the steps of a table return a row each, the counts follow the names of the schema and the table
			auto table_row = std::find_if(rows.begin(), rows.end(), [&](const vector<Value> &other) {
				return other[0] == row[0] && other[1] == row[1];
			});
			if (table_row == rows.end()) {
				rows.push_back(std::move(row));
				continue;
			}
			for (idx_t col_idx = ROWS_INSERTED_COLUMN; col_idx < row.size(); col_idx++) {
				auto count = (*table_row)[col_idx].GetValue<idx_t>() + row[col_idx].GetValue<idx_t>();
				(*table_row)[col_idx] = Value::BIGINT(NumericCast<int64_t>(count));
			}
		}
		return SinkResultType::NEED_MORE_INPUT;
	}

	SinkFinalizeType Finalize(Pipeline &pipeline, Event &event, ClientContext &context,
	                          OperatorSinkFinalizeInput &input) const override {
		auto &rows = input.global_state.Cast<DuckLakeCherryPickGlobalState>().rows;
		idx_t changed_rows = 0;
		for (auto &row : rows) {
			auto deleted = row[ROWS_DELETED_COLUMN].GetValue<idx_t>();
			auto updated = row[ROWS_UPDATED_COLUMN].GetValue<idx_t>();
			if (deleted != row[ROWS_CHECKED_COLUMN].GetValue<idx_t>() || deleted < updated) {
				// a commit changed the feed between its reads, or the feed holds two versions of a row it removes once
				throw InvalidInputException("ducklake_cherry_pick: the rows it removes from table \"%s\" changed while "
				                            "the call ran, call it again in a statement of its own",
				                            row[1].ToString());
			}
			row.pop_back();
			// the delete of a table also removed the old versions of the rows the commit updated
			deleted -= updated;
			row[ROWS_DELETED_COLUMN] = Value::BIGINT(NumericCast<int64_t>(deleted));
			for (idx_t col_idx = ROWS_INSERTED_COLUMN; col_idx < row.size(); col_idx++) {
				changed_rows += row[col_idx].GetValue<idx_t>();
			}
		}
		auto &transaction = DuckLakeTransaction::Get(context, catalog);
		if (changed_rows == 0) {
			// the rows were listed behind the branches, a drop, a reset, a merge or an expiry since is told first
			transaction.CheckPickedSource(commit);
			ThrowChangedNoRows(commit);
		}
		transaction.AddPickedCommit(commit);
		return SinkFinalizeType::READY;
	}

	unique_ptr<GlobalSinkState> GetGlobalSinkState(ClientContext &context) const override {
		return make_uniq<DuckLakeCherryPickGlobalState>();
	}

	bool IsSink() const override {
		return true;
	}

	void BuildPipelines(Pipeline &current, MetaPipeline &meta_pipeline) override {
		if (meta_pipeline.HasRecursiveCTE()) {
			// the recursive term of a recursive CTE runs its operators once per iteration and in no order
			throw InvalidInputException(
			    "ducklake_cherry_pick: a statement runs the call once, call it in a statement of its own");
		}
		// the steps write as they run, so the transaction commits only once the sink has recorded the pick
		DuckLakeTransaction::Get(current.GetClientContext(), catalog).BeginPick();
		PhysicalOperator::BuildPipelines(current, meta_pipeline);
	}

	string GetName() const override {
		return "DUCKLAKE_CHERRY_PICK";
	}
};

//! References to the columns an operator returns
static vector<unique_ptr<Expression>> ColumnRefs(LogicalOperator &op) {
	op.ResolveOperatorTypes();
	auto bindings = op.GetColumnBindings();
	vector<unique_ptr<Expression>> refs;
	for (idx_t i = 0; i < bindings.size(); i++) {
		refs.push_back(make_uniq<BoundColumnRefExpression>(op.types[i], bindings[i]));
	}
	return refs;
}

//! A logical operator of a pick, it returns columns of the given types under a table index of its own
class DuckLakeLogicalPickOperator : public LogicalExtensionOperator {
public:
	DuckLakeLogicalPickOperator(TableIndex table_index, vector<LogicalType> column_types_p)
	    : table_index(table_index), column_types(std::move(column_types_p)) {
	}

	TableIndex table_index;
	vector<LogicalType> column_types;

public:
	vector<ColumnBinding> GetColumnBindings() override {
		return GenerateColumnBindings(table_index, column_types.size());
	}

	void ResolveTypes() override {
		types = column_types;
	}

	string GetExtensionName() const override {
		return "ducklake";
	}

	//! Takes the child with references to its columns, which keep them through the optimizer
	void SetChild(unique_ptr<LogicalOperator> child) {
		expressions = ColumnRefs(*child);
		children.push_back(std::move(child));
	}
};

class DuckLakeLogicalCherryPick : public DuckLakeLogicalPickOperator {
public:
	DuckLakeLogicalCherryPick(TableIndex table_index, DuckLakeCatalog &catalog,
	                          shared_ptr<DuckLakePickedCommit> commit_p)
	    : DuckLakeLogicalPickOperator(table_index, CherryPickResultTypes()), catalog(catalog),
	      commit(std::move(commit_p)) {
	}

	DuckLakeCatalog &catalog;
	//! Shared with the checks among the steps of the pick
	shared_ptr<DuckLakePickedCommit> commit;

public:
	PhysicalOperator &CreatePlan(ClientContext &context, PhysicalPlanGenerator &planner) override {
		// a statement is refused where it plans the pick, a view that is bound for its columns plans none
		DuckLakeTransaction::Get(context, catalog).PlanPickAlone(context);
		auto &child = planner.CreatePlan(*children[0]);
		return planner.Make<DuckLakeCherryPick>(types, catalog, *commit, child);
	}

	string GetName() const override {
		return "DUCKLAKE_CHERRY_PICK";
	}
};

class DuckLakeCherryPickCheckState : public GlobalSinkState {
public:
	//! The count of the removed rows
	idx_t row_count = 0;
	//! The lowest row id that a transaction numbered for itself among the rows the first such commit removed
	optional_idx local_row;
	idx_t local_snapshot = 0;
	//! The lowest row id that the attached branch does not hold as found among the rows the first such commit removed
	optional_idx refused_row;
	idx_t refused_snapshot = 0;
	bool refused_row_held = false;
	bool refused_row_updated = false;

	//! Whether a row of a commit stands ahead of the row kept so far, an earlier commit or a lower row id of the same
	static bool IsFirst(idx_t snapshot_id, idx_t row_id, idx_t kept_snapshot_id, const optional_idx &kept_row) {
		return !kept_row.IsValid() || make_pair(snapshot_id, row_id) < make_pair(kept_snapshot_id, kept_row.GetIndex());
	}
};

//! Counts the rows a commit removed from a table, refuses the pick unless the attached branch holds each as it was
class DuckLakeCherryPickCheck : public PhysicalOperator {
public:
	DuckLakeCherryPickCheck(PhysicalPlan &physical_plan, const vector<LogicalType> &types,
	                        shared_ptr<DuckLakePickedCommit> commit_p, string table_name_p, PhysicalOperator &child)
	    : PhysicalOperator(physical_plan, PhysicalOperatorType::EXTENSION, types, 1), commit(std::move(commit_p)),
	      table_name(std::move(table_name_p)) {
		children.push_back(child);
	}

	shared_ptr<DuckLakePickedCommit> commit;
	string table_name;

public:
	SourceResultType GetDataInternal(ExecutionContext &context, DataChunk &chunk,
	                                 OperatorSourceInput &input) const override {
		auto &gstate = sink_state->Cast<DuckLakeCherryPickCheckState>();
		chunk.data[0].Append(Value::BIGINT(NumericCast<int64_t>(gstate.row_count)));
		chunk.SetChildCardinality(1);
		return SourceResultType::FINISHED;
	}

	bool IsSource() const override {
		return true;
	}

	SinkResultType Sink(ExecutionContext &context, DataChunk &chunk, OperatorSinkInput &input) const override {
		auto &gstate = input.global_state.Cast<DuckLakeCherryPickCheckState>();
		gstate.row_count += chunk.size();
		// a removed row by its row id, whether the attached branch holds it and its values, whether it was updated
		auto row_ids = chunk.data[0].Values<int64_t>();
		auto held = chunk.data[1].Values<bool>();
		auto same = chunk.data[2].Values<bool>();
		auto updated = chunk.data[3].Values<bool>();
		// and the snapshot of the commit that found it
		auto snapshot_ids = chunk.data[4].Values<int64_t>();
		for (idx_t row_idx = 0; row_idx < chunk.size(); row_idx++) {
			auto row_id = NumericCast<idx_t>(row_ids[row_idx].GetValue());
			auto snapshot_id = NumericCast<idx_t>(snapshot_ids[row_idx].GetValue());
			if (DuckLakeConstants::IsTransactionLocalRowId(row_ids[row_idx].GetValue())) {
				if (DuckLakeCherryPickCheckState::IsFirst(snapshot_id, row_id, gstate.local_snapshot,
				                                          gstate.local_row)) {
					gstate.local_row = row_id;
					gstate.local_snapshot = snapshot_id;
				}
				continue;
			}
			if (held[row_idx].GetValue() && same[row_idx].GetValue()) {
				continue;
			}
			if (!DuckLakeCherryPickCheckState::IsFirst(snapshot_id, row_id, gstate.refused_snapshot,
			                                           gstate.refused_row)) {
				continue;
			}
			gstate.refused_row = row_id;
			gstate.refused_snapshot = snapshot_id;
			gstate.refused_row_held = held[row_idx].GetValue();
			gstate.refused_row_updated = updated[row_idx].GetValue();
		}
		return SinkResultType::NEED_MORE_INPUT;
	}

	SinkFinalizeType Finalize(Pipeline &pipeline, Event &event, ClientContext &context,
	                          OperatorSinkFinalizeInput &input) const override {
		auto &gstate = input.global_state.Cast<DuckLakeCherryPickCheckState>();
		// a refusal names the commit of the call that found the row
		if (gstate.local_row.IsValid()) {
			DuckLakeTransaction::ThrowCannotCherryPick(
			    commit->At(gstate.local_snapshot),
			    StringUtil::Format("row %d of table \"%s\" has a transaction local row id", gstate.local_row.GetIndex(),
			                       table_name));
		}
		if (gstate.refused_row.IsValid()) {
			DuckLakeTransaction::ThrowCannotCherryPick(
			    commit->At(gstate.refused_snapshot),
			    StringUtil::Format("it %s row %d of table \"%s\", which the attached branch %s",
			                       gstate.refused_row_updated ? "updates" : "deletes", gstate.refused_row.GetIndex(),
			                       table_name, gstate.refused_row_held ? "holds with other values" : "does not hold"));
		}
		return SinkFinalizeType::READY;
	}

	unique_ptr<GlobalSinkState> GetGlobalSinkState(ClientContext &context) const override {
		return make_uniq<DuckLakeCherryPickCheckState>();
	}

	bool IsSink() const override {
		return true;
	}

	string GetName() const override {
		return "DUCKLAKE_CHERRY_PICK_CHECK";
	}
};

//! The check of a table ahead of its writes, returns the count of the removed rows it held
class DuckLakeLogicalCherryPickCheck : public DuckLakeLogicalPickOperator {
public:
	DuckLakeLogicalCherryPickCheck(TableIndex table_index, shared_ptr<DuckLakePickedCommit> commit_p,
	                               string table_name_p)
	    : DuckLakeLogicalPickOperator(table_index, {LogicalType::BIGINT}), commit(std::move(commit_p)),
	      table_name(std::move(table_name_p)) {
	}

	shared_ptr<DuckLakePickedCommit> commit;
	string table_name;

public:
	PhysicalOperator &CreatePlan(ClientContext &context, PhysicalPlanGenerator &planner) override {
		auto &child = planner.CreatePlan(*children[0]);
		return planner.Make<DuckLakeCherryPickCheck>(types, commit, table_name, child);
	}

	string GetName() const override {
		return "DUCKLAKE_CHERRY_PICK_CHECK";
	}
};

//! Writes the new versions of the rows a picked commit updated under the row ids they have, returns their count
class DuckLakeLogicalCherryPickUpdate : public DuckLakeLogicalPickOperator {
public:
	DuckLakeLogicalCherryPickUpdate(TableIndex table_index, DuckLakeTableEntry &table)
	    : DuckLakeLogicalPickOperator(table_index, {LogicalType::BIGINT}), table(table) {
	}

	DuckLakeTableEntry &table;

public:
	PhysicalOperator &CreatePlan(ClientContext &context, PhysicalPlanGenerator &planner) override {
		// the child returns the columns of the table and the row id behind them, as the insert of an update takes them
		auto &child = planner.CreatePlan(*children[0]);
		auto &verified_plan = DuckLakeVerifyNotNull::Plan(planner, table, child);
		DuckLakeCopyInput copy_input(context, table);
		copy_input.virtual_columns = InsertVirtualColumns::WRITE_ROW_ID;
		auto &catalog = table.ParentCatalog().Cast<DuckLakeCatalog>();
		return catalog.PlanUpdateInsert(context, planner, table, verified_plan, copy_input);
	}

	string GetName() const override {
		return "DUCKLAKE_CHERRY_PICK_UPDATE";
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
		row.initial_default = column.initial_default;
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
	// this entry reads the files of the commit, so its columns and initial defaults have to be those of the commit
	auto picked_columns = transaction.GetMetadataManager().GetTableColumnRows(table_id, commit.snapshot, commit.chain);
	map<idx_t, DuckLakeColumnRow> columns;
	AddColumnRows(table.GetTableColumns(), optional_idx(), columns);
	bool same_columns = columns.size() == picked_columns.size();
	for (auto &picked : picked_columns) {
		auto column = columns.find(picked.first);
		same_columns = same_columns && column != columns.end() &&
		               column->second.name.GetIdentifierName() == picked.second.name.GetIdentifierName() &&
		               column->second.type == picked.second.type &&
		               column->second.parent_column == picked.second.parent_column &&
		               Value::NotDistinctFrom(column->second.initial_default, picked.second.initial_default);
	}
	if (!same_columns) {
		DuckLakeTransaction::ThrowCannotCherryPick(
		    commit, StringUtil::Format("the columns of table \"%s\" on the attached branch are not the columns it had "
		                               "at that snapshot",
		                               table.name.GetIdentifierName()));
	}
	return table;
}

//! A scan of the table that returns its columns when asked for them and the given virtual columns behind them
static unique_ptr<LogicalOperator> PlanScan(Binder &binder, DuckLakeTableEntry &table, TableFunction scan_function,
                                            unique_ptr<FunctionData> bind_data, bool table_columns,
                                            const vector<column_t> &virtual_columns) {
	auto &read_info = scan_function.function_info->Cast<DuckLakeFunctionInfo>();
	auto column_types = read_info.column_types;
	auto column_names = StringsToIdentifiers(read_info.column_names);
	auto scan = make_uniq<LogicalGet>(binder.GenerateTableIndex(), BoundTableFunction(std::move(scan_function)),
	                                  std::move(bind_data), std::move(column_types), std::move(column_names),
	                                  table.GetVirtualColumns());
	auto &column_ids = scan->GetMutableColumnIds();
	if (table_columns) {
		for (idx_t i = 0; i < table.GetColumns().PhysicalColumnCount(); i++) {
			column_ids.emplace_back(i);
		}
	}
	for (auto &virtual_column : virtual_columns) {
		column_ids.emplace_back(virtual_column);
	}
	return std::move(scan);
}

//! The scan function of the table and its bind data
static TableFunction BindTableScan(ClientContext &context, DuckLakeTableEntry &table,
                                   unique_ptr<FunctionData> &bind_data) {
	EntryLookupInfo lookup(CatalogType::TABLE_ENTRY, QualifiedName(table.name));
	return table.GetScanFunctionById(context, bind_data, lookup);
}

//! The scan of the rows the commits of the call inserted into the table or removed from it
static unique_ptr<LogicalOperator> ScanPickedSnapshots(ClientContext &context, Binder &binder,
                                                       DuckLakeTransaction &transaction,
                                                       const DuckLakePickedCommit &commit, DuckLakeTableEntry &table,
                                                       DuckLakeScanType scan_type, bool table_columns,
                                                       const vector<column_t> &virtual_columns) {
	unique_ptr<FunctionData> bind_data;
	auto scan_function = BindTableScan(context, table, bind_data);
	auto &read_info = scan_function.function_info->Cast<DuckLakeFunctionInfo>();
	// the first commit to the last are read over the chain of the branch, without the changes of this transaction
	read_info.scan_type = scan_type;
	read_info.snapshot = commit.Last().snapshot;
	read_info.start_snapshot = make_uniq<DuckLakeSnapshot>(commit.snapshot);
	read_info.include_local_changes = false;
	read_info.chain = make_uniq<DuckLakeBranchChain>(commit.chain);
	if (scan_type == DuckLakeScanType::SCAN_DELETIONS) {
		// a deletion scan takes no pushed filters, as the deletion feed function reads it
		scan_function.filter_pushdown = false;
	}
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
	return PlanScan(binder, table, std::move(scan_function), std::move(bind_data), table_columns, virtual_columns);
}

//! The scan of the rows the attached branch holds in the table, with the changes of this transaction
static unique_ptr<LogicalOperator> ScanAttachedRows(ClientContext &context, Binder &binder, DuckLakeTableEntry &table,
                                                    bool table_columns, const vector<column_t> &virtual_columns) {
	unique_ptr<FunctionData> bind_data;
	auto scan_function = BindTableScan(context, table, bind_data);
	return PlanScan(binder, table, std::move(scan_function), std::move(bind_data), table_columns, virtual_columns);
}

//! A comparison of two values of one type as the binder binds it, with the collation of the type
static unique_ptr<Expression> CompareValues(ClientContext &context, Binder &binder, ExpressionType comparison,
                                            unique_ptr<Expression> left, unique_ptr<Expression> right) {
	ExpressionBinder expression_binder(binder, context);
	ErrorData error;
	auto result = expression_binder.CreateBoundComparison(comparison, std::move(left), std::move(right), error);
	if (!result) {
		error.Throw(); // LCOV_EXCL_LINE: the two sides of every comparison bound here have one type
	}
	return result;
}

//! A join of two scans on their row ids, and on a comparison of their snapshots where the snapshots are given
static unique_ptr<LogicalOperator> JoinRowIds(ClientContext &context, Binder &binder, JoinType join_type,
                                              unique_ptr<LogicalOperator> left, const Expression &left_row_id,
                                              unique_ptr<LogicalOperator> right, const Expression &right_row_id,
                                              optional_ptr<const Expression> left_snapshot = nullptr,
                                              optional_ptr<const Expression> right_snapshot = nullptr,
                                              ExpressionType snapshot_comparison = ExpressionType::COMPARE_EQUAL) {
	auto condition =
	    CompareValues(context, binder, ExpressionType::COMPARE_EQUAL, left_row_id.Copy(), right_row_id.Copy());
	if (left_snapshot || right_snapshot) {
		// the snapshots of both sides or of none, one given alone fails where the other is read
		vector<unique_ptr<Expression>> conditions;
		conditions.push_back(std::move(condition));
		conditions.push_back(
		    CompareValues(context, binder, snapshot_comparison, left_snapshot->Copy(), right_snapshot->Copy()));
		condition = BoundConjunctionExpression::Create(ExpressionType::CONJUNCTION_AND, std::move(conditions));
	}
	return LogicalComparisonJoin::CreateJoin(context, join_type, JoinRefType::REGULAR, std::move(left),
	                                         std::move(right), std::move(condition));
}

//! The scan of the rows the picked commit inserted into the table or removed from it, of a range their net change
static unique_ptr<LogicalOperator> ScanPickedChanges(ClientContext &context, Binder &binder,
                                                     DuckLakeTransaction &transaction,
                                                     const DuckLakePickedCommit &commit, DuckLakeTableEntry &table,
                                                     DuckLakeScanType scan_type, bool table_columns, bool row_ids,
                                                     bool net_change, bool snapshot_ids = false) {
	vector<column_t> virtual_columns;
	if (row_ids) {
		virtual_columns.push_back(COLUMN_IDENTIFIER_ROW_ID);
	}
	if (!net_change) {
		if (snapshot_ids) {
			virtual_columns.push_back(DuckLakeMultiFileReader::COLUMN_IDENTIFIER_SNAPSHOT_ID);
		}
		return ScanPickedSnapshots(context, binder, transaction, commit, table, scan_type, table_columns,
		                           virtual_columns);
	}
	D_ASSERT(row_ids);
	// a removed row counts unless the range wrote it before, a written row unless the range removes it later
	bool removed = scan_type == DuckLakeScanType::SCAN_DELETIONS;
	virtual_columns.push_back(DuckLakeMultiFileReader::COLUMN_IDENTIFIER_SNAPSHOT_ID);
	// the scan that filters is planned first and so lists its files ahead of the scan whose rows are returned
	auto other_rows = ScanPickedSnapshots(
	    context, binder, transaction, commit, table,
	    removed ? DuckLakeScanType::SCAN_INSERTIONS : DuckLakeScanType::SCAN_DELETIONS, false, virtual_columns);
	auto other = ColumnRefs(*other_rows);
	if (removed) {
		// rows of several commits can share a row id a transaction numbered for itself, the check refuses its removal
		auto first_local_row_id = make_uniq<BoundConstantExpression>(
		    Value::BIGINT(NumericCast<int64_t>(DuckLakeConstants::TRANSACTION_LOCAL_ROW_ID_START)));
		auto filter = make_uniq<LogicalFilter>(CompareValues(context, binder, ExpressionType::COMPARE_LESSTHAN,
		                                                     other[0]->Copy(), std::move(first_local_row_id)));
		filter->children.push_back(std::move(other_rows));
		other_rows = std::move(filter);
	}
	auto rows =
	    ScanPickedSnapshots(context, binder, transaction, commit, table, scan_type, table_columns, virtual_columns);
	auto row = ColumnRefs(*rows);
	auto &row_id = *row[row.size() - 2];
	auto &snapshot_id = *row.back();
	auto net_rows = JoinRowIds(context, binder, JoinType::ANTI, std::move(rows), row_id, std::move(other_rows),
	                           *other[0], &snapshot_id, other[1].get(),
	                           removed ? ExpressionType::COMPARE_GREATERTHAN : ExpressionType::COMPARE_LESSTHAN);
	if (!snapshot_ids) {
		row.pop_back();
	}
	auto result = make_uniq<LogicalProjection>(binder.GenerateTableIndex(), std::move(row));
	result->children.push_back(std::move(net_rows));
	return std::move(result);
}

static unique_ptr<Expression> IsNotNull(unique_ptr<Expression> child) {
	auto result = make_uniq<BoundOperatorExpression>(ExpressionType::OPERATOR_IS_NOT_NULL, LogicalType::BOOLEAN);
	result->GetChildrenMutable().push_back(std::move(child));
	return std::move(result);
}

//! The check that the attached branch holds every row the commit removed from the table with the values it found
static unique_ptr<LogicalOperator> PlanPickedCheck(ClientContext &context, Binder &binder,
                                                   DuckLakeTransaction &transaction,
                                                   const shared_ptr<DuckLakePickedCommit> &commit,
                                                   DuckLakeTableEntry &table, bool table_inserted_into) {
	auto column_count = table.GetColumns().PhysicalColumnCount();
	// a removed row of a range comes with the snapshot of the commit that found it
	bool range = !commit->range.empty();
	auto removed_rows =
	    ScanPickedChanges(context, binder, transaction, *commit, table, DuckLakeScanType::SCAN_DELETIONS, true, true,
	                      range && table_inserted_into, range);
	auto removed = ColumnRefs(*removed_rows);
	auto attached_rows = ScanAttachedRows(context, binder, table, true, {COLUMN_IDENTIFIER_ROW_ID});
	auto attached = ColumnRefs(*attached_rows);
	auto rows = JoinRowIds(context, binder, JoinType::LEFT, std::move(removed_rows), *removed[column_count],
	                       std::move(attached_rows), *attached[column_count]);
	// a removed row that its commit wrote again under its row id is a row that commit updated
	unique_ptr<Expression> updated = make_uniq<BoundConstantExpression>(Value::BOOLEAN(false));
	if (table_inserted_into) {
		auto written_rows = ScanPickedChanges(context, binder, transaction, *commit, table,
		                                      DuckLakeScanType::SCAN_INSERTIONS, false, true, false, range);
		auto written = ColumnRefs(*written_rows);
		rows = JoinRowIds(context, binder, JoinType::LEFT, std::move(rows), *removed[column_count],
		                  std::move(written_rows), *written[0], range ? removed[column_count + 1].get() : nullptr,
		                  range ? written[1].get() : nullptr);
		updated = IsNotNull(std::move(written[0]));
	}
	vector<unique_ptr<Expression>> same_values;
	for (idx_t i = 0; i < column_count; i++) {
		same_values.push_back(CompareValues(context, binder, ExpressionType::COMPARE_NOT_DISTINCT_FROM,
		                                    std::move(attached[i]), std::move(removed[i])));
	}
	vector<unique_ptr<Expression>> verdict;
	verdict.push_back(std::move(removed[column_count]));
	verdict.push_back(IsNotNull(std::move(attached[column_count])));
	verdict.push_back(BoundConjunctionExpression::Create(ExpressionType::CONJUNCTION_AND, std::move(same_values)));
	verdict.push_back(std::move(updated));
	if (range) {
		verdict.push_back(std::move(removed[column_count + 1]));
	} else {
		verdict.push_back(
		    make_uniq<BoundConstantExpression>(Value::BIGINT(NumericCast<int64_t>(commit->snapshot.snapshot_id))));
	}
	auto verdicts = make_uniq<LogicalProjection>(binder.GenerateTableIndex(), std::move(verdict));
	verdicts->children.push_back(std::move(rows));
	auto check =
	    make_uniq<DuckLakeLogicalCherryPickCheck>(binder.GenerateTableIndex(), commit, table.name.GetIdentifierName());
	check->SetChild(std::move(verdicts));
	return std::move(check);
}

//! The delete of the rows the commit removed from the table, deleted rows and old versions of updated rows alike
static unique_ptr<LogicalOperator> PlanPickedDelete(ClientContext &context, Binder &binder,
                                                    DuckLakeTransaction &transaction,
                                                    const DuckLakePickedCommit &commit, DuckLakeTableEntry &table,
                                                    bool table_inserted_into) {
	auto attached_rows = ScanAttachedRows(context, binder, table, false, table.GetRowIdColumns());
	auto removed_rows = ScanPickedChanges(context, binder, transaction, commit, table, DuckLakeScanType::SCAN_DELETIONS,
	                                      false, true, !commit.range.empty() && table_inserted_into);
	auto del = make_uniq<LogicalDelete>(table, binder.GenerateTableIndex());
	// the row id and the place of a row in its file, as the delete of the table takes them
	del->expressions = ColumnRefs(*attached_rows);
	auto removed = ColumnRefs(*removed_rows);
	del->children.push_back(JoinRowIds(context, binder, JoinType::SEMI, std::move(attached_rows), *del->expressions[0],
	                                   std::move(removed_rows), *removed[0]));
	return std::move(del);
}

//! The new versions of the rows the commit updated or the rows it inserted, with their row ids where asked for
static unique_ptr<LogicalOperator> ScanWrittenRows(ClientContext &context, Binder &binder,
                                                   DuckLakeTransaction &transaction, const DuckLakePickedCommit &commit,
                                                   DuckLakeTableEntry &table, bool updated_rows, bool row_ids) {
	// the commit wrote rows of the table and removed rows of it, the scans of a range return its net change
	bool net_change = !commit.range.empty();
	auto written_rows = ScanPickedChanges(context, binder, transaction, commit, table,
	                                      DuckLakeScanType::SCAN_INSERTIONS, true, true, net_change);
	auto written = ColumnRefs(*written_rows);
	auto removed_rows = ScanPickedChanges(context, binder, transaction, commit, table, DuckLakeScanType::SCAN_DELETIONS,
	                                      false, true, net_change);
	auto removed = ColumnRefs(*removed_rows);
	// a row is updated by the commit when its row id stands among the rows it removed as well
	auto rows = JoinRowIds(context, binder, updated_rows ? JoinType::SEMI : JoinType::ANTI, std::move(written_rows),
	                       *written.back(), std::move(removed_rows), *removed[0]);
	if (!row_ids) {
		written.pop_back();
	}
	auto result = make_uniq<LogicalProjection>(binder.GenerateTableIndex(), std::move(written));
	result->children.push_back(std::move(rows));
	return std::move(result);
}

//! The rows in the order of the row ids in their last column, without that column
static unique_ptr<LogicalOperator> SortByRowId(Binder &binder, unique_ptr<LogicalOperator> rows) {
	auto columns = ColumnRefs(*rows);
	vector<BoundOrderByNode> orders;
	orders.emplace_back(OrderType::ASCENDING, OrderByNullType::NULLS_LAST, std::move(columns.back()));
	columns.pop_back();
	auto sorted_rows = make_uniq<LogicalOrder>(std::move(orders));
	sorted_rows->children.push_back(std::move(rows));
	auto result = make_uniq<LogicalProjection>(binder.GenerateTableIndex(), std::move(columns));
	result->children.push_back(std::move(sorted_rows));
	return std::move(result);
}

//! The row a step of a table returns, the count of the step stands in its column
static unique_ptr<LogicalOperator> PlanStepResult(Binder &binder, DuckLakeTableEntry &table,
                                                  unique_ptr<LogicalOperator> step, idx_t count_column) {
	auto count = ColumnRefs(*step);
	vector<unique_ptr<Expression>> row;
	row.push_back(make_uniq<BoundConstantExpression>(Value(table.schema.GetSchemaName())));
	row.push_back(make_uniq<BoundConstantExpression>(Value(table.name.GetIdentifierName())));
	for (idx_t column = ROWS_INSERTED_COLUMN; column < CherryPickStepTypes().size(); column++) {
		if (column == count_column) {
			row.push_back(std::move(count[0]));
		} else {
			row.push_back(make_uniq<BoundConstantExpression>(Value::BIGINT(0)));
		}
	}
	auto result = make_uniq<LogicalProjection>(binder.GenerateTableIndex(), std::move(row));
	result->children.push_back(std::move(step));
	return std::move(result);
}

//! The steps that write the changes of the picked commit to a table, in the order they run in
static void PlanPickedTable(ClientContext &context, Binder &binder, DuckLakeTransaction &transaction,
                            const shared_ptr<DuckLakePickedCommit> &commit, DuckLakeTableEntry &table,
                            bool table_inserted_into, bool inserts_inlined, bool table_deleted_from,
                            vector<unique_ptr<LogicalOperator>> &steps) {
	if (table_deleted_from) {
		steps.push_back(PlanStepResult(
		    binder, table, PlanPickedCheck(context, binder, transaction, commit, table, table_inserted_into),
		    ROWS_CHECKED_COLUMN));
		// one delete per table, a second one would replace the delete files of the first
		steps.push_back(PlanStepResult(
		    binder, table, PlanPickedDelete(context, binder, transaction, *commit, table, table_inserted_into),
		    ROWS_DELETED_COLUMN));
	}
	if (table_deleted_from && table_inserted_into) {
		// the new versions follow the delete, which must not read them under the row ids it deletes
		auto update = make_uniq<DuckLakeLogicalCherryPickUpdate>(binder.GenerateTableIndex(), table);
		update->SetChild(ScanWrittenRows(context, binder, transaction, *commit, table, true, true));
		steps.push_back(PlanStepResult(binder, table, std::move(update), ROWS_UPDATED_COLUMN));
	}
	if (table_inserted_into) {
		// the rows the commit inserted get new row ids through the insert of the attached branch
		auto insert = make_uniq<LogicalInsert>(table, binder.GenerateTableIndex());
		auto rows = table_deleted_from
		                ? ScanWrittenRows(context, binder, transaction, *commit, table, false, inserts_inlined)
		                : ScanPickedChanges(context, binder, transaction, *commit, table,
		                                    DuckLakeScanType::SCAN_INSERTIONS, true, inserts_inlined, false);
		// where a commit inlined its rows the new row ids follow the order of the old ones
		insert->children.push_back(inserts_inlined ? SortByRowId(binder, std::move(rows)) : std::move(rows));
		steps.push_back(PlanStepResult(binder, table, std::move(insert), ROWS_INSERTED_COLUMN));
	}
}

//! Adds the tables a commit inserted into and deleted from, fails for a change of another kind and in a range for none
static void AddPickedTables(DuckLakeTransaction &transaction, const DuckLakePickedCommit &commit, bool range,
                            set<TableIndex> &inserted_tables, set<TableIndex> &tables_inserted_inlined,
                            set<TableIndex> &deleted_tables) {
	if (range && commit.changes_made.empty()) {
		// DuckDB 1.3 listed no change for rows it inlined, a merge lists none for the creation of a branch it copies
		DuckLakeTransaction::ThrowCannotCherryPick(commit, "its change list is empty");
	}
	string other_change;
	if (SnapshotChangeInformation::FindChangeNotPicked(commit.changes_made, true, other_change)) {
		DuckLakeTransaction::ThrowCannotCherryPick(
		    commit, StringUtil::Format("it holds the change %s, only inserts, updates and deletes of rows are picked",
		                               other_change));
	}
	if (transaction.GetMetadataManager().CommitsEachStatement() &&
	    SnapshotChangeInformation::FindChangeNotPicked(commit.changes_made, false, other_change)) {
		// a flush of the branch between two reads of the call moves the inlined rows of the commit
		DuckLakeTransaction::ThrowCannotCherryPick(
		    commit, StringUtil::Format("it holds the change %s, a commit with inlined rows is not picked on this "
		                               "metadata catalog yet",
		                               other_change));
	}
	auto changes = SnapshotChangeInformation::ParseChangesMade(commit.changes_made);
	// a commit writes and removes rows of a table in data files, inlined or both
	inserted_tables.insert(changes.inserted_tables.begin(), changes.inserted_tables.end());
	inserted_tables.insert(changes.tables_inserted_inlined.begin(), changes.tables_inserted_inlined.end());
	tables_inserted_inlined.insert(changes.tables_inserted_inlined.begin(), changes.tables_inserted_inlined.end());
	deleted_tables.insert(changes.tables_deleted_from.begin(), changes.tables_deleted_from.end());
	deleted_tables.insert(changes.tables_deleted_inlined.begin(), changes.tables_deleted_inlined.end());
}

//! Reads the bound commit, with an end its range, and plans the steps that write the changes, fails unless it is picked
static unique_ptr<LogicalOperator> PlanPickedCommit(ClientContext &context, Binder &binder,
                                                    DuckLakeTransaction &transaction,
                                                    const shared_ptr<DuckLakePickedCommit> &commit,
                                                    optional_idx end_snapshot_id) {
	transaction.ReadPickedCommit(*commit, end_snapshot_id);
	// the tables of a range are those of its commits, in the order of their ids
	set<TableIndex> inserted_tables;
	set<TableIndex> tables_inserted_inlined;
	set<TableIndex> deleted_tables;
	AddPickedTables(transaction, *commit, !commit->range.empty(), inserted_tables, tables_inserted_inlined,
	                deleted_tables);
	for (auto &later : commit->range) {
		AddPickedTables(transaction, later, true, inserted_tables, tables_inserted_inlined, deleted_tables);
	}
	auto tables = inserted_tables;
	tables.insert(deleted_tables.begin(), deleted_tables.end());
	if (tables.empty()) {
		ThrowChangedNoRows(*commit);
	}
	// the steps of a table run one after the other, as the members of an ordered union
	vector<unique_ptr<LogicalOperator>> steps;
	for (auto &table_id : tables) {
		auto &table = GetPickedTable(transaction, *commit, table_id);
		PlanPickedTable(context, binder, transaction, commit, table, inserted_tables.count(table_id) > 0,
		                tables_inserted_inlined.count(table_id) > 0, deleted_tables.count(table_id) > 0, steps);
	}
	return binder.UnionOperators(std::move(steps), CherryPickStepTypes().size());
}

static unique_ptr<LogicalOperator> CherryPickBind(ClientContext &context, TableFunctionBindInput &input,
                                                  TableIndex bind_index, vector<Identifier> &return_names) {
	auto &catalog = DuckLakeTableFunctionUtil::GetBranchCatalog(
	    context, input, DatabaseModificationType::INSERT_DATA | DatabaseModificationType::DELETE_DATA);
	auto &transaction = DuckLakeTransaction::Get(context, catalog);
	if (transaction.GetMetadataManager().MetadataCatalogIsReadCommitted()) {
		// a file listing of the commit is several statements there, each reads the rows of its own moment
		throw NotImplementedException("A DuckLake whose metadata catalog reads at READ COMMITTED does not support "
		                              "cherry picking yet: attach it with a METADATA_CATALOG of its own and no "
		                              "META_ISOLATION_LEVEL to cherry pick");
	}
	auto branch_name = DuckLakeTableFunctionUtil::NameFromInput(input.inputs[1], "Branch");
	DuckLakeTableFunctionUtil::VerifySnapshotIdentifier(input.inputs[2]);
	auto snapshot_id = input.inputs[2].DefaultCastAs(LogicalType::UBIGINT).GetValue<idx_t>();
	auto end_snapshot_id = DuckLakeTableFunctionUtil::GetSnapshotIdOption(input, "end_snapshot");
	if (end_snapshot_id.IsValid() && end_snapshot_id.GetIndex() < snapshot_id) {
		throw BinderException("The end_snapshot option must not be less than snapshot_id.");
	}
	auto commit = transaction.BindPickedCommit(branch_name, snapshot_id);
	unique_ptr<LogicalOperator> child;
	try {
		child = PlanPickedCommit(context, *input.binder, transaction, commit, end_snapshot_id);
	} catch (InvalidInputException &) {
		// a refusal rests on rows read behind the listing, a drop, a reset, a merge or an expiry since is told first
		transaction.CheckPickedSource(*commit);
		throw;
	}
	return_names = {"schema_name", "table_name", "rows_inserted", "rows_updated", "rows_deleted"};
	auto pick = make_uniq<DuckLakeLogicalCherryPick>(bind_index, catalog, std::move(commit));
	pick->SetChild(std::move(child));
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
	GetSignature().WithTypedKwargs("options",
	                               [&](TypedKwargs &options) { options.Add("end_snapshot", LogicalType::BIGINT); });
}

} // namespace duckdb
