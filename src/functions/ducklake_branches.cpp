#include "functions/ducklake_table_functions.hpp"
#include "duckdb/planner/tableref/bound_at_clause.hpp"
#include "storage/ducklake_catalog.hpp"
#include "storage/ducklake_transaction.hpp"

namespace duckdb {

struct DuckLakeBranchData : public TableFunctionData {
	DuckLakeBranchData(DuckLakeCatalog &catalog, string name) : catalog(catalog), name(std::move(name)) {
	}

	DuckLakeCatalog &catalog;
	string name;
	//! The snapshot the new branch of ducklake_create_branch continues from
	idx_t parent_branch_snapshot = DConstants::INVALID_INDEX;
	//! The version or the timestamp of the snapshot ducklake_reset_branch goes back to
	unique_ptr<BoundAtClause> at_clause;
	//! The head that ducklake_reset_branch expects the branch to be at
	optional_idx expected_snapshot_id;
};

//! A REST catalog refuses a branch function whose change its commit does not carry
static void RefuseRemoteCatalog(ClientContext &context, DuckLakeCatalog &catalog) {
	if (DuckLakeTransaction::Get(context, catalog).GetMetadataManager().IsRemote()) {
		throw NotImplementedException("DuckLake REST catalogs do not support branches");
	}
}

//! Branches are created and dropped on an attach of main
static void RefuseBranchAttach(const DuckLakeCatalog &catalog) {
	if (catalog.OnBranch()) {
		catalog.ThrowUnsupportedOnBranch("creating or dropping branches",
		                                 "create and drop branches on an attach of main");
	}
}

static DuckLakeCatalog &GetBranchCatalog(ClientContext &context, TableFunctionBindInput &input,
                                         DatabaseModificationType modification,
                                         bool rest_commit_carries_change = false) {
	auto &catalog = DuckLakeBaseMetadataFunction::GetCatalog(context, input);
	if (!rest_commit_carries_change) {
		RefuseRemoteCatalog(context, catalog);
	}
	if (!DuckLakeTransaction::Get(context, catalog).SupportsBranches()) {
		ThrowUnsupportedByVersion(catalog.GetDuckLakeVersion(), "branches");
	}
	DuckLakeTableFunctionUtil::RegisterCatalogWrite(context, input, catalog, modification);
	return catalog;
}

static unique_ptr<FunctionData> CreateBranchBind(ClientContext &context, TableFunctionBindInput &input,
                                                 vector<LogicalType> &return_types, vector<Identifier> &names) {
	auto &catalog = GetBranchCatalog(context, input, DatabaseModificationType::CREATE_CATALOG_ENTRY, true);
	RefuseBranchAttach(catalog);
	auto result =
	    make_uniq<DuckLakeBranchData>(catalog, DuckLakeTableFunctionUtil::NameFromInput(input.inputs[1], "Branch"));
	DuckLakeTableFunctionUtil::RefuseSnapshotIdName(input.inputs[1], "branch");
	DuckLakeTableFunctionUtil::SuccessReturnType(return_types, names);
	result->parent_branch_snapshot =
	    DuckLakeTableFunctionUtil::SnapshotFromOptions(context, input, catalog, "ducklake_create_branch");
	return std::move(result);
}

static void CreateBranchExecute(ClientContext &context, TableFunctionInput &data_p, DataChunk &output) {
	auto &data = data_p.bind_data->Cast<DuckLakeBranchData>();
	auto &transaction = DuckLakeTransaction::Get(context, data.catalog);
	transaction.CreateBranch(data.name, data.parent_branch_snapshot);
}

static unique_ptr<FunctionData> DropBranchBind(ClientContext &context, TableFunctionBindInput &input,
                                               vector<LogicalType> &return_types, vector<Identifier> &names) {
	auto &catalog = GetBranchCatalog(context, input, DatabaseModificationType::DROP_CATALOG_ENTRY, true);
	RefuseBranchAttach(catalog);
	auto result =
	    make_uniq<DuckLakeBranchData>(catalog, DuckLakeTableFunctionUtil::NameFromInput(input.inputs[1], "Branch"));
	DuckLakeTableFunctionUtil::SuccessReturnType(return_types, names);
	// the commit conflicts with branch changes after the snapshot the drop was validated against
	DuckLakeTransaction::Get(context, catalog).GetSnapshot();
	return std::move(result);
}

static void DropBranchExecute(ClientContext &context, TableFunctionInput &data_p, DataChunk &output) {
	auto &data = data_p.bind_data->Cast<DuckLakeBranchData>();
	auto &transaction = DuckLakeTransaction::Get(context, data.catalog);
	transaction.DropBranch(data.name);
}

static unique_ptr<FunctionData> ResetBranchBind(ClientContext &context, TableFunctionBindInput &input,
                                                vector<LogicalType> &return_types, vector<Identifier> &names) {
	auto &catalog = DuckLakeTableFunctionUtil::GetBranchCatalog(context, input);
	DuckLakeTableFunctionUtil::RegisterCatalogWrite(context, input, catalog,
	                                                DatabaseModificationType::DROP_CATALOG_ENTRY |
	                                                    DatabaseModificationType::CREATE_CATALOG_ENTRY);
	auto result =
	    make_uniq<DuckLakeBranchData>(catalog, DuckLakeTableFunctionUtil::NameFromInput(input.inputs[1], "Branch"));
	DuckLakeTableFunctionUtil::SuccessReturnType(return_types, names);
	result->at_clause = DuckLakeTableFunctionUtil::AtClauseFromOptions(input, "ducklake_reset_branch");
	if (!result->at_clause) {
		throw BinderException("ducklake_reset_branch: specify version or timestamp");
	}
	result->expected_snapshot_id = DuckLakeTableFunctionUtil::GetSnapshotIdOption(input, "expected_snapshot");
	// the commit conflicts with branch changes after the snapshot the reset was validated against
	DuckLakeTransaction::Get(context, catalog).GetSnapshot();
	return std::move(result);
}

static void ResetBranchExecute(ClientContext &context, TableFunctionInput &data_p, DataChunk &output) {
	auto &data = data_p.bind_data->Cast<DuckLakeBranchData>();
	auto &transaction = DuckLakeTransaction::Get(context, data.catalog);
	transaction.ResetBranch(data.name, *data.at_clause, data.expected_snapshot_id);
}

static unique_ptr<FunctionData> BranchesBind(ClientContext &context, TableFunctionBindInput &input,
                                             vector<LogicalType> &return_types, vector<Identifier> &names) {
	auto &catalog = DuckLakeBaseMetadataFunction::GetCatalog(context, input);
	auto result = make_uniq<MetadataBindData>();
	names.emplace_back("branch_id");
	return_types.emplace_back(LogicalType::BIGINT);
	names.emplace_back("branch_name");
	return_types.emplace_back(LogicalType::VARCHAR);
	names.emplace_back("parent_id");
	return_types.emplace_back(LogicalType::BIGINT);
	names.emplace_back("parent_branch_snapshot");
	return_types.emplace_back(LogicalType::BIGINT);
	// a parent column lists as its row stores it, a row written by hand can hold a value below zero
	auto bigint_or_null = [](optional_idx value) {
		return value.IsValid() ? Value::BIGINT(static_cast<int64_t>(value.GetIndex())) : Value(LogicalType::BIGINT);
	};
	auto &transaction = DuckLakeTransaction::Get(context, catalog);
	for (auto &branch : transaction.GetBranches()) {
		vector<Value> row;
		if (branch.branch_id == DConstants::INVALID_INDEX) {
			// a branch this transaction creates has no id until its commit
			row.emplace_back(LogicalType::BIGINT);
		} else {
			row.push_back(Value::BIGINT(NumericCast<int64_t>(branch.branch_id)));
		}
		row.emplace_back(branch.name);
		row.push_back(bigint_or_null(branch.parent_id));
		row.push_back(bigint_or_null(branch.parent_branch_snapshot));
		result->rows.push_back(std::move(row));
	}
	return std::move(result);
}

static unique_ptr<FunctionData> SharedSnapshotBind(ClientContext &context, TableFunctionBindInput &input,
                                                   vector<LogicalType> &return_types, vector<Identifier> &names) {
	auto &catalog = DuckLakeTableFunctionUtil::GetBranchCatalog(context, input);
	auto side = DuckLakeTableFunctionUtil::BranchSideFromInput(context, catalog, input.inputs[1]);
	auto result = make_uniq<MetadataBindData>();
	names.emplace_back("branch_id");
	return_types.emplace_back(LogicalType::BIGINT);
	names.emplace_back("snapshot_id");
	return_types.emplace_back(LogicalType::BIGINT);
	vector<Value> row;
	row.push_back(Value::BIGINT(NumericCast<int64_t>(side.chain.OwnerOf(side.after_snapshot))));
	// the snapshot lists as the branch rows name it, a row written by hand can name one below zero
	row.push_back(Value::BIGINT(static_cast<int64_t>(side.after_snapshot)));
	result->rows.push_back(std::move(row));
	return std::move(result);
}

DuckLakeCreateBranchFunction::DuckLakeCreateBranchFunction()
    : TableFunction("ducklake_create_branch",
                    FunctionSignature()
                        .AddPositionalOnly("catalog", LogicalType::VARCHAR)
                        .AddPositionalOnly("branch_name", LogicalType::VARCHAR),
                    CreateBranchExecute, CreateBranchBind) {
	GetSignature().WithTypedKwargs("options", [&](TypedKwargs &options) {
		options.Add("version", LogicalType::BIGINT).Add("timestamp", LogicalType::TIMESTAMP_TZ);
	});
}

DuckLakeDropBranchFunction::DuckLakeDropBranchFunction()
    : TableFunction("ducklake_drop_branch",
                    FunctionSignature()
                        .AddPositionalOnly("catalog", LogicalType::VARCHAR)
                        .AddPositionalOnly("branch_name", LogicalType::VARCHAR),
                    DropBranchExecute, DropBranchBind) {
}

DuckLakeResetBranchFunction::DuckLakeResetBranchFunction()
    : TableFunction("ducklake_reset_branch",
                    FunctionSignature()
                        .AddPositionalOnly("catalog", LogicalType::VARCHAR)
                        .AddPositionalOnly("branch_name", LogicalType::VARCHAR),
                    ResetBranchExecute, ResetBranchBind) {
	GetSignature().WithTypedKwargs("options", [&](TypedKwargs &options) {
		options.Add("version", LogicalType::BIGINT)
		    .Add("timestamp", LogicalType::TIMESTAMP_TZ)
		    .Add("expected_snapshot", LogicalType::BIGINT);
	});
}

DuckLakeBranchesFunction::DuckLakeBranchesFunction() : DuckLakeBaseMetadataFunction("ducklake_branches", BranchesBind) {
}

DuckLakeSharedSnapshotFunction::DuckLakeSharedSnapshotFunction()
    : DuckLakeBaseMetadataFunction("ducklake_shared_snapshot", SharedSnapshotBind) {
	GetSignature().AddPositionalOnly("base_branch", LogicalType::VARCHAR);
}

} // namespace duckdb
