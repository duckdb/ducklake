#include "functions/ducklake_table_functions.hpp"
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
};

//! Branches are managed on the DuckLake that a REST server serves
static void RefuseRemoteCatalog(ClientContext &context, DuckLakeCatalog &catalog) {
	if (DuckLakeTransaction::Get(context, catalog).GetMetadataManager().IsRemote()) {
		throw NotImplementedException("DuckLake REST catalogs do not support branches");
	}
}

static unique_ptr<FunctionData> BranchesBind(ClientContext &context, TableFunctionBindInput &input,
                                             vector<LogicalType> &return_types, vector<Identifier> &names) {
	auto &catalog = DuckLakeBaseMetadataFunction::GetCatalog(context, input);
	RefuseRemoteCatalog(context, catalog);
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

DuckLakeBranchesFunction::DuckLakeBranchesFunction() : DuckLakeBaseMetadataFunction("ducklake_branches", BranchesBind) {
}

} // namespace duckdb
