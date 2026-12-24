#include "functions/ducklake_table_functions.hpp"
#include "common/ducklake_util.hpp"
#include "storage/ducklake_catalog.hpp"
#include "duckdb/main/attached_database.hpp"
#include "duckdb/main/config.hpp"
#include "duckdb/main/connection.hpp"
#include "duckdb/main/settings.hpp"
#include "duckdb/parser/qualified_name.hpp"
#include "duckdb/parser/statement/attach_statement.hpp"

namespace duckdb {

struct DuckLakeSwitchBranchData : public TableFunctionData {
	//! The ATTACH OR REPLACE that attaches the DuckLake again at the branch
	unique_ptr<AttachInfo> info;
};

//! The ATTACH OR REPLACE with the options of the attached DuckLake and another branch
static unique_ptr<AttachInfo> AttachAtBranch(ClientContext &context, const DuckLakeCatalog &catalog,
                                             const string &branch_name) {
	auto &db = catalog.GetAttached();
	auto options = catalog.GivenAttachOptions();
	options["branch"] = Value(branch_name);
	// a path that leads elsewhere by now creates no DuckLake
	options["create_if_not_exists"] = Value::BOOLEAN(false);
	// a statement that kept the attached DuckLake can have changed its default table
	if (catalog.HasDefaultTable()) {
		QualifiedName default_table(Identifier(), catalog.GetDefaultTableSchema(), catalog.GetDefaultTable());
		options["default_table"] = Value(default_table.ToString());
	}
	// an alias that was renamed keeps the metadata catalog of its first name
	Identifier metadata_catalog("__ducklake_metadata_" + db.GetName().GetIdentifierName());
	if (catalog.MetadataDatabaseName() != metadata_catalog) {
		options["metadata_catalog"] = Value(catalog.MetadataDatabaseName().GetIdentifierName());
	}
	auto info = make_uniq<AttachInfo>();
	info->name = db.GetName();
	info->on_conflict = OnCreateConflict::REPLACE_ON_CONFLICT;
	// a DuckLake that is the main database was attached without a statement
	auto &attach_path = db.GetOriginalPath();
	info->path = attach_path ? *attach_path : "ducklake:" + DBConfig::GetConfig(context).options.database_path;
	info->options.insert(options.begin(), options.end());
	return info;
}

static unique_ptr<FunctionData> SwitchBranchBind(ClientContext &context, TableFunctionBindInput &input,
                                                 vector<LogicalType> &return_types, vector<Identifier> &names) {
	auto &catalog = DuckLakeBaseMetadataFunction::GetCatalog(context, input);
	auto branch_name = DuckLakeTableFunctionUtil::NameFromInput(input.inputs[1], "Branch");
	if (catalog.AttachedToExternalResource()) {
		throw BinderException("Cannot switch the branch of DuckLake %s, it is attached to an external resource: attach "
		                      "its path under another name with METADATA_CATALOG %s and a BRANCH",
		                      catalog.GetName(), catalog.MetadataDatabaseName());
	}
	if (catalog.IsREST()) {
		throw BinderException("Cannot switch the branch of DuckLake %s, its REST server serves each branch under a "
		                      "prefix of its own: attach it again with ATTACH OR REPLACE, the URL of that prefix and "
		                      "a BRANCH",
		                      catalog.GetName());
	}
	if (catalog.CatalogSnapshot()) {
		throw BinderException("Cannot switch the branch of DuckLake %s, it is attached at a snapshot: attach it again "
		                      "with ATTACH OR REPLACE, its other options and a BRANCH",
		                      catalog.GetName());
	}
	if (!context.transaction.IsAutoCommit()) {
		throw BinderException("Cannot switch the branch of DuckLake %s inside a transaction: call "
		                      "ducklake_switch_branch outside of BEGIN and COMMIT",
		                      catalog.GetName());
	}
	auto result = make_uniq<DuckLakeSwitchBranchData>();
	result->info = AttachAtBranch(context, catalog, branch_name);
	DuckLakeTableFunctionUtil::SuccessReturnType(return_types, names);
	return std::move(result);
}

static void SwitchBranchExecute(ClientContext &context, TableFunctionInput &data_p, DataChunk &output) {
	auto &data = data_p.bind_data->Cast<DuckLakeSwitchBranchData>();
	// the transaction of the caller holds the attach that is replaced
	Connection connection(*context.db);
	DuckLakeUtil::CopyExtensionSettings(context, *connection.context);
	// the error of the ATTACH becomes the error of the call, which a global SET errors_as_json would nest
	Settings::Set<ErrorsAsJSONSetting>(*connection.context, SetScope::SESSION, Value::BOOLEAN(false));
	auto statement = make_uniq<AttachStatement>();
	statement->info = data.info->Copy();
	connection.Query(std::move(statement))->ThrowIfError();
}

DuckLakeSwitchBranchFunction::DuckLakeSwitchBranchFunction()
    : TableFunction("ducklake_switch_branch",
                    FunctionSignature()
                        .AddPositionalOnly("catalog", LogicalType::VARCHAR)
                        .AddPositionalOnly("branch_name", LogicalType::VARCHAR),
                    SwitchBranchExecute, SwitchBranchBind) {
}

} // namespace duckdb
