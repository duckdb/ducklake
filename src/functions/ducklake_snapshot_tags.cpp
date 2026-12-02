#include "functions/ducklake_table_functions.hpp"
#include "storage/ducklake_catalog.hpp"
#include "storage/ducklake_transaction.hpp"
#include "common/ducklake_version.hpp"

namespace duckdb {

struct DuckLakeSnapshotTagData : public TableFunctionData {
	DuckLakeSnapshotTagData(DuckLakeCatalog &catalog, string name) : catalog(catalog), name(std::move(name)) {
	}

	DuckLakeCatalog &catalog;
	string name;
	//! The tagged snapshot of ducklake_create_tag and ducklake_replace_tag
	idx_t snapshot_id = DConstants::INVALID_INDEX;
	//! The snapshot that ducklake_replace_tag expects the tag to name
	optional_idx expected_snapshot_id;
	//! The expiry time of ducklake_create_tag and ducklake_set_tag_expiry, NULL when the tag does not expire
	Value expires_at = Value(LogicalType::TIMESTAMP_TZ);
};

static DuckLakeCatalog &GetTagCatalog(ClientContext &context, TableFunctionBindInput &input,
                                      DatabaseModificationType modification) {
	auto &catalog = DuckLakeBaseMetadataFunction::GetCatalog(context, input);
	if (!catalog.SupportsSnapshotTags()) {
		ThrowUnsupportedByVersion(catalog.GetDuckLakeVersion(), "snapshot tags");
	}
	DuckLakeTableFunctionUtil::RegisterCatalogWrite(context, input, catalog, modification);
	if (catalog.OnBranch()) {
		catalog.ThrowUnsupportedOnBranch("snapshot tags");
	}
	return catalog;
}

static unique_ptr<FunctionData> CreateTagBind(ClientContext &context, TableFunctionBindInput &input,
                                              vector<LogicalType> &return_types, vector<Identifier> &names) {
	auto &catalog = GetTagCatalog(context, input, DatabaseModificationType::CREATE_CATALOG_ENTRY);
	auto result =
	    make_uniq<DuckLakeSnapshotTagData>(catalog, DuckLakeTableFunctionUtil::NameFromInput(input.inputs[1], "Tag"));
	DuckLakeTableFunctionUtil::RefuseSnapshotIdName(input.inputs[1], "snapshot tag");
	DuckLakeTableFunctionUtil::SuccessReturnType(return_types, names);
	result->snapshot_id =
	    DuckLakeTableFunctionUtil::SnapshotFromOptions(context, input, catalog, "ducklake_create_tag");
	DuckLakeTableFunctionUtil::TryGetTimestampOption(input, "expires_at", result->expires_at);
	return std::move(result);
}

static void CreateTagExecute(ClientContext &context, TableFunctionInput &data_p, DataChunk &output) {
	auto &data = data_p.bind_data->Cast<DuckLakeSnapshotTagData>();
	auto &transaction = DuckLakeTransaction::Get(context, data.catalog);
	transaction.CreateSnapshotTag(data.name, data.snapshot_id, data.expires_at);
}

static unique_ptr<FunctionData> ReplaceTagBind(ClientContext &context, TableFunctionBindInput &input,
                                               vector<LogicalType> &return_types, vector<Identifier> &names) {
	auto &catalog = GetTagCatalog(
	    context, input, DatabaseModificationType::DROP_CATALOG_ENTRY | DatabaseModificationType::CREATE_CATALOG_ENTRY);
	auto result =
	    make_uniq<DuckLakeSnapshotTagData>(catalog, DuckLakeTableFunctionUtil::NameFromInput(input.inputs[1], "Tag"));
	DuckLakeTableFunctionUtil::SuccessReturnType(return_types, names);
	result->snapshot_id =
	    DuckLakeTableFunctionUtil::SnapshotFromOptions(context, input, catalog, "ducklake_replace_tag");
	Value expected;
	if (DuckLakeTableFunctionUtil::TryGetNonNullOption(input, "expected_snapshot", "integer", expected)) {
		result->expected_snapshot_id = expected.DefaultCastAs(LogicalType::UBIGINT).GetValue<idx_t>();
	}
	return std::move(result);
}

static void ReplaceTagExecute(ClientContext &context, TableFunctionInput &data_p, DataChunk &output) {
	auto &data = data_p.bind_data->Cast<DuckLakeSnapshotTagData>();
	auto &transaction = DuckLakeTransaction::Get(context, data.catalog);
	transaction.ReplaceSnapshotTag(data.name, data.snapshot_id, data.expected_snapshot_id);
}

static unique_ptr<FunctionData> DropTagBind(ClientContext &context, TableFunctionBindInput &input,
                                            vector<LogicalType> &return_types, vector<Identifier> &names) {
	auto &catalog = GetTagCatalog(context, input, DatabaseModificationType::DROP_CATALOG_ENTRY);
	auto result =
	    make_uniq<DuckLakeSnapshotTagData>(catalog, DuckLakeTableFunctionUtil::NameFromInput(input.inputs[1], "Tag"));
	DuckLakeTableFunctionUtil::SuccessReturnType(return_types, names);
	// the commit conflicts with tag changes after the snapshot the drop was validated against
	DuckLakeTransaction::Get(context, catalog).GetSnapshot();
	return std::move(result);
}

static void DropTagExecute(ClientContext &context, TableFunctionInput &data_p, DataChunk &output) {
	auto &data = data_p.bind_data->Cast<DuckLakeSnapshotTagData>();
	auto &transaction = DuckLakeTransaction::Get(context, data.catalog);
	transaction.DropSnapshotTag(data.name);
}

static unique_ptr<FunctionData> SetTagExpiryBind(ClientContext &context, TableFunctionBindInput &input,
                                                 vector<LogicalType> &return_types, vector<Identifier> &names) {
	auto &catalog = GetTagCatalog(
	    context, input, DatabaseModificationType::DROP_CATALOG_ENTRY | DatabaseModificationType::CREATE_CATALOG_ENTRY);
	auto result =
	    make_uniq<DuckLakeSnapshotTagData>(catalog, DuckLakeTableFunctionUtil::NameFromInput(input.inputs[1], "Tag"));
	DuckLakeTableFunctionUtil::SuccessReturnType(return_types, names);
	if (!input.inputs[2].IsNull()) {
		DuckLakeTableFunctionUtil::CheckTimestampOption("expires_at", input.inputs[2]);
		result->expires_at = input.inputs[2];
	}
	// the commit conflicts with tag changes after the snapshot the change was validated against
	DuckLakeTransaction::Get(context, catalog).GetSnapshot();
	return std::move(result);
}

static void SetTagExpiryExecute(ClientContext &context, TableFunctionInput &data_p, DataChunk &output) {
	auto &data = data_p.bind_data->Cast<DuckLakeSnapshotTagData>();
	auto &transaction = DuckLakeTransaction::Get(context, data.catalog);
	transaction.SetSnapshotTagExpiry(data.name, data.expires_at);
}

static unique_ptr<FunctionData> TagsBind(ClientContext &context, TableFunctionBindInput &input,
                                         vector<LogicalType> &return_types, vector<Identifier> &names) {
	auto &catalog = DuckLakeBaseMetadataFunction::GetCatalog(context, input);
	auto result = make_uniq<MetadataBindData>();
	names.emplace_back("tag_name");
	return_types.emplace_back(LogicalType::VARCHAR);
	names.emplace_back("snapshot_id");
	return_types.emplace_back(LogicalType::BIGINT);
	names.emplace_back("snapshot_time");
	return_types.emplace_back(LogicalType::TIMESTAMP_TZ);
	names.emplace_back("created_snapshot_id");
	return_types.emplace_back(LogicalType::BIGINT);
	names.emplace_back("expires_at");
	return_types.emplace_back(LogicalType::TIMESTAMP_TZ);
	if (!catalog.SupportsSnapshotTags()) {
		return std::move(result);
	}
	auto &transaction = DuckLakeTransaction::Get(context, catalog);
	if (catalog.OnBranch()) {
		// the tags are the view of the attached branch, the head read fails once that branch is dropped
		transaction.GetNewestVisibleSnapshotId();
	}
	for (auto &tag : transaction.GetSnapshotTags()) {
		vector<Value> row;
		row.emplace_back(tag.name);
		row.push_back(Value::BIGINT(NumericCast<int64_t>(tag.snapshot_id)));
		row.push_back(tag.snapshot_time);
		if (tag.created_snapshot_id.IsValid()) {
			row.push_back(Value::BIGINT(NumericCast<int64_t>(tag.created_snapshot_id.GetIndex())));
		} else {
			row.emplace_back(LogicalType::BIGINT);
		}
		row.push_back(tag.expires_at);
		result->rows.push_back(std::move(row));
	}
	return std::move(result);
}

DuckLakeCreateTagFunction::DuckLakeCreateTagFunction()
    : TableFunction("ducklake_create_tag",
                    FunctionSignature()
                        .AddPositionalOnly("catalog", LogicalType::VARCHAR)
                        .AddPositionalOnly("tag_name", LogicalType::VARCHAR),
                    CreateTagExecute, CreateTagBind) {
	GetSignature().WithTypedKwargs("options", [&](TypedKwargs &options) {
		options.Add("version", LogicalType::BIGINT)
		    .Add("timestamp", LogicalType::TIMESTAMP_TZ)
		    .Add("expires_at", LogicalType::TIMESTAMP_TZ);
	});
}

DuckLakeReplaceTagFunction::DuckLakeReplaceTagFunction()
    : TableFunction("ducklake_replace_tag",
                    FunctionSignature()
                        .AddPositionalOnly("catalog", LogicalType::VARCHAR)
                        .AddPositionalOnly("tag_name", LogicalType::VARCHAR),
                    ReplaceTagExecute, ReplaceTagBind) {
	GetSignature().WithTypedKwargs("options", [&](TypedKwargs &options) {
		options.Add("version", LogicalType::BIGINT)
		    .Add("timestamp", LogicalType::TIMESTAMP_TZ)
		    .Add("expected_snapshot", LogicalType::BIGINT);
	});
}

DuckLakeDropTagFunction::DuckLakeDropTagFunction()
    : TableFunction("ducklake_drop_tag",
                    FunctionSignature()
                        .AddPositionalOnly("catalog", LogicalType::VARCHAR)
                        .AddPositionalOnly("tag_name", LogicalType::VARCHAR),
                    DropTagExecute, DropTagBind) {
}

DuckLakeSetTagExpiryFunction::DuckLakeSetTagExpiryFunction()
    : TableFunction("ducklake_set_tag_expiry",
                    FunctionSignature()
                        .AddPositionalOnly("catalog", LogicalType::VARCHAR)
                        .AddPositionalOnly("tag_name", LogicalType::VARCHAR)
                        .AddPositionalOnly("expires_at", LogicalType::TIMESTAMP_TZ),
                    SetTagExpiryExecute, SetTagExpiryBind) {
}

DuckLakeTagsFunction::DuckLakeTagsFunction() : DuckLakeBaseMetadataFunction("ducklake_tags", TagsBind) {
}

} // namespace duckdb
