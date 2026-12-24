#include "functions/ducklake_table_functions.hpp"
#include "common/ducklake_util.hpp"
#include "duckdb/catalog/catalog.hpp"
#include "storage/ducklake_transaction.hpp"
#include "storage/ducklake_catalog.hpp"
#include "storage/ducklake_table_entry.hpp"
#include "storage/ducklake_schema_entry.hpp"

namespace duckdb {

static void ValidateCanEnableInlining(const DuckLakeCatalog &catalog, DuckLakeTableEntry &table) {
	DuckLakeUtil::ValidateCanEnableInlining(table.GetColumns(), catalog, table.name);
}

static void ValidateTablesWithoutOverride(const DuckLakeCatalog &catalog,
                                          const vector<reference<DuckLakeTableEntry>> &tables, bool global_scope) {
	for (auto &table_ref : tables) {
		auto &table = table_ref.get();
		SchemaIndex override_scope_id;
		if (global_scope) {
			override_scope_id = table.GetSchemaId();
		}
		string override_val;
		DuckLakeOptionScope scope(override_scope_id, table.GetTableId(), &table.GetTableOptions());
		if (catalog.TryGetScopedConfigOption("data_inlining_row_limit", override_val, scope) &&
		    std::stoull(override_val) == 0) {
			continue;
		}
		ValidateCanEnableInlining(catalog, table);
	}
}

static void ValidateNoReservedInliningColumns(ClientContext &context, DuckLakeCatalog &catalog,
                                              optional_ptr<DuckLakeSchemaEntry> schema,
                                              optional_ptr<DuckLakeTableEntry> table) {
	if (table) {
		ValidateCanEnableInlining(catalog, *table);
	} else if (schema) {
		ValidateTablesWithoutOverride(catalog, DuckLakeBaseMetadataFunction::GetTablesInSchema(context, *schema),
		                              false);
	} else {
		ValidateTablesWithoutOverride(catalog, DuckLakeBaseMetadataFunction::GetTablesInScope(context, catalog, "", ""),
		                              true);
	}
}

//! The data path of an attached DuckLake does not change, so only the path it is attached with can be stored
static string ValidateDataPath(DuckLakeCatalog &catalog, const string &value) {
	if (catalog.IsREST()) {
		throw NotImplementedException("DuckLake REST catalogs do not support changing the data path: change it on the "
		                              "DuckLake that the server serves");
	}
	auto &separator = catalog.Separator();
	auto attached_path = DuckLakeMetadataManager::StorePath(catalog.DataPath(), separator);
	auto data_path = DuckLakeMetadataManager::StorePath(DuckLakeUtil::NormalizeDataPath(value, separator), separator);
	if (data_path != attached_path) {
		throw InvalidInputException(
		    "The data_path option can only be set to the data path that the DuckLake is attached with, \"%s\", got "
		    "\"%s\".\nTo change it, detach the DuckLake in every client, move the data files, attach the DuckLake with "
		    "the new DATA_PATH and OVERRIDE_DATA_PATH set to True, and then set the option. Files that were added from "
		    "outside the folder of their table keep their path and have to stay in place.",
		    attached_path, value);
	}
	return data_path;
}

struct DuckLakeSetOptionData : public TableFunctionData {
	DuckLakeSetOptionData(DuckLakeCatalog &catalog, DuckLakeConfigOption option_p)
	    : catalog(catalog), option(std::move(option_p)) {
	}

	DuckLakeCatalog &catalog;
	DuckLakeConfigOption option;
};

static unique_ptr<FunctionData> DuckLakeSetOptionBind(ClientContext &context, TableFunctionBindInput &input,
                                                      vector<LogicalType> &return_types, vector<Identifier> &names) {
	auto &catalog = DuckLakeBaseMetadataFunction::GetCatalog(context, input);
	DuckLakeTableFunctionUtil::RegisterCatalogWrite(context, input, catalog, DatabaseModificationType::ALTER_TABLE);
	DuckLakeConfigOption config_option;
	auto &option = config_option.option.key;
	auto &value = config_option.option.value;

	if (input.inputs[1].IsNull()) {
		throw BinderException("Option name cannot be NULL");
	}
	option = StringUtil::Lower(StringValue::Get(input.inputs[1]));
	auto &val = input.inputs[2];

	value = DuckLakeUtil::ParseConfigOptionValue(context, option, val);
	auto schema = DuckLakeTableFunctionUtil::GetStringOption(input, "schema");
	auto table = DuckLakeTableFunctionUtil::GetStringOption(input, "table_name");
	DuckLakeUtil::ValidateConfigOptionScope(option, !schema.empty(), !table.empty());

	optional_ptr<DuckLakeTableEntry> table_entry;
	optional_ptr<DuckLakeSchemaEntry> schema_entry;
	if (!table.empty()) {
		table_entry = DuckLakeBaseMetadataFunction::GetTableEntry(context, catalog, schema, table);
	} else if (!schema.empty()) {
		schema_entry = catalog.ResolveSchema(context, schema).Cast<DuckLakeSchemaEntry>();
	}
	if (option == "data_inlining_row_limit" && std::stoull(value) > 0) {
		ValidateNoReservedInliningColumns(context, catalog, schema_entry, table_entry);
	}
	if (option == "data_path") {
		value = ValidateDataPath(catalog, value);
	}
	if (table_entry) {
		config_option.table_id = table_entry->GetTableId();
		if (IsTransactionLocal(config_option.table_id)) {
			throw NotImplementedException("Settings cannot be set for transaction-local tables");
		}
		if (option == "skip_stats_columns") {
			value = DuckLakeTableEntry::ResolveSkippedStatsColumns(*table_entry, val);
		}
	} else if (schema_entry) {
		config_option.schema_id = schema_entry->GetSchemaId();
		if (config_option.schema_id.IsTransactionLocal()) {
			throw NotImplementedException("Settings cannot be set for transaction-local schemas");
		}
	}

	DuckLakeTableFunctionUtil::SuccessReturnType(return_types, names);
	return make_uniq<DuckLakeSetOptionData>(catalog, std::move(config_option));
}

void DuckLakeSetOptionExecute(ClientContext &context, TableFunctionInput &data_p, DataChunk &output) {
	auto &bind_data = data_p.bind_data->Cast<DuckLakeSetOptionData>();
	auto &transaction = DuckLakeTransaction::Get(context, bind_data.catalog);
	transaction.SetConfigOption(bind_data.option);
}

DuckLakeSetOptionFunction::DuckLakeSetOptionFunction()
    : TableFunction("ducklake_set_option",
                    FunctionSignature()
                        .AddPositionalOnly("catalog", LogicalType::VARCHAR)
                        .AddPositionalOnly("option", LogicalType::VARCHAR)
                        .AddPositionalOnly("value", LogicalType::ANY),
                    DuckLakeSetOptionExecute, DuckLakeSetOptionBind) {
	GetSignature().WithTypedKwargs("options", [&](TypedKwargs &options) {
		options.Add("table_name", LogicalType::VARCHAR).Add("schema", LogicalType::VARCHAR);
	});
}

} // namespace duckdb
