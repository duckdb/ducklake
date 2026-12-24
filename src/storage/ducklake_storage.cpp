#include "duckdb.hpp"
#include "duckdb/catalog/catalog.hpp"
#include "duckdb/main/attached_database.hpp"
#include "duckdb/parser/parsed_data/attach_info.hpp"

#include "storage/ducklake_storage.hpp"
#include "functions/ducklake_table_functions.hpp"
#include "storage/ducklake_catalog.hpp"
#include "storage/ducklake_transaction_manager.hpp"
#include "storage/ducklake_secret.hpp"

namespace duckdb {

static void HandleDuckLakeOption(ClientContext &context, DuckLakeOptions &options, const string &option,
                                 const Value &value) {
	// options of a secret skip the NULL check of ATTACH
	if (value.IsNull()) {
		throw BinderException("NULL is not supported as a valid option for ATTACH option \"%s\"", option);
	}
	auto lcase = StringUtil::Lower(option);
	if (lcase == "data_path") {
		options.data_path = value.ToString();
	} else if (lcase == "override_data_path") {
		options.override_data_path = value.GetValue<bool>();
	} else if (lcase == "metadata_schema") {
		options.metadata_schema = Identifier(value.ToString());
	} else if (lcase == "metadata_catalog") {
		options.metadata_database = Identifier(value.ToString());
	} else if (lcase == "metadata_path") {
		options.metadata_path = value.ToString();
	} else if (lcase == "metadata_parameters") {
		// a MAP of parameter names keeps its values, any other value is cast as the option of a secret is
		optional<Value> cast_value;
		auto &type = value.type();
		if (type.id() != LogicalTypeId::MAP || MapType::KeyType(type).id() != LogicalTypeId::VARCHAR) {
			auto map_type = LogicalType::MAP(LogicalType::VARCHAR, LogicalType::VARCHAR);
			string error;
			try {
				cast_value = value.DefaultTryCastAs(map_type, &error);
			} catch (std::exception &ex) {
				// the cast of an unnamed STRUCT is refused when it is bound
				ErrorData cast_error(ex);
				if (cast_error.Type() != ExceptionType::MISMATCH_TYPE) {
					throw;
				}
				error = cast_error.RawMessage();
			}
			if (!cast_value) {
				throw BinderException("Failed to cast ATTACH option \"%s\" to type '%s': '%s'", option,
				                      map_type.ToString(), error);
			}
		}
		auto &children = MapValue::GetChildren(cast_value ? *cast_value : value);
		for (auto &child : children) {
			auto &key_value = StructValue::GetChildren(child);
			auto &parameter_name = StringValue::Get(key_value[0]);
			options.metadata_parameters[parameter_name] = key_value[1];
		}
	} else if (lcase == "encrypted") {
		if (value.GetValue<bool>()) {
			options.encryption = DuckLakeEncryption::ENCRYPTED;
		} else {
			options.encryption = DuckLakeEncryption::UNENCRYPTED;
		}
	} else if (lcase == "data_inlining_row_limit") {
		options.config_options["data_inlining_row_limit"] = value.DefaultCastAs(LogicalType::UBIGINT).ToString();
	} else if (lcase == "branch") {
		if (value.IsNull() || value.ToString().empty()) {
			throw InvalidInputException("BRANCH cannot be NULL or empty");
		}
		options.branch_name = value.ToString();
	} else if (lcase == "snapshot_version") {
		if (options.at_clause) {
			throw InvalidInputException("Cannot specify both VERSION and TIMESTAMP");
		}
		options.at_clause = make_uniq<BoundAtClause>(DuckLakeTableFunctionUtil::VersionAtClauseFromValue(value));
	} else if (lcase == "snapshot_time") {
		if (options.at_clause) {
			throw InvalidInputException("Cannot specify both VERSION and TIMESTAMP");
		}
		// a time without an offset is read in the time zone of the session, as in an AT clause
		options.at_clause = make_uniq<BoundAtClause>("timestamp", value.CastAs(context, LogicalType::TIMESTAMP_TZ));
	} else if (StringUtil::StartsWith(lcase, "meta_")) {
		auto parameter_name = lcase.substr(5);
		options.metadata_parameters[parameter_name] = value;
	} else if (lcase == "write_deletion_vectors") {
		options.config_options["write_deletion_vectors"] =
		    BooleanValue::Get(value.DefaultCastAs(LogicalType::BOOLEAN)) ? "true" : "false";
	} else if (lcase == "create_if_not_exists") {
		options.create_if_not_exists = BooleanValue::Get(value.DefaultCastAs(LogicalType::BOOLEAN));
	} else if (lcase == "automatic_migration") {
		options.automatic_migration = BooleanValue::Get(value.DefaultCastAs(LogicalType::BOOLEAN));
	} else if (lcase == "busy_timeout") {
		options.busy_timeout = UBigIntValue::Get(value.DefaultCastAs(LogicalType::UBIGINT));
	} else if (lcase == "ducklake_version") {
		options.ducklake_version = ParseWritableDuckLakeVersion(value.ToString(), "ducklake_version");
	} else {
		throw NotImplementedException("Unsupported option %s for DuckLake", option);
	}
}

//! ducklake:rest: connects to a DuckLake REST server, it does not start one (see ducklake_rest_serve)
static void CheckRESTPath(const DuckLakeOptions &options) {
	if (!StringUtil::StartsWith(options.metadata_path, "rest:")) {
		return;
	}
	auto url = options.metadata_path.substr(5);
	if (!StringUtil::StartsWith(url, "http://") && !StringUtil::StartsWith(url, "https://")) {
		throw InvalidInputException("ducklake:rest: requires the URL of a DuckLake REST server (http:// or https://), "
		                            "but got \"%s\". Use ducklake_rest_serve to start a server.",
		                            url);
	}
}

static unique_ptr<Catalog> DuckLakeAttach(optional_ptr<StorageExtensionInfo> storage_info, ClientContext &context,
                                          AttachedDatabase &db, const string &name, AttachInfo &info,
                                          AttachOptions &attach_options) {
	DuckLakeOptions options;
	unique_ptr<SecretEntry> secret;
	if (info.path.empty()) {
		// no path specified - load the default secret
		secret = DuckLakeSecret::GetSecret(context, DuckLakeSecret::DEFAULT_SECRET);
		if (!secret) {
			throw InvalidInputException(
			    "Default secret was not found. Either:\n"
			    "	- Specify a path to attach to directly,\n"
			    "	- Create a new (default) secret,\n"
			    "	- Or reattach using a named secret (e.g `ATTACH 'ducklake:my_named_secret' AS my_ducklake;`),\n"
			    "For more information, see https://ducklake.select/docs/stable/duckdb/usage/connecting#secrets");
		}
	} else {
		// Secret names can be quoted identifiers, so first try an exact lookup before treating path-like names as
		// paths.
		secret = DuckLakeSecret::GetSecret(context, info.path);
		if (!secret) {
			if (DuckLakeSecret::PathIsSecret(info.path)) {
				throw InvalidInputException("Secret \"%s\" was not found - if this was meant to be a path to a DuckDB "
				                            "file, use duckdb:%s instead",
				                            info.path, info.path);
			}
			// otherwise set the remainder of the path as the metadata path
			options.metadata_path = info.path;
		}
	}
	if (secret) {
		// if we have a secret - handle the options
		auto &kv_secret = secret->secret->Cast<KeyValueSecret>();
		for (auto &entry : kv_secret.secret_map) {
			HandleDuckLakeOption(context, options, entry.first.GetIdentifierName(), entry.second);
		}
	}
	options.access_mode = attach_options.access_mode;
	// the spellings of the access mode are one setting
	auto access_mode_setting = AttachOptions::OptionSetting("read_write");
	for (auto &entry : info.options) {
		options.attach_options[entry.first] = entry.second;
		if (AttachOptions::OptionSetting(entry.first) == access_mode_setting) {
			options.names_access_mode = true;
		}
	}
	options.external_resource = info.external_resource != nullptr;
	options.on_conflict = info.on_conflict;
	bool is_create_if_not_exists_set = false;
	for (auto &entry : attach_options.options) {
		options.attach_options[entry.first] = entry.second;
		if (StringUtil::Lower(entry.first) == "create_if_not_exists") {
			is_create_if_not_exists_set = true;
		}
		HandleDuckLakeOption(context, options, entry.first, entry.second);
	}
	if (options.access_mode == AccessMode::READ_ONLY && !is_create_if_not_exists_set) {
		options.create_if_not_exists = false;
	}
	options.hide_metadata_catalog = options.metadata_database.empty();
	if (options.metadata_database.empty()) {
		options.metadata_database = Identifier("__ducklake_metadata_" + name);
	}
	if (options.at_clause) {
		if (attach_options.access_mode == AccessMode::READ_WRITE) {
			throw InvalidInputException("SNAPSHOT_VERSION / SNAPSHOT_TIME can only be used in read-only mode");
		}
		attach_options.access_mode = AccessMode::READ_ONLY;
		db.SetReadOnlyDatabase();
	}
	CheckRESTPath(options);
	attach_options.options["busy_timeout"] = Value::INTEGER(options.busy_timeout);
	return make_uniq<DuckLakeCatalog>(db, std::move(options));
}

static unique_ptr<TransactionManager> DuckLakeCreateTransactionManager(optional_ptr<StorageExtensionInfo> storage_info,
                                                                       AttachedDatabase &db, Catalog &catalog) {
	auto &ducklake_catalog = catalog.Cast<DuckLakeCatalog>();
	return make_uniq<DuckLakeTransactionManager>(db, ducklake_catalog);
}

DuckLakeStorageExtension::DuckLakeStorageExtension() {
	attach = DuckLakeAttach;
	create_transaction_manager = DuckLakeCreateTransactionManager;
}

} // namespace duckdb
