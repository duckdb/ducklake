#include "duckdb/main/attached_database.hpp"
#include "common/ducklake_util.hpp"
#include "duckdb/common/thread.hpp"
#include "duckdb/catalog/catalog.hpp"
#include "duckdb/common/file_system.hpp"
#include "duckdb/transaction/meta_transaction.hpp"
#include "duckdb/storage/data_table.hpp"
#include "duckdb/common/types/column/column_data_collection.hpp"
#include "duckdb/common/types/uuid.hpp"
#include "duckdb/main/connection.hpp"
#include "duckdb/main/database_manager.hpp"
#include "duckdb/main/database_path_and_type.hpp"
#include "duckdb/main/extension_helper.hpp"
#include "duckdb/storage/storage_manager.hpp"

#include "storage/ducklake_initializer.hpp"
#include "storage/ducklake_metadata_profile.hpp"
#include "storage/ducklake_catalog.hpp"
#include "rest/ducklake_rest_client.hpp"
#include "storage/ducklake_transaction.hpp"
#include "storage/ducklake_schema_entry.hpp"
#include "common/ducklake_version.hpp"
#include "storage/ducklake_metadata_manager.hpp"

namespace duckdb {

DuckLakeInitializer::DuckLakeInitializer(ClientContext &context, DuckLakeCatalog &catalog, DuckLakeOptions &options_p)
    : context(context), catalog(catalog), options(options_p) {
	InitializeDataPath();
}

string DuckLakeInitializer::GetAttachOptions() {
	vector<string> attach_options;
	const string metadata_type = catalog.MetadataType();
	// Quack does not enforce read-only attaches and newer versions reject them, the DuckLake catalog refuses writes
	bool is_quack = metadata_type == "quack" || metadata_type == "quack_scanner";
	if (options.access_mode != AccessMode::AUTOMATIC && !(is_quack && options.access_mode == AccessMode::READ_ONLY)) {
		attach_options.push_back(EnumUtil::ToString(options.access_mode));
	}
	for (auto &option : options.metadata_parameters) {
		attach_options.push_back(option.first + " " + option.second.ToSQLString());
	}
	bool user_set_type = options.metadata_parameters.find("type") != options.metadata_parameters.end();
	if (metadata_type.empty() && !user_set_type && !options.hide_metadata_catalog) {
		// open a visible metadata catalog as DuckDB explicitly so DuckDB does not warn that it is a DuckLake catalog
		attach_options.push_back("TYPE duckdb");
	}
	if (metadata_type.empty() || metadata_type == "duckdb") {
		// this is duckdb, we always do latest storage
		attach_options.push_back(StringUtil::Format("STORAGE_VERSION '%s'", "latest"));
	}
	// scope the underlying Postgres attach to the metadata schema - otherwise the postgres extension reflects
	// every schema in the database on attach, which is very slow on large or multi-tenant catalogs.
	// only done when the user explicitly set METADATA_SCHEMA - the default schema is not known until after attach.
	// an explicit META_SCHEMA (or metadata_parameters 'schema') takes precedence over this.
	bool is_postgres = metadata_type == "postgres" || metadata_type == "postgres_scanner";
	bool user_set_schema = options.metadata_parameters.find("schema") != options.metadata_parameters.end();
	if (is_postgres && !user_set_schema && !options.metadata_schema.empty()) {
		attach_options.push_back("SCHEMA " + SQLString::ToString(options.metadata_schema.GetIdentifierName()));
	}
	if (options.hide_metadata_catalog) {
		attach_options.push_back("HIDDEN true");
	}

	if (attach_options.empty()) {
		return string();
	}
	return " (" + StringUtil::Join(attach_options, ", ") + ")";
}

void DuckLakeInitializer::Initialize() {
	auto &transaction = DuckLakeTransaction::Get(context, catalog);
	if (transaction.GetMetadataManager().IsRemote()) {
		catalog.ConnectREST();
		// a remote metadata server has no metadata database to attach or migrate
		LoadExistingDuckLake(transaction);
		ResolveAttachedChain(transaction.GetMetadataManager());
		if (catalog.OnBranch()) {
			// a REST client at a branch is read only
			if (options.names_access_mode && options.access_mode == AccessMode::READ_WRITE) {
				catalog.ThrowUnsupportedOnBranch("writes through a REST catalog");
			}
			catalog.GetAttached().SetReadOnlyDatabase();
		}
		if (options.at_clause) {
			transaction.GetSnapshot();
		}
		return;
	}
	if (!options.branch_name.empty() && !StringUtil::CIEquals(options.branch_name, "main")) {
		// a type in another case would run the branch on the generic manager
		auto &metadata_type = catalog.MetadataType();
		auto manager_name = DuckLakeMetadataManager::BuiltInManagerName(metadata_type);
		if (!manager_name.empty() && manager_name != metadata_type) {
			catalog.ThrowUnsupportedOnBranch(StringUtil::Format("the metadata type \"%s\"", metadata_type),
			                                 StringUtil::Format("spell it \"%s\"", manager_name));
		}
	}
	// attach the metadata database
	AttachMetadata(transaction);

	bool has_explicit_schema = !options.metadata_schema.empty();
	if (options.metadata_schema.empty()) {
		// if the schema is not explicitly set by the user - set it to the default schema in the catalog
		options.metadata_schema = transaction.GetDefaultSchemaName();
	}
	// the metadata database would truncate a longer name, and the catalog is then not found under its name
	auto max_name_length = transaction.GetMetadataManager().MaxIdentifierLength();
	if (options.metadata_schema.GetIdentifierName().size() > max_name_length) {
		throw InvalidInputException("METADATA_SCHEMA %s is longer than the %d bytes that the metadata database "
		                            "allows for a name",
		                            options.metadata_schema, max_name_length);
	}
	// after the metadata database is attached initialize the ducklake
	// check if we are loading an existing DuckLake or creating a new one
	// directly query a known ducklake metadata table to avoid scanning all attached catalogs via duckdb_tables()
	// this prevents a corrupted ducklake catalog from blocking initialization of unrelated ducklake databases
	// FIXME: verify that all ducklake tables are in the correct format
	if (transaction.GetMetadataManager().MetadataExists()) {
		LoadExistingDuckLakeWithRetries(transaction);
	} else {
		if (options.takes_metadata_catalog && !has_explicit_schema) {
			throw InvalidInputException("No DuckLake exists in the schema %s of metadata catalog %s - name the "
			                            "METADATA_SCHEMA of the DuckLake to attach or to create",
			                            options.metadata_schema, options.metadata_database);
		}
		if (!options.create_if_not_exists) {
			throw InvalidInputException("Existing DuckLake at metadata catalog \"%s\" does not exist - and creating a "
			                            "new DuckLake is explicitly disabled",
			                            options.metadata_path);
		}
		VerifyCanChangeLayout();
		try {
			InitializeNewDuckLake(transaction, has_explicit_schema);
			transaction.MarkCatalogCreated();
		} catch (std::exception &ex) {
			// another attach may have created the same DuckLake at the same time
			ErrorData error(ex);
			RestartMetadataTransaction(transaction);
			if (!DuckLakeIsInitialized(transaction)) {
				error.Throw();
			}
			LoadExistingDuckLakeWithRetries(transaction);
		}
	}
	auto &current_metadata_manager = transaction.GetMetadataManager();
	// probe the metadata server for optional capabilities (e.g. server-side commit retries) once per attach
	current_metadata_manager.ProbeServerCapabilities();
	// an attach at a branch reads through the fork, which a cache kept from another attach does not
	if (metadata_cache_stale || !options.branch_name.empty()) {
		current_metadata_manager.ClearCache();
	}
	if (!options.branch_name.empty() && !catalog.SupportsBranching()) {
		ThrowUnsupportedByVersion(catalog.GetDuckLakeVersion(), "branches");
	}
	if (!options.branch_name.empty() && !StringUtil::CIEquals(options.branch_name, "main")) {
		ResolveAttachedChain(current_metadata_manager);
		if (!transaction.SupportsBranchWrites()) {
			// an attach that names no access mode has the mode of the process and is read only here
			if (options.names_access_mode && options.access_mode == AccessMode::READ_WRITE) {
				transaction.ThrowUnsupportedBranchWrites();
			}
			catalog.GetAttached().SetReadOnlyDatabase();
		}
	}
	if (options.at_clause) {
		// if the user specified a snapshot try to load it to trigger an error if it does not exist
		transaction.GetSnapshot();
	}
}

void DuckLakeInitializer::ResolveAttachedChain(DuckLakeMetadataManager &metadata_manager) {
	if (options.branch_name.empty() || StringUtil::CIEquals(options.branch_name, "main")) {
		return;
	}
	auto branches = metadata_manager.LoadBranches();
	auto branch = DuckLakeBranchChain::FindBranch(branches, options.branch_name);
	if (!branch) {
		throw InvalidInputException("No branch with the name \"%s\" exists", options.branch_name);
	}
	catalog.SetAttachedChain(DuckLakeBranchChain::Resolve(branches, branch->branch_id));
}

void DuckLakeInitializer::VerifyCanChangeLayout() const {
	catalog.VerifyWritable();
	if (!options.branch_name.empty() && !StringUtil::CIEquals(options.branch_name, "main")) {
		throw InvalidInputException(
		    "A BRANCH attach does not create or migrate a DuckLake - attach the catalog without BRANCH first");
	}
}

static bool PermanentLoadError(const ErrorData &error) {
	switch (error.Type()) {
	case ExceptionType::INVALID_INPUT:
	case ExceptionType::INVALID_CONFIGURATION:
	case ExceptionType::NOT_IMPLEMENTED:
	case ExceptionType::BINDER:
		return true;
	default:
		return false;
	}
}

void DuckLakeInitializer::LoadExistingDuckLakeWithRetries(DuckLakeTransaction &transaction) {
	// wait for a migration of another attach, whose errors we cannot tell from a real failure
	static constexpr idx_t MAX_WAIT_MS = 3000;
	auto retry_config = DuckLakeRetryConfig::FromContext(context);
	ErrorData first_error;
	idx_t waited_ms = 0;
	for (idx_t attempt = 0;; attempt++) {
		try {
			LoadExistingDuckLake(transaction);
			return;
		} catch (std::exception &ex) {
			ErrorData error(ex);
			// another attach migrating at the same time can make a migration fail with any error
			if (PermanentLoadError(error) && !migrating) {
				error.Throw();
			}
			if (attempt == 0) {
				first_error = error;
			}
		}
		if (waited_ms >= MAX_WAIT_MS || attempt >= retry_config.max_retry_count) {
			first_error.Throw();
		}
		auto wait_ms = retry_config.WaitMs(attempt, MAX_WAIT_MS - waited_ms);
#ifndef DUCKDB_NO_THREADS
		ThreadUtil::SleepMs(wait_ms, context.GetContext());
#endif
		waited_ms += wait_ms;
		RestartMetadataTransaction(transaction);
	}
}

void DuckLakeInitializer::RestartMetadataTransaction(DuckLakeTransaction &transaction) {
	transaction.Rollback();
	AttachMetadata(transaction);
}

bool DuckLakeInitializer::IsMetadataDatabase(const DuckLakeCatalog &catalog, AttachedDatabase &database) {
	// a database in memory has no path that tells it from the metadata database
	if (database.IsSystem() || database.GetCatalog().InMemory()) {
		return false;
	}
	// the type and the path as DuckDB compares them, it takes an empty type from the prefix of the path
	string type;
	auto entry = catalog.MetadataParameters().find("type");
	if (entry != catalog.MetadataParameters().end()) {
		type = StringUtil::Lower(entry->second.ToString());
	}
	string path = catalog.MetadataPath();
	if (type.empty()) {
		DBPathAndType::ExtractExtensionPrefix(path, type);
	}
	unordered_map<string, Value> type_option;
	if (!type.empty()) {
		type_option["type"] = Value(type);
	}
	AttachOptions attach_options(database.GetContext(), type_option, AccessMode::AUTOMATIC);
	auto &database_catalog = database.GetCatalog();
	if (!database_catalog.IsDuckCatalog()) {
		// the path of another catalog has more than one spelling, so only its type is compared
		return !database_catalog.HasConflictingAttachOptions(database_catalog.GetDBPath(), attach_options);
	}
	// DuckDB makes the path of its own file canonical when it attaches it
	bool is_duckdb = type.empty() || StringUtil::CIEquals(type, "duckdb");
	if (is_duckdb && !path.empty() && path != IN_MEMORY_PATH) {
		path = FileSystem::Get(database).CanonicalizePath(path);
	}
	return !database_catalog.HasConflictingAttachOptions(path, attach_options);
}

void DuckLakeInitializer::CheckMetadataCatalogName() {
	auto occupant = DatabaseManager::Get(context).GetDatabase(catalog.MetadataDatabaseName());
	if (!occupant) {
		return;
	}
	// the registration has checked an attached DuckLake that this one replaces or shares its metadata catalog with
	if (!catalog.SharesMetadataCatalog() && !IsMetadataDatabase(catalog, *occupant)) {
		throw BinderException("Failed to attach database: metadata catalog %s is the name of another attached database",
		                      catalog.MetadataDatabaseName());
	}
	// ATTACH OR REPLACE may reuse an attached catalog and its cached table definitions.
	metadata_cache_stale = true;
}

void DuckLakeInitializer::AttachMetadata(DuckLakeTransaction &transaction) {
	weak_ptr<AttachedDatabase> standing = DatabaseManager::Get(context).GetDatabase(catalog.MetadataDatabaseName());
	CheckMetadataCatalogName();
	// another secret or link can lead the same path elsewhere, so a switch keeps what is attached
	if (!catalog.VerifySwitchBranch(context)) {
		const string attach_query =
		    "ATTACH OR REPLACE {METADATA_PATH} AS {METADATA_CATALOG_NAME_IDENTIFIER}" + GetAttachOptions();
		auto result = transaction.GetMetadataManager().AttachMetadata(attach_query);
		result->ThrowIfError("Failed to attach DuckLake MetaData \"" + catalog.MetadataDatabaseName() +
		                     "\" at path + \"" + catalog.MetadataPath() + "\"");
	}
	bool opened = standing.lock().get() != &transaction.GetMetadataCatalog().GetAttached();
	catalog.SetMetadataDatabase(transaction, opened);
	// the extension of the metadata database registers its profile when the ATTACH loads it
	auto catalog_type = transaction.GetMetadataCatalog().GetCatalogType();
	catalog.SetMetadataCatalogType(catalog_type);
	catalog.SetMetadataTarget(transaction);
	catalog.SetMetadataProfile(DuckLakeMetadataProfiles::Get(*context.db).Find(catalog_type));
	// the connection was opened before the profile was known
	DuckLakeUtil::ResetExtensionSettings(*transaction.GetConnection().context,
	                                     catalog.MetadataProfile().reset_settings);
	// a rollback of the transaction can undo the attach and the creation or migration of the catalog
	transaction.MarkMetadataWritten();
}

bool DuckLakeInitializer::DuckLakeIsInitialized(DuckLakeTransaction &transaction) {
	auto &metadata_manager = transaction.GetMetadataManager();
	if (!metadata_manager.MetadataExists()) {
		return false;
	}
	for (auto &tag : metadata_manager.LoadDuckLake().tags) {
		if (tag.key == "version") {
			return true;
		}
	}
	// LCOV_EXCL_START
	return false;
	// LCOV_EXCL_STOP
}

void DuckLakeInitializer::InitializeDataPath() {
	auto &data_path = options.data_path;
	if (data_path.empty()) {
		return;
	}
	ExtensionHelper::AutoLoadExtensionForPath(*context.db, data_path, "Data path");

	auto &fs = FileSystem::GetFileSystem(context);
	auto separator = DuckLakeUtil::PathSeparator(fs, data_path);
	data_path = DuckLakeUtil::NormalizeDataPath(std::move(data_path), separator);
	catalog.Separator() = separator;
}

void DuckLakeInitializer::InitializeNewDuckLake(DuckLakeTransaction &transaction, bool has_explicit_schema) {
	metadata_cache_stale = true;
	// without a version in the ATTACH, the ducklake_default_version setting or else the latest version
	auto version = options.ducklake_version;
	Value setting_val;
	if (version == DuckLakeVersion::UNSET && context.TryGetCurrentSetting("ducklake_default_version", setting_val) &&
	    !setting_val.IsNull()) {
		version = ParseWritableDuckLakeVersion(setting_val.ToString(), "ducklake_default_version");
	}
	if (version == DuckLakeVersion::UNSET) {
		version = DUCKLAKE_LATEST_VERSION;
	}
	if (options.data_path.empty()) {
		auto &metadata_catalog = Catalog::GetCatalog(*transaction.GetConnection().context, options.metadata_database);
		if (!metadata_catalog.IsDuckCatalog()) {
			throw InvalidInputException(
			    "Attempting to create a new ducklake instance but data_path is not set - set the "
			    "DATA_PATH parameter to the desired location of the data files");
		}
		// for DuckDB instances - use a default data path
		auto path = metadata_catalog.GetAttached().GetStorageManager().GetDBPath();
		options.data_path = path + ".files";
		InitializeDataPath();
	}
	catalog.SetDuckLakeVersion(version);
	auto &metadata_manager = transaction.GetMetadataManager();
	metadata_manager.InitializeDuckLake(has_explicit_schema, catalog.Encryption());
	if (catalog.Encryption() == DuckLakeEncryption::AUTOMATIC) {
		// default to unencrypted
		catalog.SetEncryption(DuckLakeEncryption::UNENCRYPTED);
	}
}

void DuckLakeInitializer::LoadExistingDuckLake(DuckLakeTransaction &transaction) {
	migrating = false;
	// load the data path from the existing duck lake
	auto &metadata_manager = transaction.GetMetadataManager();
	auto metadata = metadata_manager.LoadDuckLake();
	// check the attach options against the stored tags before a migration commits anything
	DuckLakeVersion resolved_version = DuckLakeVersion::UNSET;
	DuckLakeVersion catalog_version = DuckLakeVersion::UNSET;
	DuckLakeVersion target_version = DuckLakeVersion::UNSET;
	string missing_step;
	for (auto &tag : metadata.tags) {
		if (tag.key == "version" && metadata_manager.IsRemote()) {
			// the server takes care of migrating the metadata
			resolved_version = DuckLakeVersionFromString(tag.value);
		} else if (tag.key == "version") {
			catalog_version = DuckLakeVersionFromString(tag.value);
			target_version = ResolveTargetVersion(catalog_version, tag.value);
			if (catalog_version > target_version) {
				// catalog is newer than the requested version, no FWC
				throw InvalidInputException(
				    "DuckLake catalog version is '%s', which is newer than the requested version '%s'. "
				    "Cannot downgrade a DuckLake catalog.",
				    tag.value, DuckLakeVersionToString(target_version));
			}
			if (catalog_version < target_version && !options.automatic_migration) {
				throw InvalidInputException(
				    "DuckLake catalog version mismatch: catalog version is %s, but the extension requires version "
				    "%s. To automatically migrate, set AUTOMATIC_MIGRATION to TRUE when attaching.",
				    tag.value, DuckLakeVersionToString(target_version));
			}
			if (catalog_version < target_version) {
				VerifyCanChangeLayout();
				metadata_cache_stale = true;
			}
			if (catalog_version == DuckLakeVersion::V2_0_DEV1 && target_version == DuckLakeVersion::V2_0_DEV1) {
				// one dev version, so the shape of the catalog tells which of its steps are missing
				missing_step = metadata_manager.MissingV2_0Step();
				if (!missing_step.empty() && !options.automatic_migration) {
					throw InvalidInputException(
					    "DuckLake catalog version is %s, but the catalog lacks %s. To "
					    "automatically migrate, set AUTOMATIC_MIGRATION to TRUE when attaching.",
					    tag.value, missing_step);
				}
				if (!missing_step.empty()) {
					VerifyCanChangeLayout();
					metadata_cache_stale = true;
				}
			}
			if (catalog_version == DuckLakeVersion::V1_1 && target_version == DuckLakeVersion::V1_1 &&
			    !metadata_manager.HasV1_1Layout()) {
				// the batches of the migration to 2.0 commit with the version still 1.1
				throw InvalidInputException(
				    "DuckLake catalog version is %s, but a migration to 2.0-dev1 has begun on it. To "
				    "automatically migrate, set AUTOMATIC_MIGRATION to TRUE when attaching.",
				    tag.value);
			}
		}
		if (tag.key == "data_path") {
			if (options.data_path.empty()) {
				options.data_path = metadata_manager.LoadPath(tag.value);
				InitializeDataPath();
			} else {
				// the client of a REST catalog can have another view of the data path than the server
				bool is_rest = catalog.MetadataType() == "rest";
				if (is_rest && options.data_path != metadata_manager.LoadPath(tag.value)) {
					catalog.GetRESTClient().SetPathMapping(options.data_path, metadata_manager.LoadPath(tag.value));
				}
				// verify that they match if override_data_path is not set to true
				if (metadata_manager.StorePath(options.data_path) != tag.value && !options.override_data_path &&
				    !is_rest) {
					throw InvalidConfigurationException(
					    "DATA_PATH parameter \"%s\" does not match existing data path in the catalog \"%s\".\nYou can "
					    "override the DATA_PATH by setting OVERRIDE_DATA_PATH to True. If the data files were moved to "
					    "this DATA_PATH, detach the DuckLake in every other client, and then store the path in the "
					    "catalog with set_option('data_path', ...). Files that were added from outside the stored data "
					    "path keep their path and have to stay in place.",
					    options.data_path, tag.value);
				}
			}
		}
		if (tag.key == "encrypted") {
			if (tag.value == "true") {
				catalog.SetEncryption(DuckLakeEncryption::ENCRYPTED);
			} else if (tag.value == "false") {
				catalog.SetEncryption(DuckLakeEncryption::UNENCRYPTED);
			} else {
				throw NotImplementedException("Encrypted should be either true or false");
			}
		}
	}
	for (auto &tag : metadata.tags) {
		if (tag.key == "version" && !metadata_manager.IsRemote()) {
			// every check passed, migrate the catalog to the target version
			migrating = catalog_version < target_version || !missing_step.empty();
			if (migrating) {
				transaction.MarkCatalogMigrated();
			}
			if (catalog_version == DuckLakeVersion::V0_1) {
				metadata_manager.MigrateV01();
				catalog_version = DuckLakeVersion::V0_2;
			}
			if (catalog_version == DuckLakeVersion::V0_2) {
				metadata_manager.MigrateV02();
				catalog_version = DuckLakeVersion::V0_3;
			}
			if (catalog_version == DuckLakeVersion::V0_3_DEV1) {
				metadata_manager.MigrateV02(true);
				catalog_version = DuckLakeVersion::V0_3;
			}
			if (catalog_version == DuckLakeVersion::V0_3) {
				metadata_manager.MigrateV03();
				catalog_version = DuckLakeVersion::V0_4;
			}
			if (catalog_version == DuckLakeVersion::V0_4_DEV1) {
				metadata_manager.MigrateV03(true);
				catalog_version = DuckLakeVersion::V0_4;
			}
			if (catalog_version == DuckLakeVersion::V0_4) {
				metadata_manager.MigrateV04();
				catalog_version = DuckLakeVersion::V1_0;
			}
			if (catalog_version >= target_version && missing_step.empty()) {
				migrating = false;
				resolved_version = catalog_version;
				continue;
			}
			if (catalog_version == DuckLakeVersion::V1_0 || catalog_version == DuckLakeVersion::V1_1_DEV_1) {
				metadata_manager.MigrateV10(catalog_version == DuckLakeVersion::V1_1_DEV_1);
				catalog_version = DuckLakeVersion::V1_1;
			}
			if (catalog_version == DuckLakeVersion::V1_1 && catalog_version < target_version) {
				metadata_manager.MigrateV11(false);
				catalog_version = DuckLakeVersion::V2_0_DEV1;
			}
			if (catalog_version == DuckLakeVersion::V2_0_DEV1 && !missing_step.empty()) {
				metadata_manager.MigrateV11(true);
			}
			migrating = false;
			if (catalog_version != target_version) {
				// LCOV_EXCL_START
				throw NotImplementedException("Unsupported DuckLake version '%s'",
				                              DuckLakeVersionToString(catalog_version));
				// LCOV_EXCL_STOP
			}
			resolved_version = catalog_version;
		}
		options.config_options[tag.key] = tag.value;
	}
	for (auto &entry : metadata.schema_settings) {
		options.schema_options[entry.schema_id][entry.tag.key] = entry.tag.value;
	}
	for (auto &entry : metadata.table_settings) {
		options.table_options[entry.table_id][entry.tag.key] = entry.tag.value;
	}
	if (resolved_version != DuckLakeVersion::UNSET) {
		catalog.SetDuckLakeVersion(resolved_version);
	}
}

DuckLakeVersion DuckLakeInitializer::ResolveTargetVersion(DuckLakeVersion catalog_version,
                                                          const string &catalog_version_str) {
	if (options.ducklake_version != DuckLakeVersion::UNSET) {
		// If the user pinned a version, we use that
		return options.ducklake_version;
	}
	if (options.automatic_migration) {
		// If automatic_migration is on, use to latest
		return DUCKLAKE_LATEST_VERSION;
	}
	if (DuckLakeVersionIsSupported(catalog_version)) {
		// otherwise, use the catalog's current version
		return catalog_version;
	}
	// pre-1.0 and dev catalogs always require migration
	throw InvalidInputException("DuckLake catalog version mismatch: catalog version is %s, but the extension requires "
	                            "version %s. To automatically migrate, set AUTOMATIC_MIGRATION to TRUE when attaching.",
	                            catalog_version_str, DuckLakeVersionToString(DUCKLAKE_LATEST_VERSION));
}

} // namespace duckdb
