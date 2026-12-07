//===----------------------------------------------------------------------===//
//                         DuckDB
//
// storage/ducklake_catalog.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "common/ducklake_branch_chain.hpp"
#include "common/ducklake_encryption.hpp"
#include "duckdb/main/attached_database.hpp"
#include "duckdb/catalog/catalog_entry/schema_catalog_entry.hpp"
#include "duckdb/catalog/catalog_entry/table_catalog_entry.hpp"
#include "duckdb/execution/physical_plan_generator.hpp"
#include "duckdb/planner/logical_operator.hpp"
#include "common/ducklake_options.hpp"
#include "common/ducklake_name_map.hpp"
#include "duckdb/catalog/catalog.hpp"
#include "duckdb/common/atomic.hpp"
#include "duckdb/main/client_context_state.hpp"
#include "duckdb/storage/object_cache.hpp"
#include "storage/ducklake_catalog_set.hpp"
#include "storage/ducklake_metadata_info.hpp"
#include "storage/ducklake_partition_data.hpp"
#include "storage/ducklake_stats.hpp"

#include <chrono>
#include <functional>
#include <mutex>

namespace duckdb {
class DuckLakeRESTClient;
struct CreateMacroInfo;
struct DuckLakeMacroInfo;
struct DuckLakeCopyInput;
struct DuckLakeMetadataProfile;
struct DuckLakeGlobalStatsInfo;
class DuckLakeCatalog;
class ColumnList;
class DuckLakeFieldData;
struct DuckLakeFileListEntry;
struct DuckLakeConfigOption;
struct DuckLakeConfigOptionUndo;
struct DuckLakeSnapshotCommit;
struct DeleteFileMap;
struct BoundCreateTableInfo;
class ColumnList;
class LogicalGet;

//! Per-table stats cache entry, keyed by <next_file_id, table_id>.
struct DuckLakeTableStatsCacheEntry : public ObjectCacheEntry {
	static constexpr idx_t ESTIMATED_BYTES_PER_COLUMN_STATS = 256;

	DuckLakeTableStatsCacheEntry(idx_t schema_version, DuckLakeTableStats stats_p)
	    : schema_version(schema_version), stats(std::move(stats_p)), has_stats(true) {
	}
	//! Negative entry: table has no stats at this snapshot.
	explicit DuckLakeTableStatsCacheEntry(idx_t schema_version) : schema_version(schema_version), has_stats(false) {
	}

	//! Schema version that stamped the stats types
	idx_t schema_version;
	DuckLakeTableStats stats;
	bool has_stats;

	static string ObjectType() {
		return "ducklake_table_stats";
	}
	string GetObjectType() override {
		return ObjectType();
	}
	optional_idx GetEstimatedCacheMemory() const override;
};

//! Cached net row count of a table at a snapshot
struct DuckLakeTableNetRowCountCacheEntry : public ObjectCacheEntry {
	DuckLakeTableNetRowCountCacheEntry(idx_t snapshot_id_p, idx_t row_count_p)
	    : snapshot_id(snapshot_id_p), row_count(row_count_p) {
	}

	idx_t snapshot_id;
	idx_t row_count;

	static string ObjectType() {
		return "ducklake_table_net_row_count";
	}
	string GetObjectType() override {
		return ObjectType();
	}
	optional_idx GetEstimatedCacheMemory() const override {
		return sizeof(DuckLakeTableNetRowCountCacheEntry);
	}
};

//! Cached record counts for a snapshot
struct DuckLakeTableRecordCountCacheEntry : public ObjectCacheEntry {
	static constexpr idx_t ESTIMATED_BYTES_PER_TABLE = 64;

	explicit DuckLakeTableRecordCountCacheEntry(map<TableIndex, idx_t> record_counts_p)
	    : record_counts(std::move(record_counts_p)) {
	}

	map<TableIndex, idx_t> record_counts;

	static string ObjectType() {
		return "ducklake_table_record_counts";
	}
	string GetObjectType() override {
		return ObjectType();
	}
	optional_idx GetEstimatedCacheMemory() const override;
};

//! Cache entry for a DuckLake schema version
struct DuckLakeSchemaCacheEntry : public ObjectCacheEntry {
	explicit DuckLakeSchemaCacheEntry(unique_ptr<DuckLakeCatalogSet> catalog_set_p)
	    : catalog_set(std::move(*catalog_set_p)) {
	}

	DuckLakeCatalogSet catalog_set;

	static string ObjectType() {
		return "ducklake_schema";
	}
	string GetObjectType() override {
		return ObjectType();
	}
	optional_idx GetEstimatedCacheMemory() const override;
};

//! The DuckLakes of a database instance, including those that are still attaching
struct DuckLakeAttachedCatalogs : public ObjectCacheEntry {
	mutex lock;
	vector<reference<DuckLakeCatalog>> catalogs;

	static string ObjectType() {
		return "ducklake_attached_catalogs";
	}
	string GetObjectType() override {
		return ObjectType();
	}
	optional_idx GetEstimatedCacheMemory() const override {
		return optional_idx();
	}
};

//! Holds pins on DuckLake schema cache entries, keeping them alive while they are still referenced.
class DuckLakeSchemaPinState {
public:
	void Pin(shared_ptr<DuckLakeSchemaCacheEntry> entry);
	//! Clear all pinned schema cache entries for this pin state.
	void Clear();

private:
	mutex lock;
	// Maps from address of the schema cache entry to the schema cache entry.
	unordered_map<DuckLakeSchemaCacheEntry *, shared_ptr<DuckLakeSchemaCacheEntry>> pins;
};

enum class InlinedDeletionCacheResult { EXISTS, DOES_NOT_EXIST, UNKNOWN };

//! The CREATE MACRO info of a macro stored in DuckLake
unique_ptr<CreateMacroInfo> CreateMacroInfoFromDucklake(ClientContext &context, DuckLakeMacroInfo &macro,
                                                        const Identifier &schema_name);

class DuckLakeCatalog : public Catalog {
public:
	// default target file size: 512MB
	static constexpr const idx_t DEFAULT_TARGET_FILE_SIZE = 1 << 29;

public:
	DuckLakeCatalog(AttachedDatabase &db_p, DuckLakeOptions options);
	~DuckLakeCatalog() override;

public:
	void Initialize(bool load_builtin) override {
	}
	void FinalizeLoad(optional_ptr<ClientContext> context) override;
	string GetCatalogType() override {
		return "ducklake";
	}
	const Identifier &MetadataDatabaseName() const {
		return options.metadata_database;
	}
	const Identifier &MetadataSchemaName() const {
		return options.metadata_schema;
	}
	const string &MetadataPath() const {
		return options.metadata_path;
	}
	const string &DataPath() const {
		return options.data_path;
	}
	const case_insensitive_map_t<Value> &MetadataParameters() const {
		return options.metadata_parameters;
	}
	const string &MetadataType() const {
		return metadata_type;
	}
	//! The catalog type of the attached metadata database, set when it is attached
	const string &MetadataCatalogType() const {
		return metadata_catalog_type;
	}
	void SetMetadataCatalogType(string catalog_type) {
		metadata_catalog_type = std::move(catalog_type);
	}
	const DuckLakeMetadataProfile &MetadataProfile() const;
	//! Set once the metadata database is attached, when its extension has had the chance to register the profile
	void SetMetadataProfile(shared_ptr<const DuckLakeMetadataProfile> profile);
	//! Whether the catalog attaches a metadata database, rather than reading its metadata from a REST server
	bool OwnsMetadataDatabase() const {
		return metadata_type != "rest";
	}
	bool IsInitialized() const {
		return initialized;
	}
	idx_t DataInliningRowLimit(ClientContext &context, SchemaIndex schema_index, TableIndex table_index,
	                           optional_ptr<const map<string, string>> table_options = nullptr) const;
	idx_t DataInliningRowLimit(ClientContext &context, DuckLakeTableEntry &table) const;
	//! Returns the inlining limit (0 if the table is not eligible)
	idx_t GetInliningLimit(ClientContext &context, DuckLakeTableEntry &table);
	//! Inlining limit for a table that does not exist yet (CTAS), given its scope and columns
	idx_t GetInliningLimit(ClientContext &context, const Identifier &table_name, SchemaIndex schema_id,
	                       TableIndex table_id, const ColumnList &columns,
	                       optional_ptr<const map<string, string>> table_options = nullptr);
	//! Whether inserts in this scope sort their data according to SORTED BY (the sort_on_insert option)
	bool SortOnInsert(SchemaIndex schema_id, TableIndex table_id,
	                  optional_ptr<const map<string, string>> table_options = nullptr) const;
	bool SortOnInsert(DuckLakeTableEntry &table) const;
	//! Pending table options are not consulted
	bool AutoCompactEnabled(SchemaIndex schema_id = SchemaIndex(), TableIndex table_id = TableIndex()) const;
	bool AutoCompactEnabled(DuckLakeTableEntry &table) const;
	//! Throws when the catalog is attached at a snapshot or in read-only mode
	void VerifyWritable() const;
	idx_t GetTargetFileSize(ClientContext &context, SchemaIndex schema_id, TableIndex table_id,
	                        optional_ptr<const map<string, string>> table_options = nullptr) const;
	idx_t GetTargetFileSize(ClientContext &context, DuckLakeTableEntry &table) const;
	string &Separator() {
		return separator;
	}
	//! Sets a config option for a transaction, returning what it held before so a rollback can put it back
	DuckLakeConfigOptionUndo SetConfigOption(const DuckLakeConfigOption &option);
	DuckLakeConfigOptionUndo ResetConfigOption(const DuckLakeConfigOption &option);
	//! Puts back what the change replaced, or the committed value once no transaction holds a change of the option
	void UndoConfigOption(const DuckLakeConfigOptionUndo &undo);
	//! Numbers a commit attempt right before its COMMIT, so a retry comes after the commit it conflicted with
	idx_t NextCommitAttempt();
	//! How often the option was published, by commits and reloads
	idx_t ConfigOptionPublications(const DuckLakeConfigOption &option) const;
	//! Takes the changes of a committed transaction as the catalog's values, unless a later attempt published them
	void CommitConfigOptions(const vector<DuckLakeConfigOptionUndo> &changes);
	//! Sets the option of a table a commit created, unless a later attempt published the option
	void SetCommittedConfigOption(const DuckLakeConfigOption &option, idx_t attempt);
	//! Keeps the option changes of a commit whose outcome could not be read, until a transaction reloads them
	idx_t AddPendingOptionReload(const DuckLakeConfigOptionReload &reload);
	//! The kept option changes, by the number of their commit
	map<idx_t, DuckLakeConfigOptionReload> PendingOptionReloads() const;
	//! Takes the value read from the catalog, false while a transaction holds a change or it was published since
	bool ReloadConfigOption(const DuckLakeConfigOption &option, bool has_row, bool reset, idx_t publications,
	                        idx_t attempt);
	//! Drops the changes of the resolved options from the records, and the records left empty
	void ResolvePendingOptionReloads(const vector<idx_t> &commit_numbers,
	                                 const vector<DuckLakeConfigOption> &unresolved);
	//! Pending table options take precedence
	bool TryGetConfigOption(const string &option, string &result, SchemaIndex schema_id, TableIndex table_id,
	                        optional_ptr<const map<string, string>> table_options = nullptr) const;
	//! Look up a config option in the table scope only, without falling back to schema or global
	bool TryGetTableConfigOption(const string &option, string &result, TableIndex table_id) const;
	//! Check if a config option has a table-level or schema-level override (excluding global scope)
	bool TryGetScopedConfigOption(const string &option, string &result, SchemaIndex schema_id, TableIndex table_id,
	                              optional_ptr<const map<string, string>> table_options = nullptr) const;
	template <class T>
	T GetConfigOption(const string &option, SchemaIndex schema_id, TableIndex table_id, T default_value,
	                  optional_ptr<const map<string, string>> table_options = nullptr) const {
		string value_str;
		if (TryGetConfigOption(option, value_str, schema_id, table_id, table_options)) {
			return Value(value_str).GetValue<T>();
		}
		return default_value;
	}

	optional_ptr<BoundAtClause> CatalogSnapshot() const;

	optional_ptr<CatalogEntry> CreateSchema(CatalogTransaction transaction, CreateSchemaInfo &info) override;
	//! Creates a schema with the given uuid and data path, new ones if they are empty
	optional_ptr<CatalogEntry> CreateSchemaExtended(CatalogTransaction transaction, CreateSchemaInfo &info,
	                                                string schema_uuid, string schema_data_path);

	ErrorData SupportsCreateTable(BoundCreateTableInfo &info) override;

	void ScanSchemas(ClientContext &context, std::function<void(SchemaCatalogEntry &)> callback) override;

	optional_ptr<SchemaCatalogEntry> LookupSchema(CatalogTransaction transaction, const EntryLookupInfo &schema_lookup,
	                                              OnEntryNotFound if_not_found) override;

	PhysicalOperator &PlanInsert(ClientContext &context, PhysicalPlanGenerator &planner, LogicalInsert &op,
	                             optional_ptr<PhysicalOperator> plan) override;
	PhysicalOperator &PlanCreateTableAs(ClientContext &context, PhysicalPlanGenerator &planner, LogicalCreateTable &op,
	                                    PhysicalOperator &plan) override;
	PhysicalOperator &PlanDelete(ClientContext &context, PhysicalPlanGenerator &planner, LogicalDelete &op,
	                             PhysicalOperator &plan) override;
	PhysicalOperator &PlanUpdate(ClientContext &context, PhysicalPlanGenerator &planner, LogicalUpdate &op,
	                             PhysicalOperator &plan) override;
	PhysicalOperator &PlanMergeInto(ClientContext &context, PhysicalPlanGenerator &planner, LogicalMergeInto &op,
	                                PhysicalOperator &plan) override;
	//! Plans the inlining, copy and insert that write the new versions of updated rows
	PhysicalOperator &PlanUpdateInsert(ClientContext &context, PhysicalPlanGenerator &planner,
	                                   DuckLakeTableEntry &table, PhysicalOperator &plan,
	                                   DuckLakeCopyInput &copy_input);
	unique_ptr<LogicalOperator> BindCreateIndex(Binder &binder, CreateStatement &stmt, TableCatalogEntry &table,
	                                            unique_ptr<LogicalOperator> plan) override;
	unique_ptr<LogicalOperator> BindAlterAddIndex(Binder &binder, TableCatalogEntry &table_entry,
	                                              unique_ptr<LogicalOperator> plan,
	                                              unique_ptr<CreateIndexInfo> create_info,
	                                              unique_ptr<AlterTableInfo> alter_info) override;
	DatabaseSize GetDatabaseSize(ClientContext &context) override;
	shared_ptr<DuckLakeTableStats> GetTableStats(DuckLakeTransaction &transaction, TableIndex table_id);
	//! With load_tables, caches the stats of table_id and load_tables from one query instead of every table
	shared_ptr<DuckLakeTableStats> GetTableStats(DuckLakeTransaction &transaction, DuckLakeSnapshot snapshot,
	                                             TableIndex table_id,
	                                             optional_ptr<const vector<TableIndex>> load_tables = nullptr);
	//! Returns an invalid index when a file is only partially visible to the snapshot
	optional_idx GetTableNetRowCount(DuckLakeTransaction &transaction, DuckLakeTableEntry &table);
	//! Returns zero when the table has no stats
	idx_t GetTableRecordCount(DuckLakeTransaction &transaction, TableIndex table_id);

	optional_ptr<CatalogEntry> GetEntryById(DuckLakeTransaction &transaction, DuckLakeSnapshot snapshot,
	                                        SchemaIndex schema_id);
	//! The committed table at the snapshot, without the changes of the transaction
	optional_ptr<CatalogEntry> GetEntryById(DuckLakeTransaction &transaction, DuckLakeSnapshot snapshot,
	                                        TableIndex table_id);
	//! The committed macro at the snapshot
	optional_ptr<CatalogEntry> GetEntryById(DuckLakeTransaction &transaction, DuckLakeSnapshot snapshot,
	                                        MacroIndex macro_id);
	//! The data path of a table at the snapshot if its schema is loaded, empty otherwise
	string GetLoadedTableDataPath(DuckLakeSnapshot snapshot, TableIndex table_id);
	string GeneratePathFromName(const string &uuid, const string &name);

	bool InMemory() override;
	string GetDBPath() override;

	bool SupportsTimeTravel() const override {
		return true;
	}

	DuckLakeEncryption Encryption() const {
		return options.encryption;
	}

	bool IsEncrypted() const override {
		return Encryption() == DuckLakeEncryption::ENCRYPTED;
	}

	bool IsCommitInfoRequired() const {
		auto require = GetConfigOption<string>("require_commit_message", {}, {}, "false");
		return require == "true";
	}

	void EnsureCommitInfoProvided(const DuckLakeSnapshotCommit &commit_info) const;

	bool UseHiveFilePattern(bool default_value, SchemaIndex schema_id, TableIndex table_id,
	                        optional_ptr<const map<string, string>> table_options = nullptr) const {
		auto hive_file_pattern = GetConfigOption<string>("hive_file_pattern", schema_id, table_id,
		                                                 default_value ? "true" : "false", table_options);
		return hive_file_pattern == "true";
	}
	bool UseHiveFilePattern(bool default_value, DuckLakeTableEntry &table) const;

	bool WriteDeletionVectors(SchemaIndex schema_id, TableIndex table_id,
	                          optional_ptr<const map<string, string>> table_options = nullptr) const {
		// puffin files are not encrypted, so an encrypted catalog writes parquet delete files
		if (IsEncrypted()) {
			return false;
		}
		auto write_dv = GetConfigOption<string>("write_deletion_vectors", schema_id, table_id, "false", table_options);
		return write_dv == "true";
	}
	bool WriteDeletionVectors(DuckLakeTableEntry &table) const;

	void SetEncryption(DuckLakeEncryption encryption);
	//! Generate an encryption key for writing (or empty if encryption is disabled)
	string GenerateEncryptionKey(ClientContext &context) const;

	//! The resolved DuckLake spec version of the attached catalog
	DuckLakeVersion GetDuckLakeVersion() const {
		return ducklake_version;
	}
	void SetDuckLakeVersion(DuckLakeVersion version) {
		ducklake_version = version;
	}
	bool SupportsNestedSchemas() const override {
		return SupportsV1_1Metadata();
	}
	//! Whether the catalog has the v1.1 metadata features
	bool SupportsV1_1Metadata() const {
		return ducklake_version >= DuckLakeVersion::V1_1;
	}
	bool SupportsSnapshotTags() const {
		return ducklake_version >= DuckLakeVersion::V2_0_DEV1;
	}
	//! Whether the snapshot tables are keyed by branch and snapshot, the layout of 2.0
	bool SupportsBranching() const {
		return ducklake_version >= DuckLakeVersion::V2_0_DEV1;
	}
	bool SupportsFileVisibilityEvents() const {
		return ducklake_version >= DuckLakeVersion::V2_0_DEV1;
	}
	//! Whether the catalog rows keep their birth and end in companion tables, the layout of 2.0
	bool SupportsRowVisibility() const {
		return ducklake_version >= DuckLakeVersion::V2_0_DEV1;
	}
	//! Whether an expiry commits a snapshot whose changes list the expired snapshots
	bool RecordsExpiredSnapshots() const {
		return SupportsSnapshotTags();
	}
	//! The branch the catalog is attached at, 0 for main
	idx_t AttachedBranchId() const {
		return attached_chain.BranchId();
	}
	bool OnBranch() const {
		return attached_chain.OnBranch();
	}
	//! The name the BRANCH option of the attach gave, empty without the option
	const string &AttachedBranchName() const {
		return options.branch_name;
	}
	//! The branches the attached branch reads through, main alone by default
	const DuckLakeBranchChain &AttachedChain() const {
		return attached_chain;
	}
	void SetAttachedChain(DuckLakeBranchChain chain) {
		attached_chain = std::move(chain);
	}

	void OnDetach(ClientContext &context) override;

	optional_idx GetCatalogVersion(ClientContext &context) override;

	idx_t GetNewUncommittedCatalogVersion() {
		return ++last_uncommitted_catalog_version;
	}

	void SetCommittedSnapshotId(idx_t value) {
		lock_guard<mutex> guard(commit_lock);
		last_committed_snapshot = value;
	}
	//! Keeps the oids of committed entries for when they are loaded
	void SetEntryOids(const ducklake_entry_oids_t &oids);

	//! Whether the metadata server can execute the commit retry loop server-side.
	bool RetrialsServerSide() const {
		return retrials_server_side;
	}
	void SetRetrialsServerSide(bool value) {
		retrials_server_side = value;
	}
	//! Whether the metadata backend clears the cache of the metadata catalog alone
	bool ScopedCacheClear() const {
		return scoped_cache_clear;
	}
	void SetScopedCacheClear(bool value) {
		scoped_cache_clear = value;
	}

	Value GetLastCommittedSnapshotId() const {
		lock_guard<mutex> guard(commit_lock);
		if (last_committed_snapshot.IsValid()) {
			return Value::UBIGINT(last_committed_snapshot.GetIndex());
		}
		return Value();
	}

	std::recursive_mutex &GetMetadataQueryLock() {
		return metadata_query_lock;
	}

	//! Connects to the REST server that serves the metadata, for REST catalogs
	void ConnectREST();
	//! Whether the metadata is served by a REST server
	bool IsREST() const {
		return rest_client != nullptr;
	}
	//! The ids of the name maps that are loaded
	set<idx_t> GetLoadedNameMapIds();
	//! Adds name maps that are not loaded yet, e.g. the ones that a REST server returns with a scan
	void AddNameMaps(vector<DuckLakeColumnMappingInfo> column_mappings);
	//! The client of the REST server that serves the metadata, for REST catalogs
	DuckLakeRESTClient &GetRESTClient();

	shared_ptr<const DuckLakeNameMap> TryGetMappingById(DuckLakeTransaction &transaction, MappingIndex mapping_id);
	MappingIndex TryGetCompatibleNameMap(DuckLakeTransaction &transaction, const DuckLakeNameMap &name_map);
	optional_ptr<DuckLakeTableEntry> GetTableAtSchemaVersion(DuckLakeTransaction &transaction, TableIndex table_id,
	                                                         idx_t schema_version);

	static unique_ptr<DuckLakeStats> ConstructStatsMap(vector<DuckLakeGlobalStatsInfo> &global_stats,
	                                                   DuckLakeCatalogSet &schema);
	//! Return the schema for the given snapshot - loading it if it is not yet loaded
	DuckLakeCatalogSet &GetSchemaForSnapshot(DuckLakeTransaction &transaction, DuckLakeSnapshot snapshot);

	//! Callback type for instrumenting metadata queries
	using QueryCallback = std::function<void(const string &query, std::chrono::steady_clock::duration elapsed)>;

	// LCOV_EXCL_START
	void SetQueryCallback(QueryCallback callback) {
		query_callback = std::move(callback);
	}
	// LCOV_EXCL_STOP
	const QueryCallback &GetQueryCallback() const {
		return query_callback;
	}

	//! Check if an inlined deletion table is known to exist or not exist for the given table and snapshot
	InlinedDeletionCacheResult CheckInlinedDeletionTableCache(TableIndex table_id, DuckLakeSnapshot snapshot);
	//! Cache the result of an inlined deletion table existence check
	void CacheInlinedDeletionTableResult(TableIndex table_id, DuckLakeSnapshot snapshot, bool exists);
	//! The rewrite snapshots of the table in the range, unless the snapshot changes were not read up to its end
	bool TryGetRewriteSnapshots(TableIndex table_id, idx_t start_snapshot, idx_t end_snapshot, set<idx_t> &result);
	//! The first snapshot whose changes were not read for rewrites yet
	idx_t GetFirstUnreadRewriteSnapshot();
	//! Cache the rewrite snapshots of every table, read from the snapshot changes up to end_snapshot
	void CacheRewriteSnapshots(const vector<pair<TableIndex, idx_t>> &rewrites, idx_t end_snapshot);
	//! The inlined deletion tables at the snapshot, list runs once per snapshot even for concurrent callers
	shared_ptr<const unordered_set<string>>
	GetInlinedDeletionTables(idx_t snapshot_id, const std::function<unordered_set<string>()> &list);

	//! The schema versions of the table at the snapshot of the transaction
	DuckLakeTableSchemaVersions GetTableSchemaVersions(DuckLakeTransaction &transaction, TableIndex table_id);
	//! Look up the cached begin snapshot of a (table, schema version) pair, if it has been resolved before
	optional_idx TryGetSchemaVersionBeginSnapshot(TableIndex table_id, idx_t schema_version);
	//! Cache the begin snapshot of a committed (table, schema version) pair. The row that backs it is written
	//! once when the schema version is created and never updated, so the mapping is permanent.
	void CacheSchemaVersionBeginSnapshot(TableIndex table_id, idx_t schema_version, idx_t begin_snapshot);
	//! Whether a commit found values of the column at the snapshot, which then keeps its unknown table bounds
	bool ColumnHoldsValues(TableIndex table_id, FieldIndex column_id, idx_t snapshot_id);
	void SetColumnHoldsValues(TableIndex table_id, FieldIndex column_id, idx_t snapshot_id);
	//! The columns found with values stay valid for the snapshot of a commit that directly follows theirs
	void AdvanceColumnsWithValues(idx_t snapshot_id);
	//! The snapshot of the columns found with values if it is older than `snapshot_id` and they include the column
	optional_idx OlderColumnsWithValuesSnapshot(TableIndex table_id, FieldIndex column_id, idx_t snapshot_id);
	//! Moves the columns found with values across the commits of other catalogs, without the tables they changed
	//! A null `changed` means the changes are unknown, and forgets all of them
	void AdvanceColumnsWithValues(idx_t from_snapshot, idx_t to_snapshot, optional_ptr<const set<TableIndex>> changed);
	void ForgetColumnsWithValues(const set<TableIndex> &table_ids);

	//! Invalidate the cached table stats entry for a given stats cache key.
	void InvalidateTableStatsCache(idx_t next_file_id, TableIndex table_id);
	//! Invalidate the cached table stats entries of this DuckLake for the given next file ids.
	void InvalidateTableStatsCaches(const unordered_set<idx_t> &next_file_ids);
	//! Invalidate the cached schema entry for a given schema_version.
	void InvalidateSchemaCache(idx_t schema_version);
	//! Invalidate a cached name map for a deleted mapping ID.
	void InvalidateNameMapCache(MappingIndex mapping_id);

private:
	void DropSchema(ClientContext &context, DropInfo &info) override;
	unique_ptr<DuckLakeCatalogSet> LoadSchemaForSnapshot(DuckLakeTransaction &transaction, DuckLakeSnapshot snapshot);
	//! Look up (or load) the ObjectCache entry for a given snapshot.
	shared_ptr<DuckLakeSchemaCacheEntry> GetSchemaCacheEntry(DuckLakeTransaction &transaction,
	                                                         DuckLakeSnapshot snapshot);
	void LoadNameMaps(DuckLakeTransaction &transaction);
	//! Requires name_maps_lock
	void AddNameMapsInternal(vector<DuckLakeColumnMappingInfo> column_mappings);
	string StatsCacheKey(idx_t next_file_id, TableIndex table_id) const;
	string RecordCountCacheKey(idx_t snapshot_id) const;
	string NetRowCountCacheKey(TableIndex table_id) const;
	string SchemaCacheKey(idx_t schema_version) const;
	ObjectCache &GetObjectCacheInstance();
	//! A table stats entry this DuckLake put in the object cache, kept without its key as there is one per table
	struct TrackedStatsEntry {
		idx_t next_file_id;
		TableIndex table_id;
		weak_ptr<ObjectCacheEntry> entry;
	};
	//! Puts entries in the object cache and remembers them, under one lock so the entry kept is the one remembered
	void PutCacheEntry(string key, shared_ptr<ObjectCacheEntry> entry);
	void PutStatsCacheEntries(idx_t next_file_id, vector<pair<TableIndex, shared_ptr<ObjectCacheEntry>>> entries);
	//! Requires cache_entries_lock
	void TrackCacheEntry(const string &key, const shared_ptr<ObjectCacheEntry> &entry);
	//! Removes the entries of this DuckLake from the object cache, as their keys belong to this instance only
	void EvictCacheEntries();
	//! Fails when the name or the metadata catalog of this DuckLake belongs to another DuckLake
	void RegisterCatalog();
	//! Returns whether no other DuckLake uses the metadata catalog
	bool UnregisterCatalog();
	//! Gives an entry loaded from the catalog the oid of its id, so it keeps its oid across snapshots
	void AssignStableOid(CatalogEntry &entry, idx_t id);
	//! The state of a config option, which an option no transaction changed yet takes from the cache
	DuckLakeConfigOptionState &GetConfigOptionState(const DuckLakeConfigOption &option);

private:
	//! The oid of each loaded or committed entry
	mutex entry_oids_lock;
	ducklake_entry_oids_t entry_oids;
	mutex name_maps_lock;
	//! Map of mapping index -> name map
	DuckLakeNameMapSet name_maps;
	//! The maximum name map index we have loaded so far
	optional_idx loaded_name_map_index;
	//! The configuration lock
	mutable mutex config_lock;
	//! The DuckLake options
	DuckLakeOptions options;
	//! What the catalog holds for the options transactions changed, and the count of their changes still open
	map<DuckLakeConfigOptionKey, DuckLakeConfigOptionState> config_option_states;
	//! The commit attempts of the transactions that change options, numbered in the order they start
	idx_t commit_attempt_count = 0;
	//! The option changes of commits whose outcome could not be read, by the number of their commit
	map<idx_t, DuckLakeConfigOptionReload> pending_option_reloads;
	idx_t pending_option_reload_count = 0;
	//! The path separator
	string separator = "/";
	//! A unique tracker for catalog changes in uncommitted transactions.
	atomic<idx_t> last_uncommitted_catalog_version;
	//! The metadata server type
	string metadata_type;
	string metadata_catalog_type;
	//! The profile of the metadata database, nullptr if it has none
	shared_ptr<const DuckLakeMetadataProfile> metadata_profile;
	//! The client of the REST server that serves the metadata, for REST catalogs
	unique_ptr<DuckLakeRESTClient> rest_client;
	//! The resolved DuckLake spec version of the attached catalog
	DuckLakeVersion ducklake_version = DuckLakeVersion::V1_0;
	//! The chain of the branch the catalog is attached at, main by default
	DuckLakeBranchChain attached_chain = DuckLakeBranchChain::Main();
	//! A per-instance identifier used to scope ObjectCache keys.
	string instance_id;
	mutex cache_entries_lock;
	//! The schema and record count entries this DuckLake put in the object cache, an expired one was evicted
	unordered_map<string, weak_ptr<ObjectCacheEntry>> cache_entries;
	vector<TrackedStatsEntry> stats_cache_entries;
	//! The number of tracked entries at which the evicted ones are forgotten
	idx_t cache_entries_prune_size = 64;
	idx_t stats_cache_entries_prune_size = 512;
	//! Whether or not the catalog is initialized
	bool initialized = false;
	//! Whether or not the metadata server can execute the commit retry loop server-side.
	bool retrials_server_side = false;
	atomic<bool> scoped_cache_clear {true};
	//! Cache for inlined deletion table existence checks
	mutex inlined_deletion_cache_lock;
	//! Table IDs where the inlined deletion table is known to exist (permanent - never invalidated)
	unordered_set<idx_t> inlined_deletion_exists;
	//! Table IDs where the inlined deletion table is known to NOT exist, with the snapshot_id at which we checked
	//! Valid as long as current snapshot.snapshot_id <= cached snapshot_id
	unordered_map<idx_t, idx_t> inlined_deletion_not_exists;
	//! The rewrite snapshots of each table, read from the snapshot changes of committed snapshots
	mutex rewrite_snapshots_lock;
	optional_idx rewrite_snapshots_read_until;
	unordered_map<idx_t, set<idx_t>> rewrite_snapshots;
	//! The inlined deletion tables of the metadata catalog, listed per snapshot id for the latest snapshots
	map<idx_t, shared_ptr<const unordered_set<string>>> inlined_deletion_tables;
	//! Held while the inlined deletion tables are listed
	mutex inlined_deletion_listing_lock;
	//! Cache of (table_id, schema_version) -> begin_snapshot. The backing row is written once when the schema
	//! version is created and is never updated, so entries are permanent (only committed rows are cached)
	mutex schema_version_snapshot_lock;
	map<pair<idx_t, idx_t>, idx_t> schema_version_begin_snapshots;
	mutex columns_with_values_lock;
	optional_idx columns_with_values_snapshot;
	set<pair<idx_t, idx_t>> columns_with_values;
	//! The schema versions of each table at the schema version they were looked up at, guarded by the same lock
	unordered_map<idx_t, pair<idx_t, DuckLakeTableSchemaVersions>> table_schema_versions;
	//! The id of the last committed snapshot, set at FlushChanges on a successful commit
	mutable mutex commit_lock;
	optional_idx last_committed_snapshot;
	//! Serializes metadata statements on the shared metadata connection
	std::recursive_mutex metadata_query_lock;
	//! Optional callback for instrumenting metadata queries
	QueryCallback query_callback;
	//! Set once this DuckLake is registered
	shared_ptr<DuckLakeAttachedCatalogs> attached_catalogs;
};

} // namespace duckdb
