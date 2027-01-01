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
#include "duckdb/common/condition_variable.hpp"
#include "duckdb/main/client_context_state.hpp"
#include "duckdb/storage/object_cache.hpp"
#include "duckdb/storage/storage_lock.hpp"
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
class DuckLakeTableEntry;
struct DuckLakeSnapshotCommit;
struct DeleteFileMap;
struct BoundCreateTableInfo;
class ColumnList;
class LogicalGet;

//! Per-table stats cache entry, keyed by <next_file_id, table_id>.
struct DuckLakeTableStatsCacheEntry : public ObjectCacheEntry {
	static constexpr idx_t ESTIMATED_BYTES_PER_COLUMN_STATS = 256;

	DuckLakeTableStatsCacheEntry(const DuckLakeSnapshot &snapshot, bool in_block, DuckLakeTableStats stats_p)
	    : schema_version(snapshot.schema_version), snapshot_id(snapshot.snapshot_id), in_block(in_block),
	      stats(std::move(stats_p)), has_stats(true) {
	}
	//! Negative entry: table has no stats at this snapshot.
	DuckLakeTableStatsCacheEntry(const DuckLakeSnapshot &snapshot, bool in_block)
	    : schema_version(snapshot.schema_version), snapshot_id(snapshot.snapshot_id), in_block(in_block),
	      has_stats(false) {
	}

	//! Schema version that stamped the stats types
	idx_t schema_version;
	//! The snapshot that the stats were loaded for
	idx_t snapshot_id;
	//! Whether the table loads in a block
	bool in_block;
	DuckLakeTableStats stats;
	bool has_stats;

	static string ObjectType() {
		return "ducklake_table_stats";
	}
	string GetObjectType() override {
		return ObjectType();
	}
	optional_idx GetEstimatedCacheMemory() const override;
	//! Whether a read, or a commit, at the snapshot can use the stats, its next file id is in the key of the entry
	bool HoldAt(const DuckLakeSnapshot &snapshot, bool in_commit) const;
};

//! The tables that a commit changes and the stats that it read for them at its snapshot
struct DuckLakeCommitStats {
	vector<TableIndex> tables;
	map<TableIndex, shared_ptr<DuckLakeTableStatsCacheEntry>> entries;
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
	DuckLakeSchemaCacheEntry(unique_ptr<DuckLakeCatalogSet> catalog_set_p, idx_t catalog_version_p);

	DuckLakeCatalogSet catalog_set;
	//! Differs for every loaded set, also for a set of the same schema version that was loaded again
	idx_t catalog_version;
	//! The memory of the set without the tables that load in blocks
	idx_t estimated_memory;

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
	//! The entry that the query reads for the schema version, if it has pinned one
	shared_ptr<DuckLakeSchemaCacheEntry> GetQueryEntry(transaction_t query, idx_t schema_version);
	//! Pins the entry and returns the entry that the query reads for the schema version, the first it pinned
	shared_ptr<DuckLakeSchemaCacheEntry> Pin(transaction_t query, idx_t schema_version,
	                                         shared_ptr<DuckLakeSchemaCacheEntry> entry);
	//! Clear all pinned schema cache entries for this pin state.
	void Clear();

private:
	//! Forgets the entries of another query, their pins stay
	void SetQuery(transaction_t query);

private:
	mutex lock;
	// Maps from address of the schema cache entry to the schema cache entry.
	unordered_map<DuckLakeSchemaCacheEntry *, shared_ptr<DuckLakeSchemaCacheEntry>> pins;
	//! The query of query_entries
	transaction_t entries_query = MAXIMUM_QUERY_ID;
	//! One entry per schema version, so that the catalog entries and the catalog version of a query are of one set
	unordered_map<idx_t, shared_ptr<DuckLakeSchemaCacheEntry>> query_entries;
};

enum class InlinedDeletionCacheResult { EXISTS, DOES_NOT_EXIST, UNKNOWN };

//! The CREATE MACRO info of a macro stored in DuckLake
unique_ptr<CreateMacroInfo> CreateMacroInfoFromDucklake(ClientContext &context, DuckLakeMacroInfo &macro,
                                                        const Identifier &schema_name);

//! Where a config option is looked up: the pending options of a table, the table, its schema, then the catalog
struct DuckLakeOptionScope {
	DuckLakeOptionScope(SchemaIndex schema_id = SchemaIndex(), TableIndex table_id = TableIndex(), // NOLINT
	                    optional_ptr<const map<string, string>> table_options = nullptr)
	    : schema_id(schema_id), table_id(table_id), table_options(table_options) {
	}
	DuckLakeOptionScope(const DuckLakeTableEntry &table); // NOLINT: allow implicit conversion from a table

	SchemaIndex schema_id;
	TableIndex table_id;
	optional_ptr<const map<string, string>> table_options;
};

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
	void SetMetadataTarget(DuckLakeTransaction &transaction) {
		metadata_target = ResolveMetadataTarget(transaction);
	}
	const DuckLakeMetadataProfile &MetadataProfile() const;
	//! Set once the metadata database is attached, when its extension has had the chance to register the profile
	void SetMetadataProfile(shared_ptr<const DuckLakeMetadataProfile> profile);
	//! Whether the catalog attaches a metadata database, rather than reading its metadata from a REST server
	bool OwnsMetadataDatabase() const {
		return metadata_type != "rest";
	}
	//! Whether a DuckLake that is attached under its name has the metadata catalog of this one
	bool SharesMetadataCatalog();
	//! Records the attached metadata database for the DuckLakes that share it, and its file if this ATTACH opened it
	void SetMetadataDatabase(DuckLakeTransaction &transaction, bool opened);
	bool IsInitialized() const {
		return initialized;
	}
	//! The inlining limit writers apply, 0 for a REST client at a branch
	idx_t DataInliningRowLimit(ClientContext &context, const DuckLakeOptionScope &scope) const;
	//! Returns the inlining limit (0 if the table is not eligible)
	idx_t GetInliningLimit(ClientContext &context, DuckLakeTableEntry &table);
	//! Inlining limit for a table that does not exist yet (CTAS), given its scope and columns
	idx_t GetInliningLimit(ClientContext &context, const Identifier &table_name, const DuckLakeOptionScope &scope,
	                       const ColumnList &columns);
	//! Whether inserts in this scope sort their data according to SORTED BY (the sort_on_insert option)
	bool SortOnInsert(const DuckLakeOptionScope &scope) const;
	//! Pending table options are not consulted
	bool AutoCompactEnabled(const DuckLakeOptionScope &scope = DuckLakeOptionScope()) const;
	//! Throws when the catalog is attached at a snapshot or in read-only mode
	void VerifyWritable() const;
	//! Throws when a step of a CHECKPOINT reaches another attach than its own and either of them writes a branch
	void VerifyCheckpointStep(ClientContext &context) const;
	//! Whether the ATTACH switches the branch and so keeps the metadata connection, throws where it leads elsewhere
	bool VerifySwitchBranch(ClientContext &context);
	//! Refuses what an attach at a branch cannot do yet, the hint names the way out
	[[noreturn]] static void ThrowUnsupportedOnBranch(const string &what, const string &hint = string());
	idx_t GetTargetFileSize(ClientContext &context, const DuckLakeOptionScope &scope) const;
	string &Separator() {
		return separator;
	}
	//! The separator of a path without asking its file system, '/' for a URL and otherwise that of the data path
	string PathSeparator(const string &path) const;
	//! Sets a config option, returning what it held before so a rollback can put it back
	DuckLakeConfigOptionUndo SetConfigOption(const DuckLakeConfigOption &option);
	DuckLakeConfigOptionUndo ResetConfigOption(const DuckLakeConfigOption &option);
	void UndoConfigOption(const DuckLakeConfigOptionUndo &undo);
	//! Pending table options take precedence
	bool TryGetConfigOption(const string &option, string &result, const DuckLakeOptionScope &scope) const;
	//! Look up a config option in the table scope only, without falling back to schema or global
	bool TryGetTableConfigOption(const string &option, string &result, TableIndex table_id) const;
	//! Check if a config option has a table-level or schema-level override (excluding global scope)
	bool TryGetScopedConfigOption(const string &option, string &result, const DuckLakeOptionScope &scope) const;
	template <class T>
	T GetConfigOption(const string &option, const DuckLakeOptionScope &scope, T default_value) const {
		string value_str;
		if (TryGetConfigOption(option, value_str, scope)) {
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
	//! A commit gives its tables, whose stats load in one query instead of those of every table
	shared_ptr<DuckLakeTableStats> GetTableStats(DuckLakeTransaction &transaction, DuckLakeSnapshot snapshot,
	                                             TableIndex table_id,
	                                             optional_ptr<DuckLakeCommitStats> commit_stats = nullptr);
	//! Returns an invalid index when a file is only partially visible to the snapshot
	optional_idx GetTableNetRowCount(DuckLakeTransaction &transaction, DuckLakeTableEntry &table);
	//! Returns zero when the table has no stats
	idx_t GetTableRecordCount(DuckLakeTransaction &transaction, TableIndex table_id);

	optional_ptr<CatalogEntry> GetEntryById(DuckLakeTransaction &transaction, DuckLakeSnapshot snapshot,
	                                        SchemaIndex schema_id);
	//! The committed table, view or macro at the snapshot, without the changes of the transaction
	optional_ptr<CatalogEntry> GetEntryById(DuckLakeTransaction &transaction, DuckLakeSnapshot snapshot,
	                                        TableIndex table_id);
	optional_ptr<CatalogEntry> GetEntryById(DuckLakeTransaction &transaction, DuckLakeSnapshot snapshot,
	                                        MacroIndex macro_id);
	//! The table or view of a set
	optional_ptr<CatalogEntry> GetEntryById(DuckLakeTransaction &transaction, DuckLakeCatalogSet &catalog_set,
	                                        TableIndex table_id);
	//! The entry of the table at the position, loaded with its block if it was not yet, nullptr if its rows are gone
	optional_ptr<CatalogEntry> LoadTable(DuckLakeTransaction &transaction, DuckLakeTableBlocks &blocks, idx_t position);
	//! The entries of the tables at the positions, without tables whose rows are gone
	//! A list mostly goes on to the tables of every schema, so it loads ahead sooner than a lookup
	vector<reference<DuckLakeTableEntry>> LoadTables(DuckLakeTransaction &transaction, DuckLakeTableBlocks &blocks,
	                                                 const vector<idx_t> &positions, bool is_lookup);
	//! How many loads of tables in blocks have ended
	idx_t GetEndedTableLoads() const {
		return ended_table_loads;
	}
	idx_t GetNewMetadataViewId() {
		return ++last_metadata_view_id;
	}
	//! The data path of a table at the snapshot if its schema is loaded, empty otherwise
	string GetLoadedTableDataPath(DuckLakeSnapshot snapshot, TableIndex table_id);
	//! The path of a new directory below the parent path, with a separator at its end
	string GeneratePathFromName(const string &parent_path, const string &uuid, const string &name);

	bool InMemory() override;
	string GetDBPath() override;
	bool HasConflictingAttachOptions(const string &path, const AttachOptions &attach_options) override;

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
		auto require = GetConfigOption<string>("require_commit_message", {}, "false");
		return require == "true";
	}

	void EnsureCommitInfoProvided(const DuckLakeSnapshotCommit &commit_info) const;

	bool UseHiveFilePattern(bool default_value, const DuckLakeOptionScope &scope) const {
		return GetConfigOption<string>("hive_file_pattern", scope, default_value ? "true" : "false") == "true";
	}

	bool WriteDeletionVectors(const DuckLakeOptionScope &scope) const {
		// puffin files are not encrypted, so an encrypted catalog writes parquet delete files
		return !IsEncrypted() && GetConfigOption<string>("write_deletion_vectors", scope, "false") == "true";
	}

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
		return duckdb::SupportsV1_1Metadata(ducklake_version);
	}
	bool SupportsSnapshotTags() const {
		return ducklake_version >= DuckLakeVersion::V2_0_DEV1;
	}
	//! Whether the snapshot tables are keyed by branch and snapshot, the layout of 2.0
	bool SupportsBranching() const {
		return duckdb::SupportsBranching(ducklake_version);
	}
	bool SupportsFileVisibilityEvents() const {
		return duckdb::SupportsFileVisibilityEvents(ducklake_version);
	}
	//! Whether the catalog rows keep their birth and end in companion tables, the layout of 2.0
	bool SupportsRowVisibility() const {
		return duckdb::SupportsRowVisibility(ducklake_version);
	}
	//! Whether the files scheduled for deletion record their size
	bool SchedulesFileSizes() const {
		return SupportsBranching();
	}
	bool SupportsColumnMappingKey() const {
		return duckdb::SupportsColumnMappingKey(ducklake_version);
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
	//! Identifies the DuckLake and the branch it is attached at to the clients of a REST server, empty for main
	string GetCatalogToken(DuckLakeTransaction &transaction);
	//! The ATTACH with the options that it gave
	const AttachInfo &GetAttachInfo() const {
		return *options.attach_info;
	}
	//! The branches the attached branch reads through, main alone by default
	const DuckLakeBranchChain &AttachedChain() const {
		return attached_chain;
	}
	void SetAttachedChain(DuckLakeBranchChain chain) {
		attached_chain = std::move(chain);
	}
	//! Fails for an attach whose branch was reset or dropped, allow_missing passes a dropped branch whose row is gone
	void VerifyAttachedBranch(const vector<DuckLakeBranchInfo> &branches, bool allow_missing = false) const;
	//! Fails when the rows no longer give the attached branch its name and its chain
	void VerifyAttachedChain(const vector<DuckLakeBranchInfo> &branches) const;

	void OnDetach(ClientContext &context) override;

	optional_idx GetCatalogVersion(ClientContext &context) override;

	//! A catalog version that no other transaction and no loaded schema set has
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
		return *metadata_query_lock;
	}
	StorageLock &GetCommitAttemptLock() {
		return commit_attempt_lock;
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
	//! The table at a schema version, the registrar is the branch whose inlined data table binds there, 0 for main
	optional_ptr<DuckLakeTableEntry> GetTableAtSchemaVersion(DuckLakeTransaction &transaction, TableIndex table_id,
	                                                         idx_t schema_version, idx_t registrar = 0);

	//! The stats of a table with the types that its columns have in the entry, nullptr without an entry
	static unique_ptr<DuckLakeTableStats> ConstructTableStats(optional_ptr<CatalogEntry> table_entry,
	                                                          const DuckLakeGlobalStatsInfo &global_stats);
	//! Return the schema for the given snapshot - loading it if it is not yet loaded
	DuckLakeCatalogSet &GetSchemaForSnapshot(DuckLakeTransaction &transaction, DuckLakeSnapshot snapshot);
	//! The catalog version of the set that GetSchemaForSnapshot returns
	idx_t GetSchemaCatalogVersion(DuckLakeTransaction &transaction, DuckLakeSnapshot snapshot);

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
	//! The inlined deletion tables at the snapshot, list runs once per snapshot even for concurrent callers
	shared_ptr<const unordered_set<string>>
	GetInlinedDeletionTables(idx_t snapshot_id, const std::function<unordered_set<string>()> &list);

	//! The schema versions of the table at the snapshot of the transaction
	DuckLakeTableSchemaVersions GetTableSchemaVersions(DuckLakeTransaction &transaction, TableIndex table_id);
	//! Look up the cached version row snapshot of a (table, schema version) pair, if it has been resolved before
	bool TryGetSchemaVersionRowSnapshot(TableIndex table_id, idx_t schema_version, DuckLakeSnapshot &result);
	//! Cache the version row snapshot of a committed (table, schema version) pair. Version rows are written once
	//! with a new schema version and never updated, so the latest row at or below a committed version is permanent.
	void CacheSchemaVersionRowSnapshot(TableIndex table_id, idx_t schema_version, DuckLakeSnapshot snapshot);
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
	//! The inlining limit of the options and the setting
	idx_t ConfiguredInliningRowLimit(ClientContext &context, const DuckLakeOptionScope &scope) const;
	unique_ptr<DuckLakeCatalogSet> LoadSchemaForSnapshot(DuckLakeTransaction &transaction, DuckLakeSnapshot snapshot);
	unique_ptr<DuckLakeTableEntry> CreateTableEntry(DuckLakeSchemaEntry &schema_entry, DuckLakeTableInfo &table);
	void LoadTableBlocks(DuckLakeTransaction &transaction, DuckLakeTableBlocks &blocks,
	                     const DuckLakeTableBlocks::BlockRange &block_range);
	//! Look up (or load) the ObjectCache entry for a given snapshot and pin it for the transaction.
	shared_ptr<DuckLakeSchemaCacheEntry> GetSchemaCacheEntry(DuckLakeTransaction &transaction,
	                                                         DuckLakeSnapshot snapshot);
	//! Loads the stats of the snapshot, or of the tables of a commit, and returns those of the table
	shared_ptr<DuckLakeTableStatsCacheEntry> LoadTableStats(DuckLakeTransaction &transaction, DuckLakeSnapshot snapshot,
	                                                        TableIndex table_id, DuckLakeCatalogSet &catalog_set,
	                                                        optional_ptr<DuckLakeCommitStats> commit_stats);
	void LoadNameMaps(DuckLakeTransaction &transaction);
	//! Requires name_maps_lock
	void AddNameMapsInternal(vector<DuckLakeColumnMappingInfo> column_mappings);
	string StatsCacheKey(idx_t next_file_id, TableIndex table_id) const;
	//! The key that a load of the stats of a whole snapshot runs under
	string StatsLoadKey(const DuckLakeSnapshot &snapshot) const;
	string RecordCountCacheKey(idx_t snapshot_id) const;
	string NetRowCountCacheKey(TableIndex table_id) const;
	string SchemaCacheKey(idx_t schema_version) const;
	ObjectCache &GetObjectCacheInstance();
	//! A load in progress, which the callers that miss what it loads wait for
	struct SharedLoad {
		mutex lock;
		condition_variable finished_cv;
		bool finished = false;
	};
	//! Waits a bounded time for the load in progress under the key, or keeps the load of the caller under it
	class SharedLoadGuard {
	public:
		SharedLoadGuard(DuckLakeCatalog &catalog, string key);
		~SharedLoadGuard();
		SharedLoadGuard(const SharedLoadGuard &) = delete;

	private:
		DuckLakeCatalog &catalog;
		string key;
		//! The load of the caller, nullptr after a wait for the load of another caller
		shared_ptr<SharedLoad> load;
	};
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
	//! Fails when the name or the metadata catalog is taken, or the calling transaction holds writes under the name
	void RegisterCatalog(ClientContext &context, bool switches_branch);
	//! Finds the metadata database that this DuckLake shares with an attached one, a switch has compared the path
	void FindMetadataCatalog(vector<shared_ptr<AttachedDatabase>> &lookups, bool switches_branch);
	//! Takes the metadata catalog of another DuckLake, fails if it is not committed or lacks an option of this ATTACH
	void TakeMetadataCatalog(DuckLakeCatalog &other);
	//! Returns whether no other DuckLake uses the metadata catalog
	bool UnregisterCatalog();
	//! The path of the ATTACH, the one of the metadata database, the schema and the type, a file has its absolute path
	vector<string> ResolveMetadataTarget(DuckLakeTransaction &transaction);
	//! Gives an entry loaded from the catalog the oid of its id, so it keeps its oid across snapshots
	void AssignStableOid(CatalogEntry &entry, idx_t id);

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
	//! The path separator
	string separator = "/";
	//! A unique tracker for catalog changes in uncommitted transactions.
	atomic<idx_t> last_uncommitted_catalog_version;
	//! The metadata server type
	string metadata_type;
	string metadata_catalog_type;
	//! What the ATTACH led to, a path can lead elsewhere later
	vector<string> metadata_target;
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
	mutex shared_loads_lock;
	//! The catalog and stats loads in progress by key
	unordered_map<string, shared_ptr<SharedLoad>> shared_loads;
	atomic<idx_t> ended_table_loads {0};
	atomic<idx_t> last_metadata_view_id {0};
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
	//! The inlined deletion tables of the metadata catalog, listed per snapshot id for the latest snapshots
	map<idx_t, shared_ptr<const unordered_set<string>>> inlined_deletion_tables;
	//! Held while the inlined deletion tables are listed
	mutex inlined_deletion_listing_lock;
	//! Cache of (table_id, schema_version) -> (begin_snapshot, schema_version) of the latest version row at or below
	//! it. Version rows are never updated, so entries are permanent (only committed rows are cached)
	mutex schema_version_snapshot_lock;
	map<pair<idx_t, idx_t>, pair<idx_t, idx_t>> schema_version_row_snapshots;
	mutex columns_with_values_lock;
	optional_idx columns_with_values_snapshot;
	set<pair<idx_t, idx_t>> columns_with_values;
	//! The schema versions of each table at the schema version they were looked up at, guarded by the same lock
	unordered_map<idx_t, pair<idx_t, DuckLakeTableSchemaVersions>> table_schema_versions;
	//! The id of the last committed snapshot, set at FlushChanges on a successful commit
	mutable mutex commit_lock;
	optional_idx last_committed_snapshot;
	mutex catalog_token_lock;
	string catalog_token;
	//! Serializes metadata statements on the shared metadata connection
	shared_ptr<std::recursive_mutex> metadata_query_lock = make_shared_ptr<std::recursive_mutex>();
	//! Shared by the attempts of commits, the retry of an expiry holds it alone
	StorageLock commit_attempt_lock;
	//! Optional callback for instrumenting metadata queries
	QueryCallback query_callback;
	//! Set once this DuckLake is registered
	shared_ptr<DuckLakeAttachedCatalogs> attached_catalogs;
	//! The attached metadata database, its file if a DuckLake opened it to write, its META_ options and transaction
	weak_ptr<AttachedDatabase> metadata_database;
	pair<optional_idx, optional_idx> metadata_file;
	case_insensitive_map_t<Value> attached_parameters;
	weak_ptr<DuckLakeTransaction> attaching_transaction;
};

} // namespace duckdb
